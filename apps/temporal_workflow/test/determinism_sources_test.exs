defmodule Temporal.Workflow.DeterminismSourcesTest do
  @moduledoc """
  `now/0`, `uuid4/0`, and `random/0,1` are deterministic without recording history.

  Each of these used to emit a `SideEffect` marker per call, so a Workflow that time-stamped in a
  loop grew its own history until it hit the server's event limit. `sdk-core` derives all of them
  from the Workflow Task timestamp and a seeded random stream instead, which is what these assert.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow.Runtime

  defmodule SamplingWorkflow do
    use Temporal.Workflow, name: "sampling-workflow"

    def execute(_args) do
      %{
        now: Temporal.Workflow.now(),
        uuid: Temporal.Workflow.uuid4(),
        float: Temporal.Workflow.random(),
        int: Temporal.Workflow.random(100),
        member: Temporal.Workflow.random(10..20)
      }
    end
  end

  defmodule LoopingWorkflow do
    use Temporal.Workflow, name: "sampling-workflow"

    def execute(_args) do
      Enum.each(1..500, fn _ -> Temporal.Workflow.now() end)
      Enum.each(1..500, fn _ -> Temporal.Workflow.uuid4() end)
      :done
    end
  end

  defmodule StreamWorkflow do
    use Temporal.Workflow, name: "sampling-workflow"

    def execute(args) do
      Enum.each(1..Keyword.get(args, :extra, 0), fn _ -> Temporal.Workflow.random() end)

      %{
        sampling: Temporal.Workflow.random(1..1_000_000, stream: :sampling),
        jitter: Temporal.Workflow.random(1..1_000_000, stream: :jitter),
        sampling_again: Temporal.Workflow.random(1..1_000_000, stream: :sampling),
        float: Temporal.Workflow.random(stream: :sampling),
        uuid: Temporal.Workflow.uuid4(stream: :sampling)
      }
    end
  end

  defmodule TimeSpanningWorkflow do
    use Temporal.Workflow, name: "sampling-workflow"

    def execute(_args) do
      before_timer = Temporal.Workflow.now()
      Temporal.Workflow.sleep({1, :second})
      %{before: before_timer, after: Temporal.Workflow.now()}
    end
  end

  test "sampling emits no commands other than the completion" do
    assert {:ok, result} = run(SamplingWorkflow)

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "a thousand samples still emit no history" do
    assert {:ok, result} = run(LoopingWorkflow)

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "the same run produces the same values every time it is replayed" do
    assert {:ok, first} = run(SamplingWorkflow)
    assert {:ok, second} = run(SamplingWorkflow)

    assert workflow_result(first) == workflow_result(second)
  end

  test "different runs produce different values" do
    assert {:ok, first} = run(SamplingWorkflow, "run-a")
    assert {:ok, second} = run(SamplingWorkflow, "run-b")

    a = workflow_result(first)
    b = workflow_result(second)

    assert a.uuid != b.uuid
    assert {a.float, a.int} != {b.float, b.int}
  end

  test "values are well formed and in range" do
    assert {:ok, result} = run(SamplingWorkflow)
    sample = workflow_result(result)

    assert sample.now == DateTime.to_unix(~U[2023-11-14 22:13:23Z], :millisecond)

    assert sample.uuid =~
             ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/

    assert sample.float >= 0.0 and sample.float < 1.0
    assert sample.int in 1..100
    assert sample.member in 10..20
  end

  describe "named random sub-streams" do
    test "a draw on the default stream does not shift a named sub-stream" do
      assert {:ok, without} = run_args(StreamWorkflow, [])
      assert {:ok, with_extra} = run_args(StreamWorkflow, extra: 7)

      a = workflow_result(without)
      b = workflow_result(with_extra)

      assert a == b
    end

    test "different names never share a sequence" do
      assert {:ok, result} = run_args(StreamWorkflow, [])
      sample = workflow_result(result)

      assert sample.sampling != sample.jitter
    end

    test "successive draws from one sub-stream advance it" do
      assert {:ok, result} = run_args(StreamWorkflow, [])
      sample = workflow_result(result)

      assert sample.sampling != sample.sampling_again
    end

    test "a sub-stream replays identically and differs between runs" do
      assert {:ok, first} = run_args(StreamWorkflow, [], "run-a")
      assert {:ok, replayed} = run_args(StreamWorkflow, [], "run-a")
      assert {:ok, other_run} = run_args(StreamWorkflow, [], "run-b")

      assert workflow_result(first) == workflow_result(replayed)
      assert workflow_result(first).sampling != workflow_result(other_run).sampling
    end

    test "values are in range and a stream-scoped uuid is still well formed" do
      assert {:ok, result} = run_args(StreamWorkflow, [])
      sample = workflow_result(result)

      assert sample.sampling in 1..1_000_000
      assert sample.float >= 0.0 and sample.float < 1.0

      assert sample.uuid =~
               ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
    end

    test "a stream name that is neither an atom nor a string is rejected" do
      defmodule BadStreamWorkflow do
        use Temporal.Workflow, name: "sampling-workflow"

        def execute(_args), do: Temporal.Workflow.random(1..10, stream: 42)
      end

      assert {:error, {:error, %ArgumentError{message: message}}, _stacktrace} =
               run(BadStreamWorkflow)

      assert message =~ ":stream must be an atom or a string"
    end
  end

  test "now/0 reports the time of the Workflow Task that produced a command, not the newest one" do
    history =
      base_events() ++
        [
          event(
            4,
            :EVENT_TYPE_TIMER_STARTED,
            :timer_started_event_attributes,
            %V1.TimerStartedEventAttributes{
              timer_id: "timer-1",
              start_to_fire_timeout: Temporal.Common.Duration.to_proto({1, :second})
            }
          ),
          event(
            5,
            :EVENT_TYPE_TIMER_FIRED,
            :timer_fired_event_attributes,
            %V1.TimerFiredEventAttributes{
              timer_id: "timer-1",
              started_event_id: 4
            }
          ),
          workflow_task_started(6)
        ]

    assert {:ok, result} =
             Runtime.run(TimeSpanningWorkflow, replay_task(6), history, runtime_options())

    %{before: before_timer, after: after_timer} = workflow_result(result)

    assert before_timer == DateTime.to_unix(~U[2023-11-14 22:13:23Z], :millisecond)
    assert after_timer == DateTime.to_unix(~U[2023-11-14 22:13:26Z], :millisecond)
    assert after_timer > before_timer
  end

  defp run(workflow, run_id \\ "run-id") do
    Runtime.run(workflow, task(run_id), base_events(run_id), runtime_options())
  end

  defp run_args(workflow, args, run_id \\ "run-id") do
    Runtime.run(workflow, task(run_id), base_events(run_id, args), runtime_options())
  end

  defp runtime_options, do: [namespace: "default", task_queue: "test"]

  defp workflow_result(result) do
    command =
      Enum.find(result.commands, &(&1.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION))

    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    attrs.result |> decode() |> List.first()
  end

  defp task(run_id \\ "run-id") do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: run_id},
      workflow_type: %WorkflowType{name: "sampling-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp replay_task(started_event_id),
    do: %{task() | previous_started_event_id: 3, started_event_id: started_event_id}

  defp base_events(run_id \\ "run-id", args \\ []) do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "sampling-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: encode([args]),
          attempt: 1,
          first_execution_run_id: run_id,
          original_execution_run_id: run_id
        }
      ),
      event(
        2,
        :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        :workflow_task_scheduled_event_attributes,
        %V1.WorkflowTaskScheduledEventAttributes{}
      ),
      workflow_task_started(3)
    ]
  end

  defp workflow_task_started(id) do
    event(
      id,
      :EVENT_TYPE_WORKFLOW_TASK_STARTED,
      :workflow_task_started_event_attributes,
      %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
    )
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end

  defp encode(values), do: DataConverter.encode(DataConverter.ErlangTerm, values)
  defp decode(payloads), do: DataConverter.decode(DataConverter.ErlangTerm, payloads)
end
