defmodule Temporal.Workflow.ReplayingTest do
  @moduledoc """
  `Workflow.replaying?/0` across real multi-task histories.

  Every other test of this flag stuffs a value into a hand-built `Context` and never drives a second
  Workflow Task through `Runtime.run/4`. That is why a task-global predicate — true for the whole
  re-execution of every task after the first — went unnoticed while it silenced all Workflow
  logging, metrics, and sinks past the first task.
  """

  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.{ActivityType, Payloads, WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow.Runtime

  defmodule Activities do
    use Temporal.Activity, name: "step"
    def execute(_args), do: :done
  end

  defmodule ProbeWorkflow do
    use Temporal.Workflow, name: "probe-workflow"

    def execute([owner]) do
      send(owner, {:replaying, :before, Temporal.Workflow.replaying?()})
      Temporal.Workflow.execute_activity(Activities, [], start_to_close_timeout: {10, :second})
      send(owner, {:replaying, :after, Temporal.Workflow.replaying?()})
      :ok
    end
  end

  defmodule ObservabilityWorkflow do
    use Temporal.Workflow, name: "observability-workflow"

    def execute([]) do
      Temporal.Workflow.Logger.info("before")
      Temporal.Workflow.Metrics.counter("steps", 1)
      Temporal.Workflow.execute_activity(Activities, [], start_to_close_timeout: {10, :second})
      Temporal.Workflow.Logger.info("after")
      Temporal.Workflow.Metrics.counter("steps", 1)
      :ok
    end
  end

  defmodule SinkWorkflow do
    use Temporal.Workflow, name: "sink-workflow"

    def execute([owner]) do
      Temporal.Workflow.execute_activity(Activities, [], start_to_close_timeout: {10, :second})
      Temporal.Workflow.sink(fn -> send(owner, :sink_ran) end)
      :ok
    end
  end

  describe "positional replay" do
    test "is true for replayed commands and false for new code in the same task" do
      assert {:ok, _} = run(ProbeWorkflow, task(), first_task_events([self()]))
      assert_receive {:replaying, :before, false}
      refute_received {:replaying, :after, _}

      assert {:ok, _} = run(ProbeWorkflow, replay_task(), second_task_events([self()]))

      assert_receive {:replaying, :before, true}
      assert_receive {:replaying, :after, false}
    end

    test "the whole first task is live" do
      assert {:ok, _} = run(ProbeWorkflow, task(), first_task_events([self()]))
      assert_receive {:replaying, :before, false}
    end
  end

  describe "observability past the history frontier" do
    setup do
      owner = self()

      :telemetry.attach(
        "replaying-metrics",
        [:temporal, :workflow, :metric],
        fn _event, measurements, meta, _ -> send(owner, {:metric, measurements, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("replaying-metrics") end)
    end

    test "logs and metrics fire for new code on a replayed task" do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = run(ObservabilityWorkflow, replay_task(), second_task_events([]))
        end)

      refute log =~ "before"
      assert log =~ "after"

      assert_receive {:metric, _, _}
      refute_received {:metric, _, _}
    end

    test "both fire on the first task, and neither is suppressed" do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = run(ObservabilityWorkflow, task(), first_task_events([]))
        end)

      assert log =~ "before"
      assert_receive {:metric, _, _}
    end
  end

  describe "sink/1" do
    test "runs for a sink placed after the last recorded command" do
      assert {:ok, _} = run(SinkWorkflow, replay_task(), second_task_events([self()]))
      assert_receive :sink_ran
    end

    test "does not run while reproducing recorded commands" do
      assert {:ok, _} = run(SinkWorkflow, task(), first_task_events([self()]))

      refute_received :sink_ran
    end
  end

  describe "a task that recorded no commands" do
    defmodule HandlerOnlyWorkflow do
      use Temporal.Workflow, name: "handler-only-workflow"

      def execute([owner]) do
        Temporal.Workflow.set_signal_handler("go", fn _ -> Temporal.Workflow.put_state(:went) end)
        send(owner, {:replaying, Temporal.Workflow.replaying?()})
        Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() == :went end)
        :done
      end
    end

    defmodule CommandlessObservabilityWorkflow do
      use Temporal.Workflow, name: "handler-only-workflow"

      def execute([owner]) do
        Temporal.Workflow.set_signal_handler("go", fn _ -> Temporal.Workflow.put_state(:went) end)
        Temporal.Workflow.Logger.info("registering")
        Temporal.Workflow.sink(fn -> send(owner, :sink_ran) end)
        Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() == :went end)
        :done
      end
    end

    test "the first task is still live" do
      assert {:ok, _} = run(HandlerOnlyWorkflow, task(), first_task_events([self()]))
      assert_receive {:replaying, false}
    end

    test "re-executing it on the next task reports replay" do
      assert {:ok, _} =
               run(HandlerOnlyWorkflow, commandless_replay_task(), commandless_events([self()]))

      assert_receive {:replaying, true}
    end

    test "its logs and sinks are not repeated on the next task" do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} =
                   run(
                     CommandlessObservabilityWorkflow,
                     commandless_replay_task(),
                     commandless_events([self()])
                   )
        end)

      refute log =~ "registering"
      refute_received :sink_ran
    end
  end

  describe "read-only handlers" do
    defmodule ReadOnlyProbeWorkflow do
      use Temporal.Workflow, name: "read-only-probe-workflow"

      def execute([owner]) do
        Temporal.Workflow.set_query_handler("replaying?", fn _ ->
          Temporal.Workflow.Logger.info("query handler ran")
          Temporal.Workflow.replaying?()
        end)

        Temporal.Workflow.set_update_handler("adjust", fn _ -> :ok end,
          validator: fn _ ->
            send(owner, {:validator_replaying, Temporal.Workflow.replaying?()})
            :ok
          end
        )

        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "a query handler reports replay even on a live task" do
      task = %{
        task()
        | queries: %{
            "q1" => %Temporal.Api.Query.V1.WorkflowQuery{
              query_type: "replaying?",
              query_args: nil
            }
          }
      }

      assert {:ok, result} = run(ReadOnlyProbeWorkflow, task, first_task_events([self()]))

      assert [true] =
               DataConverter.decode(
                 DataConverter.ErlangTerm,
                 result.query_results["q1"].answer
               )
    end

    test "a query handler's logs are not suppressed" do
      task = %{
        task()
        | queries: %{
            "q1" => %Temporal.Api.Query.V1.WorkflowQuery{
              query_type: "replaying?",
              query_args: nil
            }
          }
      }

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = run(ReadOnlyProbeWorkflow, task, first_task_events([self()]))
        end)

      assert log =~ "query handler ran"
    end

    test "an Update validator does not force replay" do
      assert {:ok, _} =
               Runtime.run(
                 ReadOnlyProbeWorkflow,
                 %{task() | messages: [update_message("adjust")]},
                 first_task_events([self()]),
                 runtime_options()
               )

      assert_receive {:validator_replaying, false}
    end

    test "a Replayer run reports replay from the first line" do
      assert {:ok, _} =
               run(SinkWorkflow, task(), first_task_events([self()]), replay_only: true)

      refute_received :sink_ran

      assert {:ok, _} =
               run(SinkWorkflow, replay_task(), second_task_events([self()]), replay_only: true)

      refute_received :sink_ran
    end
  end

  defp run(module, task, events, extra \\ []) do
    Runtime.run(module, task, events, Keyword.merge(runtime_options(), extra))
  end

  defp runtime_options do
    [
      task_queue: "test",
      namespace: "default",
      data_converter: DataConverter.ErlangTerm,
      activities: %{"step" => Activities}
    ]
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "probe-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp replay_task, do: %{task() | previous_started_event_id: 3, started_event_id: 8}

  defp first_task_events(args) do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "probe-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: DataConverter.encode(DataConverter.ErlangTerm, args),
          attempt: 1,
          first_execution_run_id: "run-id",
          original_execution_run_id: "run-id"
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

  defp second_task_events(args) do
    first_task_events(args) ++
      [
        event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{}
        ),
        event(
          5,
          :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
          :activity_task_scheduled_event_attributes,
          %V1.ActivityTaskScheduledEventAttributes{
            activity_id: "activity-1",
            activity_type: %ActivityType{name: "step"},
            task_queue: %TaskQueue{name: "test"},
            input: %Payloads{payloads: []}
          }
        ),
        event(
          6,
          :EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
          :activity_task_completed_event_attributes,
          %V1.ActivityTaskCompletedEventAttributes{
            scheduled_event_id: 5,
            result: DataConverter.encode(DataConverter.ErlangTerm, [:done])
          }
        ),
        event(
          7,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{}
        ),
        workflow_task_started(8)
      ]
  end

  defp commandless_replay_task,
    do: %{task() | previous_started_event_id: 3, started_event_id: 7}

  defp commandless_events(args) do
    first_task_events(args) ++
      [
        event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{}
        ),
        event(
          5,
          :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
          :workflow_execution_signaled_event_attributes,
          %V1.WorkflowExecutionSignaledEventAttributes{
            signal_name: "go",
            input: DataConverter.encode(DataConverter.ErlangTerm, [])
          }
        ),
        event(
          6,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{}
        ),
        workflow_task_started(7)
      ]
  end

  defp update_message(name) do
    request = %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{
        name: name,
        args: DataConverter.encode(DataConverter.ErlangTerm, [%{}])
      }
    }

    %Temporal.Api.Protocol.V1.Message{
      id: "update-1/request",
      protocol_instance_id: "update-1",
      sequencing_id: {:event_id, 3},
      body: %Google.Protobuf.Any{
        type_url: "type.googleapis.com/temporal.api.update.v1.Request",
        value: Protobuf.encode(request)
      }
    }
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
end
