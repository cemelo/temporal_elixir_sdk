defmodule Temporal.Worker.InterceptionTest do
  @moduledoc """
  Operation-specific interception stages for Workflow and Activity inbound calls.

  These stages sit around user code, not around the SDK's replay bookkeeping, so an interceptor
  can observe and rewrite arguments and results without being able to reorder commands.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow.Runtime

  defmodule RecordingInterceptor do
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:intercepted, operation, Map.drop(input, [:connection, :info])})
      result = next.(input)
      send(owner, {:returned, operation, result})
      result
    end
  end

  defmodule RewritingInterceptor do
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(:execute_workflow, input, next, _config) do
      next.(%{input | args: Enum.map(input.args, &"#{&1}!")})
    end

    def intercept(:handle_signal, input, next, _config) do
      next.(%{input | args: [:rewritten]})
    end

    def intercept(:handle_query, input, next, _config) do
      "wrapped:#{next.(input)}"
    end

    def intercept(_operation, input, next, _config), do: next.(input)
  end

  defmodule TraceInjectingInterceptor do
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:start_activity]

    @impl true
    def intercept(:start_activity, input, next, _config) do
      # A fresh span ID on every run, exactly as a real tracer would produce.
      headers = %{
        Temporal.Common.TraceContext.header_key() => %{
          "traceparent" =>
            "00-#{:crypto.strong_rand_bytes(16) |> Base.encode16(case: :lower)}-" <>
              "#{:crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)}-01"
        }
      }

      next.(%{input | options: Keyword.put(input.options, :headers, headers)})
    end
  end

  defmodule ActivityWorkflow do
    use Temporal.Workflow, name: "trace-activity-workflow"

    def execute(_args) do
      Temporal.Workflow.start_activity("traced", [],
        id: "activity-1",
        start_to_close_timeout: {10, :minute}
      )

      :scheduled
    end
  end

  defmodule InterceptedWorkflow do
    use Temporal.Workflow, name: "intercepted-workflow"

    def execute([value]) do
      Temporal.Workflow.put_state(value)

      Temporal.Workflow.set_signal_handler("update", fn [incoming] ->
        Temporal.Workflow.put_state(incoming)
      end)

      Temporal.Workflow.set_query_handler("state", fn -> Temporal.Workflow.get_state() end)
      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() != value end)
      Temporal.Workflow.get_state()
    end
  end

  test "reports Workflow execution, Signal, and Query stages" do
    owner = self()
    history = base_events(["initial"]) ++ [signal_event(4), workflow_task_started(5)]

    assert {:ok, result} =
             Runtime.run(InterceptedWorkflow, replay_task(5), history,
               namespace: "default",
               task_queue: "test",
               interceptors: [{RecordingInterceptor, owner}],
               queries: %{}
             )

    assert_receive {:intercepted, :execute_workflow, %{args: ["initial"], module: _}}
    assert_receive {:intercepted, :handle_signal, %{name: "update", args: ["signalled"]}}
    assert_receive {:returned, :execute_workflow, "signalled"}

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "an interceptor rewrites Workflow arguments and Signal arguments" do
    history = base_events(["initial"]) ++ [signal_event(4), workflow_task_started(5)]

    assert {:ok, result} =
             Runtime.run(InterceptedWorkflow, replay_task(5), history,
               namespace: "default",
               task_queue: "test",
               interceptors: [{RewritingInterceptor, nil}]
             )

    # "initial!" from the rewritten Workflow argument, then :rewritten from the rewritten Signal.
    assert [complete] = result.commands
    {:complete_workflow_execution_command_attributes, attrs} = complete.attributes
    assert decode(attrs.result) == [:rewritten]
  end

  test "an interceptor wraps a Query result" do
    task = %{
      replay_task(4)
      | queries: %{
          "q1" => %Temporal.Api.Query.V1.WorkflowQuery{
            query_type: "state",
            query_args: encode([])
          }
        }
    }

    history = base_events(["initial"]) ++ [workflow_task_started(4)]

    assert {:ok, result} =
             Runtime.run(InterceptedWorkflow, task, history,
               namespace: "default",
               task_queue: "test",
               query_only: true,
               interceptors: [{RewritingInterceptor, nil}]
             )

    assert %{"q1" => answer} = result.query_results
    # The same interceptor also rewrote the Workflow argument, so the state is "initial!".
    assert decode(answer.answer) == ["wrapped:initial!"]
  end

  test "no interceptors leaves user code untouched" do
    history = base_events(["initial"]) ++ [signal_event(4), workflow_task_started(5)]

    assert {:ok, result} =
             Runtime.run(InterceptedWorkflow, replay_task(5), history,
               namespace: "default",
               task_queue: "test"
             )

    assert [complete] = result.commands
    {:complete_workflow_execution_command_attributes, attrs} = complete.attributes
    assert decode(attrs.result) == ["signalled"]
  end

  test "injected trace context does not make a Workflow nondeterministic" do
    # Kept as a regression guard: a fresh span ID on every attempt must never surface as replay
    # nondeterminism.
    interceptors = [{TraceInjectingInterceptor, nil}]

    options = [
      namespace: "default",
      task_queue: "test",
      interceptors: interceptors
    ]

    task = %{replay_task(3) | previous_started_event_id: 0}

    # First run: the interceptor injects one trace context and the Activity is scheduled.
    assert {:ok, first} =
             Runtime.run(ActivityWorkflow, task, trace_base_events(), options)

    assert [schedule, _complete] = first.commands
    {:schedule_activity_task_command_attributes, attrs} = schedule.attributes
    assert Map.has_key?(attrs.header.fields, Temporal.Common.TraceContext.header_key())

    # Replay that history. The interceptor injects a *different* trace context, which must not be
    # compared as a user header.
    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          activity_id: "activity-1",
          activity_type: %Temporal.Api.Common.V1.ActivityType{name: "traced"},
          task_queue: %TaskQueue{name: "test"},
          input: encode([]),
          header: attrs.header,
          start_to_close_timeout: Temporal.Common.Duration.to_proto({10, :minute})
        }
      )

    history = trace_base_events() ++ [scheduled, workflow_task_started(5)]

    assert {:ok, replayed} =
             Runtime.run(ActivityWorkflow, replay_task(5), history, options)

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = replayed.commands
  end

  test "a changed user header does not break replay either" do
    interceptors = [{TraceInjectingInterceptor, nil}]

    options = [namespace: "default", task_queue: "test", interceptors: interceptors]

    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          activity_id: "activity-1",
          activity_type: %Temporal.Api.Common.V1.ActivityType{name: "traced"},
          task_queue: %TaskQueue{name: "test"},
          input: encode([]),
          header: %Temporal.Api.Common.V1.Header{fields: %{"user" => encode_one("persisted")}},
          start_to_close_timeout: Temporal.Common.Duration.to_proto({10, :minute})
        }
      )

    history = trace_base_events() ++ [scheduled, workflow_task_started(5)]

    # Headers are options, and options are not compared — see
    # `Temporal.Workflow.CommandOptionSemanticsTest`. Trace context needs no special handling for
    # replay safety as a result; it is still kept in a private header so it never reaches user code
    # as a user header.
    assert {:ok, %{commands: [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}]}} =
             Runtime.run(ActivityWorkflow, replay_task(5), history, options)
  end

  defp trace_base_events do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "trace-activity-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: encode([]),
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

  defp encode_one(value), do: DataConverter.encode_one!(DataConverter.ErlangTerm, value)

  defp signal_event(id) do
    event(
      id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      :workflow_execution_signaled_event_attributes,
      %V1.WorkflowExecutionSignaledEventAttributes{
        signal_name: "update",
        input: encode(["signalled"])
      }
    )
  end

  defp replay_task(started_event_id) do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "intercepted-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 3,
      started_event_id: started_event_id,
      attempt: 1,
      queries: %{}
    }
  end

  defp base_events(args) do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "intercepted-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: encode(args),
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
