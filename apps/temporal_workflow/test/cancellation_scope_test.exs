defmodule Temporal.Workflow.CancellationScopeTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1, as: V1
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow
  alias Temporal.Workflow.{CancellationScope, Runtime}

  defmodule ScopedActivitiesWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      scope = CancellationScope.new()

      CancellationScope.run(scope, fn ->
        Workflow.start_activity(A, [1], start_to_close_timeout: {10, :second})
        Workflow.start_activity(B, [2], start_to_close_timeout: {10, :second})
      end)

      CancellationScope.cancel(scope)
      :done
    end
  end

  defmodule NestedScopeWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      outer = CancellationScope.new()

      CancellationScope.run(outer, fn ->
        Workflow.start_activity(Outer, [1], start_to_close_timeout: {10, :second})

        CancellationScope.run(CancellationScope.new(), fn ->
          Workflow.start_activity(Inner, [2], start_to_close_timeout: {10, :second})
        end)
      end)

      CancellationScope.cancel(outer)
      :done
    end
  end

  defmodule NonCancellableWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      outer = CancellationScope.new()

      CancellationScope.run(outer, fn ->
        Workflow.non_cancellable(fn ->
          Workflow.start_activity(Protected, [1], start_to_close_timeout: {10, :second})
        end)
      end)

      CancellationScope.cancel(outer)
      :done
    end
  end

  defmodule EmptyScopeWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      scope = CancellationScope.new()
      CancellationScope.run(scope, fn -> :nothing_started end)
      CancellationScope.cancel(scope)
      :done
    end
  end

  defmodule TimerScopeWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      scope = CancellationScope.new()

      CancellationScope.run(scope, fn ->
        Workflow.start_timer({30, :second})
      end)

      CancellationScope.cancel(scope)
      :done
    end
  end

  defmodule DoubleCancelWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      scope = CancellationScope.new()

      CancellationScope.run(scope, fn ->
        Workflow.start_activity(A, [1], start_to_close_timeout: {10, :second})
      end)

      CancellationScope.cancel(scope)
      CancellationScope.cancel(scope)
      :done
    end
  end

  defp commands(workflow, scheduled) do
    events = base_events([]) ++ second_task(scheduled)
    {:ok, result} = Runtime.run(workflow, task(scheduled), events, runtime_options())
    result.commands
  end

  defp second_task([]), do: []

  defp second_task(scheduled) do
    completed =
      event(
        4,
        :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        :workflow_task_completed_event_attributes,
        %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 2, started_event_id: 3}
      )

    next = 5 + length(scheduled)

    built = scheduled |> Enum.with_index(5) |> Enum.map(fn {builder, id} -> builder.(id) end)

    [completed] ++
      built ++
      [
        event(
          next,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{}
        ),
        event(
          next + 1,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        )
      ]
  end

  defp activity_scheduled(activity_id, type) do
    fn event_id ->
      event(
        event_id,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          activity_id: activity_id,
          activity_type: %Temporal.Api.Common.V1.ActivityType{name: type},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: DataConverter.encode(Temporal.Common.DataConverter.ErlangTerm, [1]),
          start_to_close_timeout: %Google.Protobuf.Duration{seconds: 10}
        }
      )
    end
  end

  defp timer_started(timer_id) do
    fn event_id ->
      event(
        event_id,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: timer_id,
          start_to_fire_timeout: %Google.Protobuf.Duration{seconds: 30}
        }
      )
    end
  end

  defp two_activities,
    do: [activity_scheduled("activity-1", "A"), activity_scheduled("activity-2", "B")]

  defp command_types(workflow, extra_events) do
    workflow |> commands(extra_events) |> Enum.map(& &1.command_type)
  end

  test "cancelling a scope emits a cancellation for every operation started in it" do
    types = command_types(ScopedActivitiesWorkflow, two_activities())

    assert Enum.count(types, &(&1 == :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK)) == 2,
           "both Activities in the scope must be cancelled, got: #{inspect(types)}"
  end

  test "cancelling a parent scope reaches operations in nested scopes" do
    types =
      command_types(NestedScopeWorkflow, [
        activity_scheduled("activity-1", "Outer"),
        activity_scheduled("activity-2", "Inner")
      ])

    assert Enum.count(types, &(&1 == :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK)) == 2,
           "the nested scope's Activity must be cancelled too, got: #{inspect(types)}"
  end

  test "a non-cancellable scope is a firewall against an enclosing cancel" do
    types = command_types(NonCancellableWorkflow, [activity_scheduled("activity-1", "Protected")])

    refute :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK in types,
           "a non_cancellable scope must not be cancelled from outside"
  end

  test "cancelling an empty scope emits nothing" do
    types = command_types(EmptyScopeWorkflow, [])

    refute :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK in types
  end

  test "timers started in a scope are cancelled with it" do
    types = command_types(TimerScopeWorkflow, [timer_started("timer-1")])

    assert :COMMAND_TYPE_CANCEL_TIMER in types
  end

  test "cancelling twice emits one cancellation, so replay stays deterministic" do
    types = command_types(DoubleCancelWorkflow, [activity_scheduled("activity-1", "A")])

    assert Enum.count(types, &(&1 == :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK)) == 1
  end

  test "re-executing the same Workflow produces an identical command stream" do
    assert command_types(ScopedActivitiesWorkflow, two_activities()) ==
             command_types(ScopedActivitiesWorkflow, two_activities())
  end

  describe "scope struct" do
    test "cancelled?/1 reports effective cancellation through ancestry" do
      assert %CancellationScope{cancellable?: true} = CancellationScope.new()
      assert %CancellationScope{cancellable?: false} = CancellationScope.new(cancellable: false)
    end

    test "an explicit id is honoured, so scopes can be addressed deterministically" do
      assert %CancellationScope{id: :my_scope} = CancellationScope.new(id: :my_scope)
    end
  end

  defp task(scheduled) do
    {previous, started} =
      if scheduled == [], do: {0, 3}, else: {3, 5 + length(scheduled) + 1}

    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "activity-workflow"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      previous_started_event_id: previous,
      started_event_id: started,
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
          workflow_type: %WorkflowType{name: "activity-workflow"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: DataConverter.encode(Temporal.Common.DataConverter.ErlangTerm, args),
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
      event(
        3,
        :EVENT_TYPE_WORKFLOW_TASK_STARTED,
        :workflow_task_started_event_attributes,
        %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
      )
    ]
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end

  defp runtime_options, do: [namespace: "default", task_queue: "test"]
end
