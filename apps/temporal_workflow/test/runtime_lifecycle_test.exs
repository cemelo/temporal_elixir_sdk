defmodule Temporal.Workflow.RuntimeLifecycleTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.{DataConverter, Duration, FailureConverter, SearchAttributes}
  alias Temporal.Workflow.Runtime

  defmodule RemoteActivityWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      "activity"
      |> Temporal.Workflow.start_activity([], id: "activity-1")
      |> Temporal.Workflow.await()
    end
  end

  defmodule DoubleCancelActivityWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      future = Temporal.Workflow.start_activity("activity", [], id: "activity-1")
      Temporal.Workflow.cancel(future)
      Temporal.Workflow.cancel(future)
      :done
    end
  end

  defmodule DoubleCancelTimerWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      future = Temporal.Workflow.start_timer({1, :hour}, id: "timer-1")
      Temporal.Workflow.cancel(future)
      Temporal.Workflow.cancel(future)
      :done
    end
  end

  defmodule DoubleCancelNexusWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      future = Temporal.Workflow.start_nexus("endpoint", "service", "operation", "input")
      Temporal.Workflow.cancel(future)
      Temporal.Workflow.cancel(future)
      :done
    end
  end

  defmodule NamespacedChildCancellationWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      future =
        Temporal.Workflow.start_child("child-type", [],
          id: "child-1",
          namespace: "other-namespace"
        )

      Temporal.Workflow.cancel(future)
      Temporal.Workflow.cancel(future)
      :done
    end
  end

  defmodule ChildWorkflow do
    use Temporal.Workflow

    def execute([value]) do
      Temporal.Workflow.execute_child("child-type", [value], id: "child-1")
    end
  end

  defmodule NexusWorkflow do
    use Temporal.Workflow

    def execute([value]) do
      "endpoint"
      |> Temporal.Workflow.start_nexus("service", "operation", value)
      |> Temporal.Workflow.await()
    end
  end

  defmodule ExternalSignalWorkflow do
    use Temporal.Workflow

    def execute([value]) do
      "target-workflow"
      |> Temporal.Workflow.external_handle("target-run")
      |> Temporal.Workflow.signal_external("ready", [value])
      |> Temporal.Workflow.await()
    end
  end

  defmodule ExternalCancelWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      "target-workflow"
      |> Temporal.Workflow.external_handle("target-run")
      |> Temporal.Workflow.cancel_external()
      |> Temporal.Workflow.await()
    end
  end

  defmodule ExternalCancelChildTargetWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      "child-1"
      |> Temporal.Workflow.external_handle()
      |> Temporal.Workflow.cancel_external()

      :done
    end
  end

  defmodule AwaitAnyNexusWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      timer = Temporal.Workflow.start_timer({1, :hour}, id: "timer-1")
      nexus = Temporal.Workflow.start_nexus("endpoint", "service", "operation", "input")
      {_future, result} = Temporal.Workflow.await_any([timer, nexus])
      result
    end
  end

  defmodule AwaitAnyExternalWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      timer = Temporal.Workflow.start_timer({1, :hour}, id: "timer-1")

      signal =
        "target-workflow"
        |> Temporal.Workflow.external_handle()
        |> Temporal.Workflow.signal_external("ready")

      {_future, result} = Temporal.Workflow.await_any([timer, signal])
      result
    end
  end

  defmodule ContinueWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.patched?("change-1")
      Temporal.Workflow.upsert_memo(%{"phase" => "next"})

      Temporal.Workflow.upsert_search_attributes(%{
        SearchAttributes.key("CustomKeywordField", :keyword) => "elixir"
      })

      Temporal.Workflow.continue_as_new(["next"], backoff: {1, :second})
    end
  end

  test "propagates durable Activity failure and timeout causes" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"}
        }
      )

    cases = [
      {:EVENT_TYPE_ACTIVITY_TASK_FAILED, :activity_task_failed_event_attributes,
       %V1.ActivityTaskFailedEventAttributes{
         scheduled_event_id: 4,
         failure:
           FailureConverter.to_failure(%Temporal.Failure.ApplicationError{
             message: "activity failed",
             type: "Failure"
           })
       }, Temporal.Failure.ApplicationError},
      {:EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, :activity_task_timed_out_event_attributes,
       %V1.ActivityTaskTimedOutEventAttributes{
         scheduled_event_id: 4,
         failure:
           FailureConverter.to_failure(%Temporal.Failure.TimeoutError{
             message: "activity timed out",
             timeout_type: :TIMEOUT_TYPE_START_TO_CLOSE
           })
       }, Temporal.Failure.TimeoutError}
    ]

    for {event_type, field, attrs, expected_error} <- cases do
      terminal = event(5, event_type, field, attrs)

      assert {:error, {:error, error}, stacktrace} =
               Runtime.run(
                 RemoteActivityWorkflow,
                 replay_task(6),
                 base_events([]) ++ [scheduled, terminal, workflow_task_started(6)],
                 runtime_options()
               )

      assert error.__struct__ == expected_error
      assert is_list(stacktrace)
    end
  end

  test "turns durable Activity cancellation into Workflow cancellation" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"}
        }
      )

    cancelled =
      event(
        5,
        :EVENT_TYPE_ACTIVITY_TASK_CANCELED,
        :activity_task_canceled_event_attributes,
        %V1.ActivityTaskCanceledEventAttributes{
          scheduled_event_id: 4,
          details: encode(["cancelled"])
        }
      )

    assert {:ok, result} =
             Runtime.run(
               RemoteActivityWorkflow,
               replay_task(6),
               base_events([]) ++ [scheduled, cancelled, workflow_task_started(6)],
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION}] = result.commands
  end

  test "replays repeated Activity, timer, and Nexus cancellation idempotently" do
    activity_events = [
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"}
        }
      ),
      event(
        5,
        :EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
        :activity_task_cancel_requested_event_attributes,
        %V1.ActivityTaskCancelRequestedEventAttributes{scheduled_event_id: 4}
      )
    ]

    timer_events = [
      event(
        4,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: "timer-1",
          start_to_fire_timeout: Duration.to_proto({1, :hour})
        }
      ),
      event(
        5,
        :EVENT_TYPE_TIMER_CANCELED,
        :timer_canceled_event_attributes,
        %V1.TimerCanceledEventAttributes{timer_id: "timer-1", started_event_id: 4}
      )
    ]

    nexus_events = [
      event(
        4,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      ),
      event(
        5,
        :EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        :nexus_operation_cancel_requested_event_attributes,
        %V1.NexusOperationCancelRequestedEventAttributes{scheduled_event_id: 4}
      )
    ]

    for {workflow, operation_events} <- [
          {DoubleCancelActivityWorkflow, activity_events},
          {DoubleCancelTimerWorkflow, timer_events},
          {DoubleCancelNexusWorkflow, nexus_events}
        ] do
      assert {:ok, result} =
               Runtime.run(
                 workflow,
                 replay_task(6),
                 base_events([]) ++ operation_events ++ [workflow_task_started(6)],
                 runtime_options()
               )

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
               result.commands

      assert complete_result(command) == :done
    end
  end

  test "lets Activity completion win after replaying persisted cancellation" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"}
        }
      )

    cancellation =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test cancellation"}
      )

    cancel_requested =
      event(
        8,
        :EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
        :activity_task_cancel_requested_event_attributes,
        %V1.ActivityTaskCancelRequestedEventAttributes{scheduled_event_id: 4}
      )

    completed =
      event(
        9,
        :EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
        :activity_task_completed_event_attributes,
        %V1.ActivityTaskCompletedEventAttributes{
          scheduled_event_id: 4,
          result: encode(["activity-result"])
        }
      )

    events =
      base_events([]) ++
        [
          scheduled,
          cancellation,
          workflow_task_started(6),
          event(
            7,
            :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            :workflow_task_completed_event_attributes,
            %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 6}
          ),
          cancel_requested,
          completed,
          workflow_task_started(10)
        ]

    assert {:ok, result} =
             Runtime.run(RemoteActivityWorkflow, replay_task(10), events, runtime_options())

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             result.commands

    assert complete_result(command) == "activity-result"
  end

  test "preserves the Child Workflow namespace in its cancellation command" do
    assert {:ok, result} =
             Runtime.run(
               NamespacedChildCancellationWorkflow,
               task(),
               base_events([]),
               runtime_options()
             )

    assert [
             %{
               command_type: :COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
               attributes: {:start_child_workflow_execution_command_attributes, start_attrs}
             },
             %{
               command_type: :COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
               attributes: {
                 :request_cancel_external_workflow_execution_command_attributes,
                 cancel_attrs
               }
             },
             %{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}
           ] = result.commands

    assert start_attrs.namespace == "other-namespace"
    assert cancel_attrs.namespace == "other-namespace"
    assert cancel_attrs.workflow_id == "child-1"
    assert cancel_attrs.child_workflow_only
  end

  test "replays a completed Child Workflow" do
    initiated =
      event(
        4,
        :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
        :start_child_workflow_execution_initiated_event_attributes,
        %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
          workflow_id: "child-1",
          workflow_type: %WorkflowType{name: "child-type"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["input"])
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
        :child_workflow_execution_completed_event_attributes,
        %V1.ChildWorkflowExecutionCompletedEventAttributes{
          initiated_event_id: 4,
          result: encode(["child-result"])
        }
      )

    assert {:ok, result} =
             Runtime.run(
               ChildWorkflow,
               replay_task(6),
               base_events(["input"]) ++ [initiated, completed, workflow_task_started(6)],
               runtime_options()
             )

    assert [command] = result.commands
    assert complete_result(command) == "child-result"
  end

  test "requests Child Workflow cancellation and deterministically replays its completion" do
    initiated =
      event(
        4,
        :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
        :start_child_workflow_execution_initiated_event_attributes,
        %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
          workflow_id: "child-1",
          workflow_type: %WorkflowType{name: "child-type"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["input"])
        }
      )

    cancellation =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test cancellation"}
      )

    first_events = base_events(["input"]) ++ [initiated, cancellation, workflow_task_started(6)]

    assert {:ok, first} =
             Runtime.run(ChildWorkflow, replay_task(6), first_events, runtime_options())

    assert first.blocked?

    assert [
             %{
               command_type: :COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
               attributes: {:request_cancel_external_workflow_execution_command_attributes, attrs}
             }
           ] = first.commands

    assert attrs.workflow_id == "child-1"
    assert attrs.child_workflow_only

    cancel_initiated =
      event(
        8,
        :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :request_cancel_external_workflow_execution_initiated_event_attributes,
        %V1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{workflow_id: "child-1"},
          control: "external-cancel-1",
          child_workflow_only: true
        }
      )

    child_cancelled =
      event(
        9,
        :EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
        :child_workflow_execution_canceled_event_attributes,
        %V1.ChildWorkflowExecutionCanceledEventAttributes{
          workflow_execution: %WorkflowExecution{workflow_id: "child-1"},
          initiated_event_id: 4,
          details: encode(["cancelled"])
        }
      )

    final_events =
      first_events ++
        [
          event(
            7,
            :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            :workflow_task_completed_event_attributes,
            %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 6}
          ),
          cancel_initiated,
          child_cancelled,
          workflow_task_started(10)
        ]

    assert {:ok, replay} =
             Runtime.run(ChildWorkflow, replay_task(10), final_events, runtime_options())

    assert [%{command_type: :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION}] = replay.commands
  end

  test "lets Child Workflow completion win after replaying persisted cancellation" do
    initiated =
      event(
        4,
        :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
        :start_child_workflow_execution_initiated_event_attributes,
        %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
          workflow_id: "child-1",
          workflow_type: %WorkflowType{name: "child-type"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["input"])
        }
      )

    cancellation =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test cancellation"}
      )

    cancel_initiated =
      event(
        8,
        :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :request_cancel_external_workflow_execution_initiated_event_attributes,
        %V1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{workflow_id: "child-1"},
          control: "external-cancel-1",
          child_workflow_only: true
        }
      )

    child_completed =
      event(
        9,
        :EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
        :child_workflow_execution_completed_event_attributes,
        %V1.ChildWorkflowExecutionCompletedEventAttributes{
          workflow_execution: %WorkflowExecution{workflow_id: "child-1"},
          initiated_event_id: 4,
          result: encode(["child-result"])
        }
      )

    events =
      base_events(["input"]) ++
        [
          initiated,
          cancellation,
          workflow_task_started(6),
          event(
            7,
            :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            :workflow_task_completed_event_attributes,
            %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 6}
          ),
          cancel_initiated,
          child_completed,
          workflow_task_started(10)
        ]

    assert {:ok, result} =
             Runtime.run(ChildWorkflow, replay_task(10), events, runtime_options())

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             result.commands

    assert complete_result(command) == "child-result"
  end

  test "external cancellation is identified by its target, not by the child-only flag" do
    cancel_initiated = external_cancel_initiated("child-1", child_workflow_only: true)

    assert {:ok, result} =
             Runtime.run(
               ExternalCancelChildTargetWorkflow,
               replay_task(5),
               base_events([]) ++ [cancel_initiated, workflow_task_started(5)],
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands

    other_target = external_cancel_initiated("other-workflow", child_workflow_only: true)

    assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _stacktrace} =
             Runtime.run(
               ExternalCancelChildTargetWorkflow,
               replay_task(5),
               base_events([]) ++ [other_target, workflow_task_started(5)],
               runtime_options()
             )
  end

  defp external_cancel_initiated(workflow_id, options) do
    event(
      4,
      :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      :request_cancel_external_workflow_execution_initiated_event_attributes,
      %V1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
        workflow_execution: %WorkflowExecution{workflow_id: workflow_id},
        control: "external-cancel-1",
        child_workflow_only: Keyword.get(options, :child_workflow_only, false)
      }
    )
  end

  test "raises a Child Workflow's durable failure cause" do
    initiated =
      event(
        4,
        :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
        :start_child_workflow_execution_initiated_event_attributes,
        %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
          workflow_id: "child-1",
          workflow_type: %WorkflowType{name: "child-type"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["input"])
        }
      )

    failure =
      FailureConverter.to_failure(%Temporal.Failure.ApplicationError{
        message: "child failed",
        type: "ChildFailure"
      })

    failed =
      event(
        5,
        :EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
        :child_workflow_execution_failed_event_attributes,
        %V1.ChildWorkflowExecutionFailedEventAttributes{
          initiated_event_id: 4,
          failure: failure
        }
      )

    assert {:error,
            {:error,
             %Temporal.Failure.ApplicationError{
               message: "child failed",
               type: "ChildFailure"
             }}, _stacktrace} =
             Runtime.run(
               ChildWorkflow,
               replay_task(6),
               base_events(["input"]) ++ [initiated, failed, workflow_task_started(6)],
               runtime_options()
             )
  end

  test "replays a completed Nexus operation" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        :nexus_operation_completed_event_attributes,
        %V1.NexusOperationCompletedEventAttributes{
          scheduled_event_id: 4,
          result: DataConverter.encode_one!(Temporal.Common.DataConverter.Default, "nexus-result")
        }
      )

    assert {:ok, result} =
             Runtime.run(
               NexusWorkflow,
               replay_task(6),
               base_events(["input"]) ++ [scheduled, completed, workflow_task_started(6)],
               runtime_options()
             )

    assert [command] = result.commands
    assert complete_result(command) == "nexus-result"
  end

  test "requests Nexus cancellation and deterministically replays its completion" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      )

    cancellation =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test cancellation"}
      )

    first_events = base_events(["input"]) ++ [scheduled, cancellation, workflow_task_started(6)]

    assert {:ok, first} =
             Runtime.run(NexusWorkflow, replay_task(6), first_events, runtime_options())

    assert first.blocked?

    assert [
             %{
               command_type: :COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
               attributes: {:request_cancel_nexus_operation_command_attributes, attrs}
             }
           ] = first.commands

    assert attrs.scheduled_event_id == 4

    cancel_requested =
      event(
        8,
        :EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        :nexus_operation_cancel_requested_event_attributes,
        %V1.NexusOperationCancelRequestedEventAttributes{scheduled_event_id: 4}
      )

    cancelled =
      event(
        9,
        :EVENT_TYPE_NEXUS_OPERATION_CANCELED,
        :nexus_operation_canceled_event_attributes,
        %V1.NexusOperationCanceledEventAttributes{scheduled_event_id: 4}
      )

    final_events =
      first_events ++
        [
          event(
            7,
            :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            :workflow_task_completed_event_attributes,
            %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 6}
          ),
          cancel_requested,
          cancelled,
          workflow_task_started(10)
        ]

    assert {:ok, replay} =
             Runtime.run(NexusWorkflow, replay_task(10), final_events, runtime_options())

    assert [%{command_type: :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION}] = replay.commands
  end

  test "lets Nexus completion win after replaying persisted cancellation" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      )

    cancellation =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test cancellation"}
      )

    cancel_requested =
      event(
        8,
        :EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        :nexus_operation_cancel_requested_event_attributes,
        %V1.NexusOperationCancelRequestedEventAttributes{scheduled_event_id: 4}
      )

    completed =
      event(
        9,
        :EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        :nexus_operation_completed_event_attributes,
        %V1.NexusOperationCompletedEventAttributes{
          scheduled_event_id: 4,
          result: DataConverter.encode_one!(Temporal.Common.DataConverter.Default, "nexus-result")
        }
      )

    events =
      base_events(["input"]) ++
        [
          scheduled,
          cancellation,
          workflow_task_started(6),
          event(
            7,
            :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
            :workflow_task_completed_event_attributes,
            %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 6}
          ),
          cancel_requested,
          completed,
          workflow_task_started(10)
        ]

    assert {:ok, result} =
             Runtime.run(NexusWorkflow, replay_task(10), events, runtime_options())

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             result.commands

    assert complete_result(command) == "nexus-result"
  end

  test "raises the durable failure when a Nexus operation times out" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      )

    failure =
      FailureConverter.to_failure(%Temporal.Failure.ApplicationError{
        message: "Nexus timed out",
        type: "NexusTimeout"
      })

    timed_out =
      event(
        5,
        :EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
        :nexus_operation_timed_out_event_attributes,
        %V1.NexusOperationTimedOutEventAttributes{scheduled_event_id: 4, failure: failure}
      )

    assert {:error,
            {:error,
             %Temporal.Failure.ApplicationError{
               message: "Nexus timed out",
               type: "NexusTimeout"
             }}, _stacktrace} =
             Runtime.run(
               NexusWorkflow,
               replay_task(6),
               base_events(["input"]) ++ [scheduled, timed_out, workflow_task_started(6)],
               runtime_options()
             )
  end

  test "replays a completed external Workflow Signal" do
    initiated =
      event(
        4,
        :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :signal_external_workflow_execution_initiated_event_attributes,
        %V1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{
            workflow_id: "target-workflow",
            run_id: "target-run"
          },
          signal_name: "ready",
          input: encode(["value"]),
          control: "external-signal-1"
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
        :external_workflow_execution_signaled_event_attributes,
        %V1.ExternalWorkflowExecutionSignaledEventAttributes{initiated_event_id: 4}
      )

    assert {:ok, result} =
             Runtime.run(
               ExternalSignalWorkflow,
               replay_task(6),
               base_events(["value"]) ++ [initiated, completed, workflow_task_started(6)],
               runtime_options()
             )

    assert [command] = result.commands
    assert complete_result(command) == :ok
  end

  test "replays completed and failed external Workflow cancellation" do
    initiated =
      event(
        4,
        :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :request_cancel_external_workflow_execution_initiated_event_attributes,
        %V1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{
            workflow_id: "target-workflow",
            run_id: "target-run"
          },
          control: "external-cancel-1"
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :external_workflow_execution_cancel_requested_event_attributes,
        %V1.ExternalWorkflowExecutionCancelRequestedEventAttributes{initiated_event_id: 4}
      )

    assert {:ok, success} =
             Runtime.run(
               ExternalCancelWorkflow,
               replay_task(6),
               base_events([]) ++ [initiated, completed, workflow_task_started(6)],
               runtime_options()
             )

    assert [command] = success.commands
    assert complete_result(command) == :ok

    failed =
      event(
        5,
        :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
        :request_cancel_external_workflow_execution_failed_event_attributes,
        %V1.RequestCancelExternalWorkflowExecutionFailedEventAttributes{
          initiated_event_id: 4,
          cause:
            :CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
        }
      )

    assert {:error, {:error, %Temporal.Failure.ApplicationError{message: message}}, _stacktrace} =
             Runtime.run(
               ExternalCancelWorkflow,
               replay_task(6),
               base_events([]) ++ [initiated, failed, workflow_task_started(6)],
               runtime_options()
             )

    assert message =~ "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND"
  end

  test "reports a failed external Workflow Signal" do
    initiated =
      event(
        4,
        :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :signal_external_workflow_execution_initiated_event_attributes,
        %V1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{
            workflow_id: "target-workflow",
            run_id: "target-run"
          },
          signal_name: "ready",
          input: encode(["value"]),
          control: "external-signal-1"
        }
      )

    failed =
      event(
        5,
        :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
        :signal_external_workflow_execution_failed_event_attributes,
        %V1.SignalExternalWorkflowExecutionFailedEventAttributes{
          initiated_event_id: 4,
          cause:
            :SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
        }
      )

    assert {:error, {:error, %Temporal.Failure.ApplicationError{message: message}}, _stacktrace} =
             Runtime.run(
               ExternalSignalWorkflow,
               replay_task(6),
               base_events(["value"]) ++ [initiated, failed, workflow_task_started(6)],
               runtime_options()
             )

    assert message =~ "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND"
  end

  test "await_any recognizes completed Nexus and external operation futures" do
    timer =
      event(
        4,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: "timer-1",
          start_to_fire_timeout: Duration.to_proto({1, :hour})
        }
      )

    nexus_scheduled =
      event(
        5,
        :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        :nexus_operation_scheduled_event_attributes,
        %V1.NexusOperationScheduledEventAttributes{
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          input: encode_one("input")
        }
      )

    nexus_completed =
      event(
        6,
        :EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        :nexus_operation_completed_event_attributes,
        %V1.NexusOperationCompletedEventAttributes{
          scheduled_event_id: 5,
          result: DataConverter.encode_one!(Temporal.Common.DataConverter.Default, "nexus")
        }
      )

    assert {:ok, nexus_result} =
             Runtime.run(
               AwaitAnyNexusWorkflow,
               replay_task(7),
               base_events([]) ++
                 [timer, nexus_scheduled, nexus_completed, workflow_task_started(7)],
               runtime_options()
             )

    assert [nexus_command] = nexus_result.commands
    assert complete_result(nexus_command) == "nexus"

    signal_initiated =
      event(
        5,
        :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        :signal_external_workflow_execution_initiated_event_attributes,
        %V1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
          workflow_execution: %WorkflowExecution{workflow_id: "target-workflow"},
          signal_name: "ready",
          control: "external-signal-1"
        }
      )

    signal_completed =
      event(
        6,
        :EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
        :external_workflow_execution_signaled_event_attributes,
        %V1.ExternalWorkflowExecutionSignaledEventAttributes{initiated_event_id: 5}
      )

    assert {:ok, external_result} =
             Runtime.run(
               AwaitAnyExternalWorkflow,
               replay_task(7),
               base_events([]) ++
                 [timer, signal_initiated, signal_completed, workflow_task_started(7)],
               runtime_options()
             )

    assert [external_command] = external_result.commands
    assert complete_result(external_command) == :ok
  end

  test "emits patch, memo, Search Attribute, and continue-as-new commands in order" do
    assert {:ok, result} =
             Runtime.run(ContinueWorkflow, task(), base_events([]), runtime_options())

    assert Enum.map(result.commands, & &1.command_type) == [
             :COMMAND_TYPE_RECORD_MARKER,
             :COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
             :COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
             :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION
           ]
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "workflow-type"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp replay_task(started_event_id) do
    %{task() | previous_started_event_id: 3, started_event_id: started_event_id}
  end

  defp base_events(args) do
    started_attrs = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_type: %WorkflowType{name: "workflow-type"},
      task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      input: encode(args),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        started_attrs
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

  defp complete_result(command) do
    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    attrs.result |> decode() |> List.first()
  end

  defp encode(values), do: DataConverter.encode(Temporal.Common.DataConverter.Default, values)

  defp encode_one(value),
    do: DataConverter.encode_one!(Temporal.Common.DataConverter.Default, value)

  defp decode(payloads), do: DataConverter.decode(Temporal.Common.DataConverter.Default, payloads)
  defp runtime_options, do: [namespace: "default", task_queue: "test"]
end
