defmodule Temporal.Workflow.CommandOptionSemanticsTest do
  @moduledoc """
  What replay compares, and — just as importantly — what it does not.

  Nondeterminism detection matches Temporal's `sdk-core`: command **kind**, command **order**, and
  the **identity** fields an operation is addressed by. Options are deliberately excluded.

  The negative cases below are not gaps. Comparing options produces *false* nondeterminism, which
  fails a Workflow Task permanently even though the Workflow code never changed. Options drift for
  reasons unrelated to Workflow code: the server resolves defaults before persisting and those
  defaults change between server versions, payload bytes change whenever a Data Converter or
  payload codec changes, and other SDKs pick different option defaults.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, Header, Priority, RetryPolicy, WorkflowExecution}
  alias Temporal.Api.Common.V1.WorkflowType
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.{DataConverter, Duration}
  alias Temporal.Failure.DeterminismError
  alias Temporal.Workflow.Runtime

  @namespace "test-namespace"

  defmodule OptionWorkflow do
    use Temporal.Workflow, name: "option-workflow"

    def execute([:activity, options]) do
      Temporal.Workflow.start_activity(
        Keyword.get(options, :type, "option-activity"),
        Keyword.get(options, :args, ["arg"]),
        Keyword.merge(
          [id: "activity-1", task_queue: "test"],
          Keyword.drop(options, [:type, :args])
        )
      )

      :done
    end

    def execute([:child, options]) do
      Temporal.Workflow.start_child(
        Keyword.get(options, :type, "option-child"),
        Keyword.get(options, :args, ["arg"]),
        Keyword.merge([id: "child-1", task_queue: "test"], Keyword.drop(options, [:type, :args]))
      )

      :done
    end

    def execute([:nexus, options]) do
      Temporal.Workflow.start_nexus(
        Keyword.get(options, :endpoint, "endpoint"),
        "service",
        "operation",
        "input",
        Keyword.drop(options, [:endpoint])
      )

      :done
    end

    def execute([:cancel_external, options]) do
      {run_id, options} = Keyword.pop(options, :run_id, "")
      {namespace, options} = Keyword.pop(options, :namespace)
      {workflow_id, options} = Keyword.pop(options, :workflow_id, "target-workflow")

      workflow_id
      |> Temporal.Workflow.external_handle(run_id, namespace: namespace)
      |> Temporal.Workflow.cancel_external(options)

      :done
    end

    def execute([:activity_then_timer, _options]) do
      Temporal.Workflow.start_activity("option-activity", ["arg"],
        id: "activity-1",
        task_queue: "test"
      )

      Temporal.Workflow.start_timer({1, :second}, id: "timer-1")
      :done
    end

    def execute([:timer, options]) do
      Temporal.Workflow.start_timer(
        Keyword.get(options, :duration, {1, :second}),
        id: Keyword.get(options, :id, "timer-1")
      )

      :done
    end
  end

  describe "identity is compared" do
    test "a changed Activity ID or type is nondeterministic" do
      assert_nondeterministic([:activity, [id: "activity-2"]], activity_event())
      assert_nondeterministic([:activity, [type: "other-activity"]], activity_event())
    end

    test "a changed Child Workflow ID or type is nondeterministic" do
      assert_nondeterministic([:child, [id: "child-2"]], child_event())
      assert_nondeterministic([:child, [type: "other-child"]], child_event())
    end

    test "a changed timer ID is nondeterministic" do
      assert_nondeterministic([:timer, [id: "timer-2"]], timer_event())
    end

    test "a changed Nexus endpoint is nondeterministic" do
      assert_nondeterministic([:nexus, [endpoint: "other-endpoint"]], nexus_event())
    end

    test "a changed external cancellation target is nondeterministic" do
      assert_nondeterministic(
        [:cancel_external, [workflow_id: "other-workflow"]],
        cancel_event()
      )
    end

    test "a command of the wrong kind is nondeterministic" do
      assert_nondeterministic([:activity, []], timer_event())
    end
  end

  describe "options are not compared, matching sdk-core" do
    test "Activity timeouts" do
      for option <- [
            :schedule_to_close_timeout,
            :schedule_to_start_timeout,
            :start_to_close_timeout,
            :heartbeat_timeout
          ] do
        assert :ok == replay([:activity, [{option, {30, :second}}]], activity_event())
      end
    end

    test "Activity retry policy" do
      policy = %{
        initial_interval: {5, :second},
        backoff_coefficient: 3.0,
        maximum_interval: {50, :second},
        maximum_attempts: 7,
        non_retryable_error_types: ["Nope"]
      }

      assert :ok == replay([:activity, [retry_policy: policy]], activity_event())
    end

    test "Activity input, headers, and Task Queue" do
      assert :ok == replay([:activity, [args: ["changed"]]], activity_event())
      assert :ok == replay([:activity, [headers: %{"trace" => "changed"}]], activity_event())
      assert :ok == replay([:activity, [task_queue: "other-queue"]], activity_event())
    end

    test "Activity priority and Build ID behaviour" do
      assert :ok ==
               replay([:activity, [priority: %Priority{priority_key: 4}]], activity_event())

      assert :ok == replay([:activity, [use_workflow_build_id: true]], activity_event())
    end

    test "Child Workflow timeouts, retry policy, cron, and policies" do
      options = [
        execution_timeout: {2, :hour},
        run_timeout: {1, :hour},
        task_timeout: {5, :second},
        retry_policy: %{initial_interval: {1, :second}},
        cron_schedule: "0 * * * *",
        id_reuse_policy: :WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        parent_close_policy: :PARENT_CLOSE_POLICY_ABANDON,
        namespace: "other-namespace"
      ]

      for {key, value} <- options do
        assert :ok == replay([:child, [{key, value}]], child_event()),
               "changing #{key} should not be reported as nondeterminism"
      end
    end

    test "the Child Workflow Workflow Task timeout the server resolves from cluster config" do
      persisted = child_event(workflow_task_timeout: Duration.to_proto({10, :second}))

      assert :ok == replay([:child, []], persisted)
      assert :ok == replay([:child, [task_timeout: {5, :second}]], persisted)
    end

    test "Nexus timeouts" do
      for option <- [
            :schedule_to_close_timeout,
            :schedule_to_start_timeout,
            :start_to_close_timeout
          ] do
        assert :ok == replay([:nexus, [{option, {30, :second}}]], nexus_event())
      end
    end

    test "external cancellation reason, run ID, and child-only flag" do
      assert :ok == replay([:cancel_external, [reason: "changed"]], cancel_event())
      assert :ok == replay([:cancel_external, [child_workflow_only: true]], cancel_event())
      assert :ok == replay([:cancel_external, [run_id: "pinned-run"]], cancel_event())
    end

    test "timer duration" do
      assert :ok == replay([:timer, [duration: {99, :second}]], timer_event())
    end

    test "a server-resolved Activity retry policy against a command that set none" do
      persisted =
        activity_event(
          retry_policy: %RetryPolicy{
            initial_interval: Duration.to_proto({1, :second}),
            backoff_coefficient: 2.0,
            maximum_interval: Duration.to_proto({100, :second})
          }
        )

      assert :ok == replay([:activity, []], persisted)
    end

    test "SDK-private headers a Worker adds on its own" do
      persisted =
        activity_event(
          header: %Header{
            fields: %{"sdk_data" => encode_one(%{}), "_tracer-data" => encode_one(%{})}
          }
        )

      assert :ok == replay([:activity, []], persisted)
    end
  end

  describe "order and count are compared" do
    test "a Workflow emitting fewer commands than history is nondeterministic" do
      history =
        base_events([:activity, []]) ++
          [activity_event(), timer_event(5), workflow_task_started(6)]

      assert {:error, {:error, %DeterminismError{}}, _stacktrace} =
               Runtime.run(OptionWorkflow, replay_task(6), history, runtime_options())
    end

    test "a Workflow emitting commands in a different order is nondeterministic" do
      history =
        base_events([:activity_then_timer, []]) ++
          [timer_event(4), activity_event([], 5), workflow_task_started(6)]

      assert {:error, {:error, %DeterminismError{}}, _stacktrace} =
               Runtime.run(OptionWorkflow, replay_task(6), history, runtime_options())
    end

    test "the same commands in the recorded order replay cleanly" do
      history =
        base_events([:activity_then_timer, []]) ++
          [activity_event(), timer_event(5), workflow_task_started(6)]

      assert {:ok, %{commands: [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}]}} =
               Runtime.run(OptionWorkflow, replay_task(6), history, runtime_options())
    end
  end

  defp replay(args, command_event) do
    case run(args, command_event) do
      {:ok, %{commands: [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}]}} -> :ok
      other -> other
    end
  end

  defp assert_nondeterministic(args, command_event) do
    assert {:error, {:error, %DeterminismError{}}, stacktrace} = run(args, command_event)
    assert is_list(stacktrace)
  end

  defp run(args, command_event) do
    history = base_events(args) ++ [command_event, workflow_task_started(5)]
    Runtime.run(OptionWorkflow, replay_task(5), history, runtime_options())
  end

  defp runtime_options, do: [namespace: @namespace, task_queue: "test"]

  defp activity_event(overrides \\ []), do: activity_event(overrides, 4)

  defp activity_event(overrides, event_id) do
    attrs =
      struct!(
        %V1.ActivityTaskScheduledEventAttributes{
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "option-activity"},
          task_queue: %TaskQueue{name: "test"},
          input: encode(["arg"]),
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          workflow_task_completed_event_id: 3
        },
        overrides
      )

    event(
      event_id,
      :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      :activity_task_scheduled_event_attributes,
      attrs
    )
  end

  defp child_event(overrides \\ []) do
    attrs =
      struct!(
        %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
          namespace: @namespace,
          workflow_id: "child-1",
          workflow_type: %WorkflowType{name: "option-child"},
          task_queue: %TaskQueue{name: "test"},
          input: encode(["arg"]),
          workflow_task_completed_event_id: 3
        },
        overrides
      )

    event(
      4,
      :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
      :start_child_workflow_execution_initiated_event_attributes,
      attrs
    )
  end

  defp nexus_event do
    event(
      4,
      :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      :nexus_operation_scheduled_event_attributes,
      %V1.NexusOperationScheduledEventAttributes{
        endpoint: "endpoint",
        service: "service",
        operation: "operation",
        input: encode_one("input"),
        endpoint_id: "server-assigned",
        workflow_task_completed_event_id: 3
      }
    )
  end

  defp cancel_event do
    event(
      4,
      :EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      :request_cancel_external_workflow_execution_initiated_event_attributes,
      %V1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes{
        namespace: @namespace,
        workflow_execution: %WorkflowExecution{workflow_id: "target-workflow"},
        control: "external-cancel-1",
        workflow_task_completed_event_id: 3
      }
    )
  end

  defp timer_event(event_id \\ 4) do
    event(
      event_id,
      :EVENT_TYPE_TIMER_STARTED,
      :timer_started_event_attributes,
      %V1.TimerStartedEventAttributes{
        timer_id: "timer-1",
        start_to_fire_timeout: Duration.to_proto({1, :second})
      }
    )
  end

  defp replay_task(started_event_id) do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "option-workflow"},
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
          workflow_type: %WorkflowType{name: "option-workflow"},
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
  defp encode_one(value), do: DataConverter.encode_one!(DataConverter.ErlangTerm, value)
end
