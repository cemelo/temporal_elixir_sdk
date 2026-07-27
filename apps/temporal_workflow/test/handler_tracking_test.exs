defmodule Temporal.Workflow.HandlerTrackingTest do
  use ExUnit.Case, async: false

  alias Temporal.Workflow.{Context, Runtime}

  defp put_state do
    Process.put(
      {Runtime, :state},
      %Runtime.State{
        context: %Context{
          namespace: "ns",
          task_queue: "tq",
          workflow_id: "wf-1",
          run_id: "run-1",
          workflow_type: "W",
          replaying?: false
        }
      }
    )
  end

  setup do
    put_state()
    on_exit(fn -> Process.delete({Runtime, :state}) end)
    :ok
  end

  test "nothing in flight means all handlers finished" do
    assert Runtime.all_handlers_finished?()
    assert Runtime.unfinished_handlers() == []
  end

  test "a started handler is reported unfinished" do
    Runtime.handler_started("approve")

    refute Runtime.all_handlers_finished?()
    assert Runtime.unfinished_handlers() == ["approve"]
  end

  test "finishing clears it" do
    Runtime.handler_started("approve")
    Runtime.handler_finished("approve")

    assert Runtime.all_handlers_finished?()
  end

  test "concurrent invocations of one handler are counted, not just flagged" do
    Runtime.handler_started("approve")
    Runtime.handler_started("approve")
    Runtime.handler_finished("approve")

    refute Runtime.all_handlers_finished?(),
           "one of two in-flight invocations finishing must not mark the handler done"

    Runtime.handler_finished("approve")
    assert Runtime.all_handlers_finished?()
  end

  test "finishing more than started never goes negative" do
    Runtime.handler_finished("approve")
    Runtime.handler_finished("approve")

    assert Runtime.all_handlers_finished?()
  end

  test "unfinished handlers are reported sorted, for stable output" do
    Runtime.handler_started("zeta")
    Runtime.handler_started("alpha")

    assert Runtime.unfinished_handlers() == ["alpha", "zeta"]
  end

  describe "warning" do
    import ExUnit.CaptureLog

    test "names the unfinished handlers" do
      Runtime.handler_started("approve")

      log = capture_log(fn -> Runtime.warn_unfinished_handlers("completed") end)

      assert log =~ "unfinished handlers: approve"
      assert log =~ "all_handlers_finished?"
    end

    test "is silent when nothing is in flight" do
      assert capture_log(fn -> Runtime.warn_unfinished_handlers("completed") end) == ""
    end

    test ":abandon suppresses the warning for that handler" do
      Runtime.handler_started("fire_and_forget")

      Process.put(
        {Runtime, :state},
        %{
          Process.get({Runtime, :state})
          | handler_policies: %{"fire_and_forget" => :abandon}
        }
      )

      assert capture_log(fn -> Runtime.warn_unfinished_handlers("completed") end) == ""
    end
  end

  describe "every terminal exit warns" do
    import ExUnit.CaptureLog

    alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
    alias Temporal.Api.History.V1
    alias Temporal.Api.Taskqueue.V1.TaskQueue
    alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
    alias Temporal.Common.DataConverter

    defmodule TerminalWorkflow do
      use Temporal.Workflow, name: "terminal-workflow"

      def execute([mode]) do
        Temporal.Workflow.set_update_handler("approve", fn _ ->
          Temporal.Workflow.condition(fn -> false end)
          :ok
        end)

        case mode do
          :complete ->
            :done

          :continue ->
            Temporal.Workflow.continue_as_new([:complete])

          :fail ->
            Temporal.Workflow.fail_workflow(%Temporal.Failure.ApplicationError{message: "boom"})

          :cancel ->
            Temporal.Workflow.cancel_workflow([])
        end
      end
    end

    for {mode, reason} <- [
          complete: "completed",
          continue: "continued as new",
          fail: "failed",
          cancel: "cancelled"
        ] do
      test "a Workflow that #{reason} names its unfinished handlers" do
        log = capture_log(fn -> assert {:ok, _} = run_terminal(unquote(mode)) end)

        assert log =~ "Workflow #{unquote(reason)} with unfinished handlers: approve"
      end
    end

    defp run_terminal(mode) do
      Runtime.run(
        TerminalWorkflow,
        %{terminal_task() | messages: [approve_message()]},
        terminal_events([mode]),
        namespace: "default",
        task_queue: "test"
      )
    end

    defp terminal_task do
      %PollWorkflowTaskQueueResponse{
        task_token: "task-token",
        workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
        workflow_type: %WorkflowType{name: "terminal-workflow"},
        workflow_execution_task_queue: %TaskQueue{name: "test"},
        previous_started_event_id: 0,
        started_event_id: 3,
        attempt: 1,
        queries: %{}
      }
    end

    defp terminal_events(args) do
      [
        terminal_event(
          1,
          :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
          :workflow_execution_started_event_attributes,
          %V1.WorkflowExecutionStartedEventAttributes{
            workflow_type: %WorkflowType{name: "terminal-workflow"},
            task_queue: %TaskQueue{name: "test"},
            input: DataConverter.encode(DataConverter.ErlangTerm, args),
            attempt: 1,
            first_execution_run_id: "run-id",
            original_execution_run_id: "run-id"
          }
        ),
        terminal_event(
          2,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{}
        ),
        terminal_event(
          3,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        )
      ]
    end

    defp terminal_event(id, type, field, attrs) do
      %V1.HistoryEvent{
        event_id: id,
        event_type: type,
        event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
        attributes: {field, attrs}
      }
    end

    defp approve_message do
      request = %Temporal.Api.Update.V1.Request{
        meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
        input: %Temporal.Api.Update.V1.Input{
          name: "approve",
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
  end
end
