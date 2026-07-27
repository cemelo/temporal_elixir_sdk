defmodule Temporal.Client.WorkflowHandleResultTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.History.V1
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      responder.(input)
    end
  end

  test "follows a completed cron run to its new execution" do
    responder = fn %{request: request} ->
      case request.execution.run_id do
        "run-id" -> completed("current result", "cron-run-id")
        "cron-run-id" -> completed("final result")
        run_id -> raise "unexpected result poll for #{inspect(run_id)}"
      end
    end

    handle = handle(responder)

    assert {:ok, "final result"} = WorkflowHandle.result(handle, timeout: 1_000)
    assert_history_call("run-id")
    assert_history_call("cron-run-id")
  end

  test "follows a failed retry run and retries a transient long-poll failure" do
    call = start_supervised!({Agent, fn -> 0 end})

    responder = fn _input ->
      case Agent.get_and_update(call, fn current -> {current, current + 1} end) do
        0 -> failed("retry-run-id")
        1 -> {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}
        2 -> completed("retried result")
        current -> raise "unexpected result poll #{current}"
      end
    end

    handle = handle(responder)

    assert {:ok, "retried result"} = WorkflowHandle.result(handle, timeout: 1_000)
    assert_history_call("run-id")
    assert_history_call("retry-run-id")
    assert_history_call("retry-run-id")
  end

  test "keeps following continue-as-new and timeout transitions" do
    responder = fn %{request: request} ->
      case request.execution.run_id do
        "run-id" -> continued_as_new("continued-run-id")
        "continued-run-id" -> timed_out("timeout-run-id")
        "timeout-run-id" -> completed("final result")
        run_id -> raise "unexpected result poll for #{inspect(run_id)}"
      end
    end

    handle = handle(responder)

    assert {:ok, "final result"} = WorkflowHandle.result(handle, timeout: 1_000)
    assert_history_call("run-id")
    assert_history_call("continued-run-id")
    assert_history_call("timeout-run-id")
  end

  test "returns the completed current run when follow_runs is false" do
    responder = fn %{request: request} ->
      case request.execution.run_id do
        "run-id" -> completed("current result", "cron-run-id")
        run_id -> raise "unexpected result poll for #{inspect(run_id)}"
      end
    end

    handle = handle(responder)

    assert {:ok, "current result"} =
             WorkflowHandle.result(handle, timeout: 1_000, follow_runs: false)

    assert_history_call("run-id")
    refute_receive {:rpc, :get_workflow_execution_history, _, _}
  end

  test "decodes failed, cancelled, terminated, and timed-out close events" do
    failure =
      Temporal.Common.FailureConverter.to_failure(%Temporal.Failure.ApplicationError{
        message: "workflow failed",
        type: "Failure"
      })

    cases = [
      {close_response(
         :workflow_execution_failed_event_attributes,
         %V1.WorkflowExecutionFailedEventAttributes{failure: failure}
       ), {:failed, Temporal.Failure.ApplicationError}},
      {close_response(
         :workflow_execution_canceled_event_attributes,
         %V1.WorkflowExecutionCanceledEventAttributes{details: encode(["cancel details"])}
       ), {:cancelled, Temporal.Failure.CancelledError}},
      {close_response(
         :workflow_execution_terminated_event_attributes,
         %V1.WorkflowExecutionTerminatedEventAttributes{reason: "terminated", identity: "admin"}
       ), {:terminated, Temporal.Failure.TerminatedError}},
      {close_response(
         :workflow_execution_timed_out_event_attributes,
         %V1.WorkflowExecutionTimedOutEventAttributes{}
       ), {:timed_out, nil}}
    ]

    for {response, {status, cause_module}} <- cases do
      result = handle(fn _ -> response end) |> WorkflowHandle.result(timeout: 1_000)

      assert {:error, %Temporal.Failure.WorkflowFailedError{status: ^status} = error} = result

      if cause_module do
        assert error.cause.__struct__ == cause_module
      else
        assert error.cause == nil
      end
    end
  end

  test "returns unknown close events instead of polling forever" do
    event = %V1.HistoryEvent{
      event_id: 5,
      attributes:
        {:timer_fired_event_attributes,
         %V1.TimerFiredEventAttributes{timer_id: "unexpected", started_event_id: 4}}
    }

    responder = fn _ ->
      {:ok, %WS.GetWorkflowExecutionHistoryResponse{history: %History{events: [event]}}}
    end

    assert {:error, {:unknown_close_event, ^event}} =
             responder |> handle() |> WorkflowHandle.result(timeout: 1_000)
  end

  test "uses one monotonic deadline after a run transition" do
    call = start_supervised!({Agent, fn -> 0 end})

    responder = fn input ->
      case Agent.get_and_update(call, fn current -> {current, current + 1} end) do
        0 ->
          Process.sleep(30)
          completed("current result", "later-run-id")

        1 ->
          Process.sleep(Keyword.fetch!(input.options, :timeout) + 10)
          {:error, %GRPC.RPCError{status: 4, message: "deadline exceeded"}}

        current ->
          raise "unexpected result poll #{current}"
      end
    end

    handle = handle(responder, long_poll_timeout: 1_000)

    assert {:error,
            %Temporal.Client.Error.ServiceError{
              status: 4,
              cause: %GRPC.RPCError{status: 4, message: "deadline exceeded"}
            }} = WorkflowHandle.result(handle, timeout: 500)

    first_options = assert_history_call("run-id")
    second_options = assert_history_call("later-run-id")
    first_timeout = Keyword.fetch!(first_options, :timeout)
    second_timeout = Keyword.fetch!(second_options, :timeout)

    assert second_timeout < first_timeout
    assert Agent.get(call, & &1) == 2
  end

  test "stops polling empty responses when the overall deadline expires" do
    responder = fn _input ->
      {:ok, %WS.GetWorkflowExecutionHistoryResponse{}}
    end

    handle = handle(responder, long_poll_timeout: 5_000)
    task = Task.async(fn -> WorkflowHandle.result(handle, timeout: 2) end)
    result = Task.yield(task, 1_000) || Task.shutdown(task, :brutal_kill)

    assert {:ok, {:error, %GRPC.RPCError{status: 4}}} = result
  end

  defp handle(responder, options \\ []) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), responder}}],
      long_poll_timeout: Keyword.get(options, :long_poll_timeout, 70_000)
    }

    WorkflowHandle.new(connection,
      workflow_id: "workflow-id",
      run_id: "run-id",
      first_execution_run_id: "first-run-id",
      result_run_id: "run-id"
    )
  end

  defp assert_history_call(expected_run_id) do
    assert_receive {:rpc, :get_workflow_execution_history, request, options}
    assert request.execution.run_id == expected_run_id
    options
  end

  defp completed(result, new_execution_run_id \\ "") do
    close_response(
      :workflow_execution_completed_event_attributes,
      %V1.WorkflowExecutionCompletedEventAttributes{
        result: encode([result]),
        new_execution_run_id: new_execution_run_id
      }
    )
  end

  defp failed(new_execution_run_id) do
    close_response(
      :workflow_execution_failed_event_attributes,
      %V1.WorkflowExecutionFailedEventAttributes{
        new_execution_run_id: new_execution_run_id
      }
    )
  end

  defp continued_as_new(new_execution_run_id) do
    close_response(
      :workflow_execution_continued_as_new_event_attributes,
      %V1.WorkflowExecutionContinuedAsNewEventAttributes{
        new_execution_run_id: new_execution_run_id
      }
    )
  end

  defp timed_out(new_execution_run_id) do
    close_response(
      :workflow_execution_timed_out_event_attributes,
      %V1.WorkflowExecutionTimedOutEventAttributes{
        new_execution_run_id: new_execution_run_id
      }
    )
  end

  defp close_response(attribute_name, attributes) do
    {:ok,
     %WS.GetWorkflowExecutionHistoryResponse{
       history: %History{
         events: [%V1.HistoryEvent{attributes: {attribute_name, attributes}}]
       }
     }}
  end

  defp encode(values) do
    Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, values)
  end
end
