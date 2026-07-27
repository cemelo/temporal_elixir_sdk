defmodule Temporal.Client.WorkflowUpdateHandleResultTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Update.V1.Outcome
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowUpdateHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input})
      responder.(input)
    end
  end

  test "returns a cached outcome without polling" do
    handle =
      handle(fn _input -> raise "cached outcomes must not poll" end,
        outcome: success_outcome(["cached"])
      )

    assert {:ok, "cached"} = WorkflowUpdateHandle.result(handle, timeout: 0)
    refute_received {:rpc, _input}
  end

  test "decodes cached failed and unknown outcomes without polling" do
    failure =
      Temporal.Common.FailureConverter.to_failure(%Temporal.Failure.ApplicationError{
        message: "update failed",
        type: "UpdateFailure"
      })

    assert {:error,
            %Temporal.Failure.WorkflowUpdateFailedError{
              update_id: "update-id",
              cause: %Temporal.Failure.ApplicationError{
                message: "update failed",
                type: "UpdateFailure"
              }
            }} =
             handle(fn _ -> raise "must not poll" end,
               outcome: %Outcome{value: {:failure, failure}}
             )
             |> WorkflowUpdateHandle.result()

    unknown = %Outcome{}

    assert {:error, {:unknown_update_outcome, ^unknown}} =
             handle(fn _ -> raise "must not poll" end, outcome: unknown)
             |> WorkflowUpdateHandle.result()
  end

  test "accepts duration tuples for the overall result deadline" do
    responder = fn _input ->
      {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome(["done"])}}
    end

    assert {:ok, "done"} =
             responder
             |> handle(long_poll_timeout: 17)
             |> WorkflowUpdateHandle.result(timeout: {1, :second})
  end

  test "returns an outcome from the first long poll" do
    responder = fn _input ->
      {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome(["done"])}}
    end

    handle = handle(responder, long_poll_timeout: 17)

    assert {:ok, "done"} = WorkflowUpdateHandle.result(handle, timeout: 1_000)
    assert_received {:rpc, input}
    assert_poll(input, 17)
    refute_received {:rpc, _input}
  end

  test "continues polling empty responses without changing update identifiers" do
    responder =
      sequence([
        {:ok, %WS.PollWorkflowExecutionUpdateResponse{}},
        {:ok, %WS.PollWorkflowExecutionUpdateResponse{}},
        {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome(["complete"])}}
      ])

    handle = handle(responder, long_poll_timeout: 19)

    assert {:ok, "complete"} = WorkflowUpdateHandle.result(handle, timeout: 1_000)

    for _call <- 1..3 do
      assert_receive {:rpc, input}
      assert_poll(input, 19)
    end

    refute_received {:rpc, _input}
  end

  test "retries deadline exceeded, internal, and unavailable before completion" do
    responder =
      sequence([
        {:error, %GRPC.RPCError{status: 4}},
        {:error, %GRPC.RPCError{status: 13}},
        {:error, %GRPC.RPCError{status: 14}},
        {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome([42])}}
      ])

    handle = handle(responder, long_poll_timeout: 23)

    assert {:ok, 42} = WorkflowUpdateHandle.result(handle, timeout: 1_000)

    for _call <- 1..4 do
      assert_receive {:rpc, input}
      assert_poll(input, 23)
    end

    refute_received {:rpc, _input}
  end

  test "returns a non-retryable error immediately" do
    invalid_argument = %GRPC.RPCError{status: 3}

    responder =
      sequence([
        {:error, invalid_argument},
        {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome(["unexpected"])}}
      ])

    handle = handle(responder, long_poll_timeout: 5_000)

    assert {:error, %Temporal.Client.Error.ServiceError{status: 3, cause: ^invalid_argument}} =
             WorkflowUpdateHandle.result(handle, timeout: 1_000)

    assert_receive {:rpc, input}
    assert_poll(input, 1..1_000)
    refute_received {:rpc, _input}
  end

  test "bounds empty-response retries by the overall deadline" do
    responder = fn _input -> {:ok, %WS.PollWorkflowExecutionUpdateResponse{}} end
    handle = handle(responder, long_poll_timeout: 5_000)

    assert {:error, %GRPC.RPCError{status: 4}} =
             WorkflowUpdateHandle.result(handle, timeout: 25)

    assert received_rpc_count() in 1..3
  end

  test "bounds retryable errors and returns deadline exceeded when time expires" do
    responder = fn _input -> {:error, %GRPC.RPCError{status: 14}} end
    handle = handle(responder, long_poll_timeout: 5_000)

    assert {:error, %GRPC.RPCError{status: 4}} =
             WorkflowUpdateHandle.result(handle, timeout: 25)

    assert received_rpc_count() in 1..3
  end

  test "preserves a list-valued update result" do
    result = ["first", %{second: 2}]

    responder = fn _input ->
      {:ok, %WS.PollWorkflowExecutionUpdateResponse{outcome: success_outcome([result])}}
    end

    assert {:ok, ^result} = responder |> handle() |> WorkflowUpdateHandle.result(timeout: 1_000)
  end

  defp handle(responder, options \\ []) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "test-namespace",
      identity: "test-client",
      data_converter: Temporal.Common.DataConverter.Default,
      long_poll_timeout: Keyword.get(options, :long_poll_timeout, 70_000),
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }

    WorkflowUpdateHandle.new(connection,
      workflow_id: "workflow-id",
      run_id: "run-id",
      update_id: "update-id",
      outcome: Keyword.get(options, :outcome)
    )
  end

  defp sequence(responses) do
    agent = start_supervised!({Agent, fn -> responses end})

    fn _input ->
      case Agent.get_and_update(agent, fn
             [response | rest] -> {response, rest}
             [] -> {:missing_response, []}
           end) do
        :missing_response -> raise "unexpected extra update result poll"
        response -> response
      end
    end
  end

  defp received_rpc_count(count \\ 0) do
    receive do
      {:rpc, _input} -> received_rpc_count(count + 1)
    after
      0 -> count
    end
  end

  defp assert_poll(input, expected_timeout) do
    assert input.service == :workflow
    assert input.rpc == :poll_workflow_execution_update
    assert input.request.namespace == "test-namespace"
    assert input.request.identity == "test-client"
    assert input.request.update_ref.workflow_execution.workflow_id == "workflow-id"
    assert input.request.update_ref.workflow_execution.run_id == "run-id"
    assert input.request.update_ref.update_id == "update-id"

    assert input.request.wait_policy.lifecycle_stage ==
             :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED

    timeout = Keyword.fetch!(input.options, :timeout)

    if is_integer(expected_timeout) do
      assert timeout == expected_timeout
    else
      assert timeout in expected_timeout
    end
  end

  defp success_outcome(values) do
    %Outcome{
      value:
        {:success,
         Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, values)}
    }
  end
end
