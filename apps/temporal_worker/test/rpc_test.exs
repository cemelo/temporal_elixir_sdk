defmodule Temporal.Worker.RPCTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Worker.RPC

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responses}) do
      send(owner, {:rpc_attempt, input.rpc, input.request, input.options})
      Agent.get_and_update(responses, fn [response | rest] -> {response, rest} end)
    end
  end

  test "retries transient task responses with the same request and stripped retry options" do
    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             {:error, %GRPC.RPCError{status: 4}},
             {:error, %GRPC.RPCError{status: 13}},
             {:error, %GRPC.RPCError{status: 14}},
             {:ok, :delivered}
           ]
         end}
      )

    connection = connection(responses)
    request = %{task_token: "token"}

    assert {:ok, :delivered} =
             RPC.respond(connection, :respond_workflow_task_completed, request,
               namespace: "default",
               task_response_retry: [
                 max_attempts: 4,
                 initial_backoff_ms: 1,
                 max_backoff_ms: 2
               ]
             )

    for _ <- 1..4 do
      assert_receive {:rpc_attempt, :respond_workflow_task_completed, ^request, options}
      assert options[:namespace] == "default"
      refute Keyword.has_key?(options, :task_response_retry)
    end
  end

  test "returns a nonretryable NotFound error immediately" do
    not_found = %GRPC.RPCError{status: 5, message: "task not found"}
    responses = start_supervised!({Agent, fn -> [{:error, not_found}] end})

    assert {:error, ^not_found} =
             RPC.respond(connection(responses), :respond_activity_task_failed, %{},
               task_response_retry: [max_attempts: 5, initial_backoff_ms: 1, max_backoff_ms: 1]
             )

    assert_receive {:rpc_attempt, :respond_activity_task_failed, %{}, _}
    refute_receive {:rpc_attempt, :respond_activity_task_failed, %{}, _}
  end

  test "returns the final transient error after exhausting the configured attempts" do
    first = %GRPC.RPCError{status: 14, message: "first failure"}
    final = %GRPC.RPCError{status: 14, message: "final failure"}
    responses = start_supervised!({Agent, fn -> [{:error, first}, {:error, final}] end})

    assert {:error, ^final} =
             RPC.respond(connection(responses), :respond_nexus_task_failed, %{},
               task_response_retry: [max_attempts: 2, initial_backoff_ms: 1, max_backoff_ms: 1]
             )

    assert_receive {:rpc_attempt, :respond_nexus_task_failed, %{}, _}
    assert_receive {:rpc_attempt, :respond_nexus_task_failed, %{}, _}
    refute_receive {:rpc_attempt, :respond_nexus_task_failed, %{}, _}
  end

  test "classifies retryable statuses and validates retry configuration" do
    for status <- [4, 13, 14], do: assert(RPC.retryable?(%GRPC.RPCError{status: status}))
    refute RPC.retryable?(%GRPC.RPCError{status: 3})
    refute RPC.retryable?(:unavailable)

    responses = start_supervised!({Agent, fn -> [{:ok, :unused}] end})
    connection = connection(responses)

    for config <- [
          [max_attempts: 0],
          [initial_backoff_ms: -1],
          [max_backoff_ms: :infinity]
        ] do
      assert_raise ArgumentError, ~r/must be a positive integer/, fn ->
        RPC.respond(connection, :respond_workflow_task_failed, %{}, task_response_retry: config)
      end
    end

    assert_raise ArgumentError, ~r/must be greater than or equal to/, fn ->
      RPC.respond(connection, :respond_workflow_task_failed, %{},
        task_response_retry: [initial_backoff_ms: 2, max_backoff_ms: 1]
      )
    end

    assert_raise ArgumentError, ~r/must be a keyword list/, fn ->
      RPC.respond(connection, :respond_workflow_task_failed, %{}, task_response_retry: %{})
    end

    assert_raise ArgumentError, ~r/unknown options.*:jitter/, fn ->
      RPC.respond(connection, :respond_workflow_task_failed, %{},
        task_response_retry: [jitter: true]
      )
    end

    refute_received {:rpc_attempt, _, _, _}
  end

  defp connection(responses) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{RpcInterceptor, {self(), responses}}]
    }
  end
end
