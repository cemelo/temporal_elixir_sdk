defmodule Temporal.Client.ActivityApiTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Activity.V1.{ActivityExecutionOutcome, ActivityOptions}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Activity, ActivityHandle, Connection}
  alias Temporal.Common.FailureConverter

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      responder.(input)
    end
  end

  defmodule TestActivity do
    def __temporal_activity_type__, do: "test-activity"
  end

  defmodule ActivityDispatcher do
    @behaviour Temporal.Client.EagerDispatch

    @impl true
    def reserve(_namespace, _task_queue), do: :error

    @impl true
    def reserve_activity(namespace, task_queue) do
      send(self(), {:eager_activity_reserved, namespace, task_queue})
      {:ok, :activity_reservation}
    end

    @impl true
    def dispatch(reservation, task) do
      send(self(), {:eager_dispatched, reservation, task})
      :ok
    end

    @impl true
    def release(reservation) do
      send(self(), {:eager_released, reservation})
      :ok
    end
  end

  defmodule WorkflowOnlyDispatcher do
    @behaviour Temporal.Client.EagerDispatch

    @impl true
    def reserve(_namespace, _task_queue), do: {:ok, :workflow_reservation}
    @impl true
    def dispatch(_reservation, _task), do: :ok
    @impl true
    def release(_reservation), do: :ok
  end

  describe "eager standalone Activity start" do
    test "requests eager execution and dispatches the task the server returns" do
      task = %WS.PollActivityTaskQueueResponse{task_token: "token", activity_id: "activity-id"}

      {connection, _calls} =
        connection(fn %{rpc: :start_activity_execution} ->
          {:ok, %WS.StartActivityExecutionResponse{run_id: "run-id", eager_activity_task: task}}
        end)

      assert {:ok, %ActivityHandle{run_id: "run-id"}} =
               Activity.start(Activity.new(connection), TestActivity, [],
                 id: "activity-id",
                 task_queue: "queue",
                 request_eager_execution: true,
                 eager_dispatcher: ActivityDispatcher
               )

      assert_receive {:rpc, :start_activity_execution, request, _options}
      assert request.request_eager_execution
      assert_received {:eager_activity_reserved, "default", "queue"}
      assert_received {:eager_dispatched, :activity_reservation, ^task}
    end

    test "releases the slot when the server returns no task or the start fails" do
      {connection, _calls} =
        connection(fn %{rpc: :start_activity_execution} ->
          {:ok, %WS.StartActivityExecutionResponse{run_id: "run-id"}}
        end)

      options = [
        id: "activity-id",
        task_queue: "queue",
        request_eager_execution: true,
        eager_dispatcher: ActivityDispatcher
      ]

      assert {:ok, _handle} = Activity.start(Activity.new(connection), TestActivity, [], options)
      assert_received {:eager_released, :activity_reservation}

      {failing, _calls} = connection(fn _input -> {:error, :unavailable} end)
      assert {:error, _} = Activity.start(Activity.new(failing), TestActivity, [], options)
      assert_received {:eager_released, :activity_reservation}
    end

    test "drops the flag when no local Worker can serve an eager Activity" do
      {connection, _calls} =
        connection(fn %{rpc: :start_activity_execution} ->
          {:ok, %WS.StartActivityExecutionResponse{run_id: "run-id"}}
        end)

      assert {:ok, _handle} =
               Activity.start(Activity.new(connection), TestActivity, [],
                 id: "activity-id",
                 task_queue: "queue",
                 request_eager_execution: true,
                 eager_dispatcher: WorkflowOnlyDispatcher
               )

      assert_receive {:rpc, :start_activity_execution, request, _options}
      refute request.request_eager_execution
    end
  end

  test "starts standalone Activities with typed options and returns a durable handle" do
    {connection, _calls} =
      connection(fn %{rpc: :start_activity_execution} ->
        {:ok, %WS.StartActivityExecutionResponse{run_id: "run-id"}}
      end)

    client = Activity.new(connection)

    assert {:ok, %ActivityHandle{activity_id: "activity-id", run_id: "run-id"}} =
             Activity.start(client, TestActivity, [42],
               id: "activity-id",
               task_queue: "queue",
               request_id: "request-id",
               namespace: "namespace",
               headers: %{trace: "header"},
               start_to_close_timeout: {30, :second},
               heartbeat_timeout: {5, :second},
               retry_policy: [maximum_attempts: 3],
               start_delay: {1, :second}
             )

    assert_receive {:rpc, :start_activity_execution, request, _options}
    assert request.namespace == "namespace"
    assert request.identity == "client"
    assert request.request_id == "request-id"
    assert request.activity_id == "activity-id"
    assert request.activity_type.name == "test-activity"
    assert request.task_queue.name == "queue"
    assert Connection.decode(connection, request.input) == [42]
    assert Connection.decode_one(connection, request.header.fields["trace"]) == "header"
    assert request.start_to_close_timeout.seconds == 30
    assert request.heartbeat_timeout.seconds == 5
    assert request.retry_policy.maximum_attempts == 3
    assert request.start_delay.seconds == 1
  end

  test "lists, counts, and constructs handles for standalone Activities" do
    {connection, _calls} = connection(fn input -> {:ok, %{operation: input.rpc}} end)
    client = Activity.new(connection)

    assert {:ok, %{executions: [], raw: %{operation: :list_activity_executions}}} =
             Activity.list(client, "ActivityType = 'test'",
               page_size: 7,
               next_page_token: "next"
             )

    assert_receive {:rpc, :list_activity_executions, list, _options}
    assert list.query == "ActivityType = 'test'"
    assert list.page_size == 7
    assert list.next_page_token == "next"

    assert {:ok, %{count: 0, raw: %{operation: :count_activity_executions}}} =
             Activity.count(client, "ExecutionStatus = 'Running'")

    assert_receive {:rpc, :count_activity_executions, count, _options}
    assert count.query == "ExecutionStatus = 'Running'"

    assert %ActivityHandle{activity_id: "activity", run_id: "run"} =
             Activity.get_handle(client, "activity", "run")
  end

  test "routes every standalone Activity lifecycle operation" do
    {connection, _calls} = connection(fn input -> {:ok, %{operation: input.rpc}} end)
    handle = ActivityHandle.new(connection, "activity-id", "run-id")

    assert {:ok, _} = ActivityHandle.describe(handle, include_input: false)
    assert_receive {:rpc, :describe_activity_execution, describe, _}
    refute describe.include_input
    assert describe.include_outcome

    assert {:ok, _} = ActivityHandle.cancel(handle, "cancel", request_id: "cancel-id")
    assert_receive {:rpc, :request_cancel_activity_execution, cancel, _}
    assert cancel.reason == "cancel"
    assert cancel.request_id == "cancel-id"

    assert {:ok, _} = ActivityHandle.terminate(handle, "terminate", request_id: "terminate-id")
    assert_receive {:rpc, :terminate_activity_execution, terminate, _}
    assert terminate.reason == "terminate"

    assert {:ok, _} = ActivityHandle.pause(handle, "pause", request_id: "pause-id")
    assert_receive {:rpc, :pause_activity_execution, pause, _}
    assert pause.reason == "pause"

    assert {:ok, _} =
             ActivityHandle.unpause(handle, reason: "resume", request_id: "unpause-id")

    assert_receive {:rpc, :unpause_activity_execution, unpause, _}
    assert unpause.reason == "resume"
    assert unpause.request_id == "unpause-id"
    refute Map.has_key?(unpause, :reset_attempts)
    refute Map.has_key?(unpause, :reset_heartbeat)

    assert {:ok, _} =
             ActivityHandle.reset(handle,
               keep_paused: true,
               restore_original_options: true,
               reset_heartbeat: true,
               request_id: "reset-id"
             )

    assert_receive {:rpc, :reset_activity_execution, reset, _}
    assert reset.keep_paused
    assert reset.restore_original_options
    assert reset.reset_heartbeat
    assert reset.request_id == "reset-id"

    activity_options = %ActivityOptions{}
    update_mask = %Google.Protobuf.FieldMask{paths: ["start_to_close_timeout"]}

    assert {:ok, _} =
             ActivityHandle.update_options(handle, activity_options, update_mask,
               restore_original: true
             )

    assert_receive {:rpc, :update_activity_execution_options, update, _}
    assert update.activity_options == activity_options
    assert update.update_mask == update_mask
    assert update.restore_original

    assert {:ok, _} = ActivityHandle.delete(handle)
    assert_receive {:rpc, :delete_activity_execution, delete, _}
    assert delete.activity_id == "activity-id"
    assert delete.run_id == "run-id"
  end

  test "decodes successful and failed standalone Activity outcomes" do
    outcomes =
      start_supervised!(
        {Agent,
         fn ->
           [
             %ActivityExecutionOutcome{
               value: {:result, Connection.encode(connection_value(), [42])}
             },
             %ActivityExecutionOutcome{
               value:
                 {:failure,
                  FailureConverter.to_failure(
                    %Temporal.Failure.ApplicationError{message: "activity failed"},
                    [],
                    connection_value()
                  )}
             }
           ]
         end}
      )

    responder = fn %{rpc: :poll_activity_execution} ->
      outcome = Agent.get_and_update(outcomes, fn [next | rest] -> {next, rest} end)
      {:ok, %WS.PollActivityExecutionResponse{outcome: outcome}}
    end

    {connection, _calls} = connection(responder)
    handle = ActivityHandle.new(connection, "activity-id", "run-id")

    assert {:ok, 42} = ActivityHandle.result(handle)

    assert {:error, %Temporal.Failure.ApplicationError{message: "activity failed"}} =
             ActivityHandle.result(handle)

    for _ <- 1..2 do
      assert_receive {:rpc, :poll_activity_execution, _request, options}
      assert options[:timeout] == connection.long_poll_timeout
    end
  end

  describe "ActivityHandle.result/2 long polling" do
    test "keeps polling past an expired poll rather than reporting an empty outcome" do
      polls = start_supervised!({Agent, fn -> 0 end})

      responder = fn %{rpc: :poll_activity_execution} ->
        case Agent.get_and_update(polls, &{&1 + 1, &1 + 1}) do
          1 -> {:ok, %WS.PollActivityExecutionResponse{}}
          2 -> {:ok, %WS.PollActivityExecutionResponse{outcome: %ActivityExecutionOutcome{}}}
          _ -> {:ok, %WS.PollActivityExecutionResponse{outcome: result_outcome(:done)}}
        end
      end

      {connection, _calls} = connection(responder)

      assert {:ok, :done} = ActivityHandle.result(ActivityHandle.new(connection, "activity-id"))
      assert Agent.get(polls, & &1) == 3
    end

    test "keeps polling past a DEADLINE_EXCEEDED poll" do
      polls = start_supervised!({Agent, fn -> 0 end})

      responder = fn %{rpc: :poll_activity_execution} ->
        case Agent.get_and_update(polls, &{&1 + 1, &1 + 1}) do
          1 -> {:error, %GRPC.RPCError{status: 4, message: "deadline exceeded"}}
          _ -> {:ok, %WS.PollActivityExecutionResponse{outcome: result_outcome(:done)}}
        end
      end

      {connection, _calls} = connection(responder)

      assert {:ok, :done} = ActivityHandle.result(ActivityHandle.new(connection, "activity-id"))
      assert Agent.get(polls, & &1) == 2
    end

    test "a non-retryable failure still ends the wait" do
      responder = fn %{rpc: :poll_activity_execution} ->
        {:error, %GRPC.RPCError{status: 5, message: "not found"}}
      end

      {connection, _calls} = connection(responder)

      assert {:error, %Temporal.Client.Error.ActivityNotFoundError{}} =
               ActivityHandle.result(ActivityHandle.new(connection, "activity-id"))
    end

    test ":deadline bounds the polling so a stuck Activity cannot pin the caller" do
      responder = fn %{rpc: :poll_activity_execution} ->
        {:ok, %WS.PollActivityExecutionResponse{}}
      end

      {connection, _calls} = connection(responder)

      assert {:error, :timeout} =
               ActivityHandle.result(ActivityHandle.new(connection, "activity-id"), deadline: 20)
    end

    defp result_outcome(value) do
      %ActivityExecutionOutcome{
        value: {:result, Connection.encode(connection_value(), [value])}
      }
    end
  end

  defp connection(responder) do
    calls = self()
    connection = connection_value([{RpcInterceptor, {calls, responder}}])
    {connection, calls}
  end

  defp connection_value(interceptors \\ []) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: interceptors,
      long_poll_timeout: 123
    }
  end
end
