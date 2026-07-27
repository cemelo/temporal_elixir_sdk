defmodule Temporal.Activity.HeartbeatTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Activity.{Context, Heartbeat}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.Duration

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:heartbeat_rpc, input.request})
      {:ok, %WS.RecordActivityTaskHeartbeatResponse{}}
    end
  end

  defmodule SequenceInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responses}) do
      send(owner, {:heartbeat_rpc, input.request})

      response =
        Agent.get_and_update(responses, fn
          [response | remaining] -> {response, remaining}
          [] -> {{:error, RuntimeError.exception("unexpected heartbeat RPC")}, []}
        end)

      if is_function(response, 0), do: response.(), else: response
    end
  end

  test "sends the first heartbeat immediately and coalesces later details" do
    context = context()
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 100)
    on_exit(fn -> Heartbeat.stop(manager) end)

    assert {:ok, %{cancellation_requested?: false, activity_paused?: false}} =
             Heartbeat.heartbeat(manager, [:first])

    assert_receive {:heartbeat_rpc, first}
    assert Connection.decode(context.connection, first.details) == [:first]

    assert :ok = Heartbeat.heartbeat(manager, [:discarded])
    assert :ok = Heartbeat.heartbeat(manager, [:latest])
    refute_receive {:heartbeat_rpc, _request}, 20

    assert_receive {:heartbeat_rpc, latest}, 500
    assert Connection.decode(context.connection, latest.details) == [:latest]
    refute_receive {:heartbeat_rpc, _request}, 10
  end

  test "flushes only the latest pending details and stops synchronously" do
    context = context()
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: {1, :minute})

    assert {:ok, _status} = Heartbeat.heartbeat(manager, [:first])
    assert_receive {:heartbeat_rpc, first}
    assert Connection.decode(context.connection, first.details) == [:first]

    assert :ok = Heartbeat.heartbeat(manager, [:discarded])
    assert :ok = Heartbeat.heartbeat(manager, [:final])
    assert :ok = Heartbeat.stop(manager)

    assert_receive {:heartbeat_rpc, final}
    assert Connection.decode(context.connection, final.details) == [:final]
    refute Process.alive?(manager)
    refute_receive {:heartbeat_rpc, _request}
  end

  describe "throttle interval" do
    test "is always derived from the Activity's own heartbeat timeout" do
      assert Heartbeat.throttle_interval(
               %{heartbeat_timeout: Duration.to_proto({10, :second})},
               []
             ) == 8_000
    end

    test "is capped by the ceiling, which is configurable" do
      task = %{heartbeat_timeout: Duration.to_proto({100, :second})}

      assert Heartbeat.throttle_interval(task, []) == 60_000

      assert Heartbeat.throttle_interval(task, max_heartbeat_throttle_interval: {10, :second}) ==
               10_000
    end

    test "falls back to the configured default only when there is no heartbeat timeout" do
      assert Heartbeat.throttle_interval(%{heartbeat_timeout: nil}, []) == 30_000

      assert Heartbeat.throttle_interval(%{heartbeat_timeout: nil},
               heartbeat_throttle_interval: 5
             ) == 5

      assert Heartbeat.throttle_interval(%{heartbeat_timeout: Duration.to_proto(0)},
               heartbeat_throttle_interval: 5
             ) == 5
    end

    test "a configured interval never replaces the derivation" do
      task = %{heartbeat_timeout: Duration.to_proto({10, :second})}

      assert Heartbeat.throttle_interval(task, heartbeat_throttle_interval: 30_000) == 8_000
      assert Heartbeat.throttle_interval(task, heartbeat_throttle_interval: 1) == 8_000
    end

    test "a configured value still cannot push the interval past the ceiling" do
      assert Heartbeat.throttle_interval(%{heartbeat_timeout: nil},
               heartbeat_throttle_interval: {5, :minute}
             ) == 60_000
    end
  end

  test "classifies retryable gRPC statuses" do
    assert Enum.all?([4, 13, 14], fn status ->
             Heartbeat.retryable?(%GRPC.RPCError{status: status})
           end)

    refute Heartbeat.retryable?(%GRPC.RPCError{status: 3})
  end

  describe "local timeout buffer" do
    test "defaults to the five seconds core uses to avoid racing the server" do
      assert Heartbeat.local_timeout_buffer([]) == 5_000
    end

    test "is configurable" do
      assert Heartbeat.local_timeout_buffer(local_timeout_buffer_for_activities: {2, :second}) ==
               2_000

      assert Heartbeat.local_timeout_buffer(local_timeout_buffer_for_activities: 0) == 0
    end

    test "delays the watchdog past the deadline rather than racing it" do
      context = %{context() | deadline: System.monotonic_time(:millisecond) + 20}

      {:ok, manager} =
        Heartbeat.start(self(), context,
          heartbeat_throttle_interval: 500,
          local_timeout_buffer_for_activities: 400
        )

      on_exit(fn -> Heartbeat.stop(manager) end)

      refute_receive {:temporal_activity_heartbeat_status, ^manager,
                      %{cancellation_reason: :timed_out}},
                     200

      assert_receive {:temporal_activity_heartbeat_status, ^manager,
                      %{cancellation_reason: :timed_out}},
                     2_000
    end
  end

  test "retries a transient failure without exposing it to the caller" do
    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             {:error, %GRPC.RPCError{status: 14, message: "unavailable"}},
             {:ok, %WS.RecordActivityTaskHeartbeatResponse{}}
           ]
         end}
      )

    context = context(SequenceInterceptor, {self(), responses})
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 20)
    on_exit(fn -> Heartbeat.stop(manager) end)

    assert :ok = Heartbeat.heartbeat(manager, [:checkpoint])
    assert_receive {:heartbeat_rpc, first}
    assert Connection.decode(context.connection, first.details) == [:checkpoint]

    assert_receive {:heartbeat_rpc, retry}, 300
    assert Connection.decode(context.connection, retry.details) == [:checkpoint]

    assert_receive {:temporal_activity_heartbeat_status, ^manager,
                    %{cancellation_requested?: false, activity_paused?: false}},
                   100
  end

  test "coalesces later details while a transient retry is pending" do
    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             {:error, %GRPC.RPCError{status: 13, message: "internal"}},
             {:ok, %WS.RecordActivityTaskHeartbeatResponse{}}
           ]
         end}
      )

    context = context(SequenceInterceptor, {self(), responses})
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 100)
    on_exit(fn -> Heartbeat.stop(manager) end)

    assert :ok = Heartbeat.heartbeat(manager, [:first])
    assert_receive {:heartbeat_rpc, first}
    assert Connection.decode(context.connection, first.details) == [:first]

    assert :ok = Heartbeat.heartbeat(manager, [:discarded])
    assert :ok = Heartbeat.heartbeat(manager, [:latest])

    assert_receive {:heartbeat_rpc, retry}, 300
    assert Connection.decode(context.connection, retry.details) == [:latest]
    refute_receive {:heartbeat_rpc, _request}, 20
  end

  test "logs an asynchronous nonretryable failure and forwards it to the owner" do
    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             {:ok, %WS.RecordActivityTaskHeartbeatResponse{}},
             {:error, %GRPC.RPCError{status: 3, message: "invalid argument"}}
           ]
         end}
      )

    context = context(SequenceInterceptor, {self(), responses})

    log =
      capture_log(fn ->
        {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 20)
        assert {:ok, _status} = Heartbeat.heartbeat(manager, [:first])
        assert_receive {:heartbeat_rpc, _first}
        assert :ok = Heartbeat.heartbeat(manager, [:invalid])
        assert_receive {:heartbeat_rpc, _invalid}, 300

        assert_receive {:temporal_activity_heartbeat_status, ^manager,
                        {:heartbeat_failure, _id, {:error, %GRPC.RPCError{status: 3}}}},
                       100

        assert :ok = Heartbeat.stop(manager)
      end)

    assert log =~ "heartbeat delivery failed with a non-retryable error"
  end

  test "stops retrying and skips final flush after the Activity deadline" do
    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             fn ->
               Process.sleep(30)
               {:error, %GRPC.RPCError{status: 4, message: "deadline exceeded"}}
             end,
             {:ok, %WS.RecordActivityTaskHeartbeatResponse{}}
           ]
         end}
      )

    deadline = System.monotonic_time(:millisecond) + 10
    context = context(SequenceInterceptor, {self(), responses}, deadline)
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 100)

    assert :ok = Heartbeat.heartbeat(manager, [:deadline])
    assert_receive {:heartbeat_rpc, only_attempt}
    assert Connection.decode(context.connection, only_attempt.details) == [:deadline]
    refute_receive {:heartbeat_rpc, _retry}, 50

    assert :ok = Heartbeat.stop(manager, context)
    refute Process.alive?(manager)
    assert Agent.get(responses, & &1) == [{:ok, %WS.RecordActivityTaskHeartbeatResponse{}}]
  end

  test "stops and drops pending delivery when its Activity owner dies" do
    owner = spawn(fn -> Process.sleep(:infinity) end)
    context = context()
    {:ok, manager} = Heartbeat.start(owner, context, heartbeat_throttle_interval: 100)
    monitor = Process.monitor(manager)

    assert {:ok, _status} = Heartbeat.heartbeat(manager, [:first])
    assert_receive {:heartbeat_rpc, first}
    assert Connection.decode(context.connection, first.details) == [:first]
    assert :ok = Heartbeat.heartbeat(manager, [:must_not_send])

    Process.exit(owner, :kill)

    assert_receive {:DOWN, ^monitor, :process, ^manager, :normal}, 500
    refute_receive {:heartbeat_rpc, _request}, 150
  end

  defp context, do: context(RpcInterceptor, self())

  defp context(interceptor, interceptor_state, deadline \\ nil) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{interceptor, interceptor_state}]
    }

    %Context{
      connection: connection,
      task: %{task_token: "task-token", heartbeat_timeout: nil},
      namespace: "default",
      task_queue: "queue",
      identity: "worker",
      deadline: deadline || System.monotonic_time(:millisecond) + 10_000
    }
  end
end
