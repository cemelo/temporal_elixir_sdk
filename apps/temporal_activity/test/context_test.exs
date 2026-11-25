defmodule Temporal.Activity.ContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.{Cancellation, CancellationDetails, Context, Heartbeat}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, response}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      if match?({:error, _}, response), do: response, else: {:ok, response}
    end
  end

  test "heartbeats details and updates server pause state" do
    response = %WS.RecordActivityTaskHeartbeatResponse{activity_paused: true}
    context = context(response)
    Context.attach(context)
    on_exit(&Context.detach/0)

    assert :ok = Context.heartbeat(progress: 5)
    assert Context.heartbeat_details() == [progress: 5]
    assert Context.activity_paused?()

    assert_receive {:rpc, :record_activity_task_heartbeat, request, options}
    assert request.task_token == "task-token"
    assert Connection.decode(context.connection, request.details) == [progress: 5]
    assert options[:timeout] <= context.connection.rpc_timeout
  end

  test "turns heartbeat cancellation into cooperative Activity cancellation" do
    response = %WS.RecordActivityTaskHeartbeatResponse{cancel_requested: true}
    Context.attach(context(response))
    on_exit(&Context.detach/0)

    assert :ok = Context.heartbeat(:progress)
    assert Context.cancellation_requested?()

    assert_raise Temporal.Failure.CancelledError, ~r/activity cancelled/, fn ->
      Context.sleep(1_000)
    end
  end

  test "exposes metadata, deadlines, async completion, and outside-execution errors" do
    Context.detach()
    assert_raise RuntimeError, ~r/outside an Activity execution/, &Context.current!/0

    Context.attach(%{
      context(%WS.RecordActivityTaskHeartbeatResponse{})
      | deadline: :infinity,
        attempt: 3
    })

    on_exit(&Context.detach/0)

    assert Context.attempt() == 3
    assert Context.remaining_time() == :infinity
    assert Context.heartbeat_details() == []

    assert catch_throw(Context.do_not_complete_on_return()) ==
             {:temporal_activity_async, "task-token"}

    Context.attach(%{Context.current!() | deadline: System.monotonic_time(:millisecond) - 1})
    assert Context.remaining_time() == 0
  end

  test "sleep observes cancellation messages that arrive while waiting" do
    Context.attach(context(%WS.RecordActivityTaskHeartbeatResponse{}))
    on_exit(&Context.detach/0)
    caller = self()

    spawn(fn ->
      Process.sleep(10)
      send(caller, {:temporal_activity_cancel, :during_sleep})
    end)

    assert_raise Temporal.Failure.CancelledError, ~r/during_sleep/, fn ->
      Context.sleep(1_000)
    end

    assert Context.cancellation_requested?()
  end

  test "status APIs refresh asynchronous heartbeat manager responses" do
    manager = spawn(fn -> Process.sleep(:infinity) end)

    Context.attach(%{
      context(%WS.RecordActivityTaskHeartbeatResponse{})
      | heartbeat_manager: manager
    })

    on_exit(fn ->
      Process.exit(manager, :kill)
      Context.detach()
    end)

    send(
      self(),
      {:temporal_activity_heartbeat_status, manager,
       %{cancellation_requested?: true, activity_paused?: false}}
    )

    assert Context.cancellation_requested?()

    send(
      self(),
      {:temporal_activity_heartbeat_status, manager,
       %{cancellation_requested?: false, activity_paused?: true}}
    )

    assert Context.activity_paused?()

    assert_raise Temporal.Failure.CancelledError, ~r/requested/, fn ->
      Context.sleep(1_000)
    end
  end

  test "the heartbeat manager carries the server's cancellation reason to the Activity" do
    cases = [
      {%WS.RecordActivityTaskHeartbeatResponse{cancel_requested: true}, :cancel_requested},
      {%WS.RecordActivityTaskHeartbeatResponse{activity_paused: true}, :paused},
      {%WS.RecordActivityTaskHeartbeatResponse{activity_reset: true}, :reset},
      {{:error, %GRPC.RPCError{status: 5, message: "not found"}}, :not_found}
    ]

    on_exit(&Context.detach/0)

    for {response, reason} <- cases do
      context = context(response)
      {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 500)
      Context.attach(%{context | heartbeat_manager: manager})

      assert :ok = Context.heartbeat(:checkpoint)
      assert Context.cancellation_requested?()
      assert Context.cancellation_details() == CancellationDetails.new!(reason)

      assert_raise Temporal.Failure.CancelledError, ~r/#{reason}/, fn -> Context.sleep(1_000) end

      Heartbeat.stop(manager)
    end
  end

  describe "timeouts the server never reports" do
    test "an expired start-to-close deadline cancels the Activity as :timed_out" do
      {:ok, broker} = Cancellation.start(owner: self())
      owner = self()
      Cancellation.on_cancel(broker, fn details -> send(owner, {:broker, details}) end)

      context = %{
        context(%WS.RecordActivityTaskHeartbeatResponse{})
        | cancellation: broker,
          deadline: System.monotonic_time(:millisecond) + 40
      }

      {:ok, manager} =
        Heartbeat.start(self(), context,
          heartbeat_throttle_interval: 500,
          local_timeout_buffer_for_activities: 20
        )

      Context.attach(%{context | heartbeat_manager: manager})

      on_exit(fn ->
        Heartbeat.stop(manager)
        Context.detach()
      end)

      assert_receive {:broker, %CancellationDetails{reason: :timed_out}}, 2_000

      assert_raise Temporal.Failure.CancelledError, ~r/timed_out/, fn -> Context.sleep(1_000) end
      details = Context.cancellation_details()
      assert details == CancellationDetails.new!(:timed_out)

      assert details.timed_out
      assert details.not_found
      assert CancellationDetails.flags(details) == [:timed_out, :not_found]
    end

    test "going quiet for longer than the heartbeat timeout counts as timed out" do
      {:ok, broker} = Cancellation.start(owner: self())
      owner = self()
      Cancellation.on_cancel(broker, fn details -> send(owner, {:broker, details}) end)

      context = %{
        context(%WS.RecordActivityTaskHeartbeatResponse{})
        | cancellation: broker,
          deadline: :infinity,
          heartbeat_timeout: 40
      }

      {:ok, manager} =
        Heartbeat.start(self(), context,
          heartbeat_throttle_interval: 500,
          local_timeout_buffer_for_activities: 20
        )

      Context.attach(%{context | heartbeat_manager: manager})

      on_exit(fn ->
        Heartbeat.stop(manager)
        Context.detach()
      end)

      assert_receive {:broker, %CancellationDetails{reason: :timed_out}}, 2_000
    end

    test "an Activity heartbeating at its own derived interval is never timed out for it" do
      base = context(%WS.RecordActivityTaskHeartbeatResponse{})

      context = %{
        base
        | task: Map.put(base.task, :heartbeat_timeout, 200),
          deadline: :infinity,
          heartbeat_timeout: 200
      }

      assert Heartbeat.throttle_interval(context.task, []) == 160

      {:ok, manager} =
        Heartbeat.start(self(), context, local_timeout_buffer_for_activities: 20)

      Context.attach(%{context | heartbeat_manager: manager})

      on_exit(fn ->
        Heartbeat.stop(manager)
        Context.detach()
      end)

      for _ <- 1..4 do
        Process.sleep(100)
        assert :ok = Context.heartbeat(:still_here)
      end

      refute Context.cancellation_requested?()
    end

    test "a long configured throttle interval cannot starve a short heartbeat timeout" do
      base = context(%WS.RecordActivityTaskHeartbeatResponse{})

      context = %{
        base
        | task: Map.put(base.task, :heartbeat_timeout, 2_000),
          deadline: :infinity,
          heartbeat_timeout: 2_000
      }

      {:ok, manager} =
        Heartbeat.start(self(), context,
          heartbeat_throttle_interval: 30_000,
          local_timeout_buffer_for_activities: 200
        )

      Context.attach(%{context | heartbeat_manager: manager})

      on_exit(fn ->
        Heartbeat.stop(manager)
        Context.detach()
      end)

      # Heartbeats at a quarter of the timeout, so a busy machine stretching a sleep does not
      # itself cause the timeout this test says must not happen.
      for _ <- 1..4 do
        Process.sleep(500)
        assert :ok = Context.heartbeat(:still_here)
      end

      refute Context.cancellation_requested?()
    end
  end

  test "server pause and reset are reported alongside the cancellation they imply" do
    context = context(%WS.RecordActivityTaskHeartbeatResponse{activity_reset: true})
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 500)
    Context.attach(%{context | heartbeat_manager: manager})

    on_exit(fn ->
      Heartbeat.stop(manager)
      Context.detach()
    end)

    assert :ok = Context.heartbeat(:checkpoint)
    assert Context.activity_reset?()
    refute Context.activity_paused?()
  end

  test "a NOT_FOUND heartbeat notifies the cancellation broker with its reason" do
    {:ok, broker} = Cancellation.start(owner: self())
    owner = self()
    Cancellation.on_cancel(broker, fn details -> send(owner, {:broker, details}) end)

    context = %{
      context({:error, %GRPC.RPCError{status: 5, message: "not found"}})
      | cancellation: broker
    }

    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 500)
    Context.attach(%{context | heartbeat_manager: manager})

    on_exit(fn ->
      Heartbeat.stop(manager)
      Context.detach()
    end)

    assert :ok = Context.heartbeat(:checkpoint)
    assert_receive {:broker, %CancellationDetails{reason: :not_found}}
  end

  test "a manually attached context still surfaces transient RPC errors synchronously" do
    context = context({:error, %GRPC.RPCError{status: 14, message: "unavailable"}})
    Context.attach(context)
    on_exit(&Context.detach/0)

    assert_raise GRPC.RPCError, fn -> Context.heartbeat(:direct_failure) end
    assert Context.heartbeat_details() == [:direct_failure]
    assert_receive {:rpc, :record_activity_task_heartbeat, _request, _options}
  end

  test "managed nonretryable errors are synchronous and retain the attempted details" do
    context = context({:error, %GRPC.RPCError{status: 3, message: "invalid argument"}})
    {:ok, manager} = Heartbeat.start(self(), context, heartbeat_throttle_interval: 500)
    Context.attach(%{context | heartbeat_manager: manager})

    on_exit(fn ->
      Heartbeat.stop(manager)
      Context.detach()
    end)

    assert_raise GRPC.RPCError, fn -> Context.heartbeat(:not_delivered) end
    assert Context.heartbeat_details() == [:not_delivered]
  end

  test "an asynchronous nonretryable error surfaces from the next status API" do
    manager = spawn(fn -> Process.sleep(:infinity) end)

    Context.attach(%{
      context(%WS.RecordActivityTaskHeartbeatResponse{})
      | heartbeat_manager: manager
    })

    on_exit(fn ->
      Process.exit(manager, :kill)
      Context.detach()
    end)

    send(
      self(),
      {:temporal_activity_heartbeat_status, manager,
       {:heartbeat_failure, make_ref(),
        {:error, %GRPC.RPCError{status: 3, message: "invalid argument"}}}}
    )

    assert_raise GRPC.RPCError, fn -> Context.activity_paused?() end
    assert Context.current!().heartbeat_error == nil
  end

  test "supports every mock heartbeat result and propagates heartbeat errors" do
    handlers = [
      {fn _ -> :ok end, {false, false}},
      {fn _ -> {:ok, %{cancellation_requested?: true, activity_paused?: true}} end, {true, true}}
    ]

    for {handler, {cancelled?, paused?}} <- handlers do
      Context.attach(%{
        context(%WS.RecordActivityTaskHeartbeatResponse{})
        | heartbeat_handler: handler
      })

      assert :ok = Context.heartbeat([:details])
      assert Context.heartbeat_details() == [:details]
      assert Context.cancellation_requested?() == cancelled?
      assert Context.activity_paused?() == paused?
    end

    Context.attach(%{
      context(%WS.RecordActivityTaskHeartbeatResponse{})
      | heartbeat_handler: fn _ -> {:cancel, :mock_cancel} end
    })

    assert_raise Temporal.Failure.CancelledError, ~r/mock_cancel/, fn -> Context.heartbeat([]) end

    Context.attach(%{
      context(%WS.RecordActivityTaskHeartbeatResponse{})
      | heartbeat_handler: fn _ -> {:error, %ArgumentError{message: "heartbeat failed"}} end
    })

    assert_raise ArgumentError, "heartbeat failed", fn -> Context.heartbeat([]) end

    Context.attach(context({:error, %ArgumentError{message: "RPC failed"}}))
    assert_raise ArgumentError, "RPC failed", fn -> Context.heartbeat(:failed_details) end
    assert Context.heartbeat_details() == [:failed_details]
    on_exit(&Context.detach/0)
  end

  defp context(response) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), response}}]
    }

    %Context{
      connection: connection,
      task: %{task_token: "task-token"},
      namespace: "default",
      task_queue: "queue",
      identity: "worker",
      attempt: 1,
      deadline: System.monotonic_time(:millisecond) + 10_000,
      heartbeat_details: []
    }
  end
end
