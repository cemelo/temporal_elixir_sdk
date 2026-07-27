defmodule Temporal.Activity.ExecutorTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.Executor
  alias Temporal.Api.Common.V1.ActivityType
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Failure.{ApplicationError, CancelledError}

  defmodule HeartbeatInterceptor do
    @moduledoc false

    def intercept(:client_rpc, %{rpc: :record_activity_task_heartbeat}, _next, flags) do
      {:ok, struct!(%WS.RecordActivityTaskHeartbeatResponse{}, flags)}
    end

    def intercept(:client_rpc, input, _next, _flags), do: {:ok, %{operation: input.rpc}}
  end

  defmodule StoppingActivity do
    use Temporal.Activity, name: "stopping"

    def execute(_args) do
      :ok = Temporal.Activity.heartbeat(:progress)
      Temporal.Activity.Context.sleep(30_000)
    end
  end

  defmodule DeclaredCancellationActivity do
    use Temporal.Activity, name: "declared"

    def execute([reason]) do
      raise CancelledError,
        message: "stopped",
        details: [:checkpoint],
        cancellation_details: Temporal.Activity.CancellationDetails.new!(reason)
    end
  end

  describe "pause and reset" do
    test "a paused Activity fails with the cross-SDK ActivityPause type" do
      assert {:error, {:error, %ApplicationError{} = failure}, []} =
               execute(StoppingActivity, "stopping", activity_paused: true)

      assert failure.type == "ActivityPause"
      assert failure.message == "Activity paused"
    end

    test "a reset Activity fails with the cross-SDK ActivityReset type" do
      assert {:error, {:error, %ApplicationError{} = failure}, []} =
               execute(StoppingActivity, "stopping", activity_reset: true)

      assert failure.type == "ActivityReset"
      assert failure.message == "Activity reset"
    end

    test "reset wins when the server reports both" do
      assert {:error, {:error, %ApplicationError{type: "ActivityReset"}}, []} =
               execute(StoppingActivity, "stopping", activity_paused: true, activity_reset: true)
    end

    test "an ordinary cancellation is still reported as a cancellation" do
      assert {:cancelled, _details} =
               execute(StoppingActivity, "stopping", cancel_requested: true)
    end

    test "an explicit cancel alongside a pause is still a cancellation" do
      assert {:cancelled, _details} =
               execute(StoppingActivity, "stopping",
                 cancel_requested: true,
                 activity_paused: true
               )
    end

    test "the reason on the raised error is enough, without the heartbeat flags" do
      for {reason, type} <- [paused: "ActivityPause", reset: "ActivityReset"] do
        assert {:error, {:error, %ApplicationError{type: ^type}}, []} =
                 execute(DeclaredCancellationActivity, "declared", [], [reason])
      end
    end

    test "a cancellation with no pause or reset reason keeps its payload details" do
      assert {:cancelled, [:checkpoint]} =
               execute(DeclaredCancellationActivity, "declared", [], [:cancel_requested])
    end
  end

  describe "invoke/3" do
    defmodule RecordingInterceptor do
      @moduledoc false

      def operations, do: [:execute_activity]

      def intercept(:execute_activity, input, next, owner) do
        send(owner, {:intercepted, input.module, input.args, input.is_local?})
        next.(input)
      end
    end

    defmodule EchoActivity do
      use Temporal.Activity, name: "echo"

      def execute(args), do: {:echoed, args}
    end

    test "runs the body through the :execute_activity chain" do
      context = local_context(interceptors: [{RecordingInterceptor, self()}])

      assert Executor.invoke(EchoActivity, [1, 2], context) == {:echoed, [1, 2]}
      assert_receive {:intercepted, EchoActivity, [1, 2], false}
    end

    test "tells an interceptor whether it is looking at a local Activity" do
      context = local_context(interceptors: [{RecordingInterceptor, self()}], is_local?: true)

      assert Executor.invoke(EchoActivity, [:x], context) == {:echoed, [:x]}
      assert_receive {:intercepted, EchoActivity, [:x], true}
    end

    test "accepts a plain function, as a local Activity may be" do
      context = local_context(interceptors: [{RecordingInterceptor, self()}], is_local?: true)

      assert Executor.invoke(fn args -> {:from_fun, args} end, [7], context) == {:from_fun, [7]}
      assert_receive {:intercepted, _fun, [7], true}
    end

    defp local_context(overrides) do
      struct!(
        %Temporal.Activity.Context{
          connection: nil,
          task: nil,
          namespace: "default",
          task_queue: "queue",
          identity: "worker",
          activity_type: "echo"
        },
        overrides
      )
    end
  end

  defp execute(module, type, heartbeat_flags, args \\ []) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{HeartbeatInterceptor, heartbeat_flags}]
    }

    task = %WS.PollActivityTaskQueueResponse{
      task_token: "task-token",
      activity_id: "activity-id",
      activity_type: %ActivityType{name: type},
      attempt: 1,
      input: Connection.encode(connection, args),
      start_to_close_timeout: nil
    }

    Executor.execute(module, task, connection, task_queue: "queue")
  end
end
