defmodule Temporal.Common.RetryTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.Retry

  defp fast(overrides \\ []) do
    Retry.config(
      Keyword.merge(
        [initial_interval_ms: 1, max_interval_ms: 2, max_attempts: 5, max_elapsed_ms: 5_000],
        overrides
      )
    )
  end

  defp error(status), do: {:error, %GRPC.RPCError{status: status, message: "x"}}

  defp flaky(count, status) do
    agent =
      start_supervised!(
        Supervisor.child_spec({Agent, fn -> 0 end}, id: {:flaky, System.unique_integer()})
      )

    fun = fn ->
      n = Agent.get_and_update(agent, &{&1 + 1, &1 + 1})
      if n <= count, do: error(status), else: {:ok, :done}
    end

    {fun, fn -> Agent.get(agent, & &1) end}
  end

  describe "retryable status classification" do
    test "retries the transient statuses TypeScript retries" do
      for status <- [2, 8, 10, 11, 14, 15] do
        assert Retry.retryable?(%GRPC.RPCError{status: status, message: "x"}),
               "status #{status} should be retryable"
      end
    end

    test "does not retry statuses that carry Workflow meaning" do
      for status <- [1, 3, 5, 6, 7, 9, 12, 16] do
        refute Retry.retryable?(%GRPC.RPCError{status: status, message: "x"}),
               "status #{status} must not be retried"
      end
    end

    test "DEADLINE_EXCEEDED is not retried, since the call may already have been processed" do
      refute Retry.retryable?(%GRPC.RPCError{status: 4, message: "deadline"})
    end

    test "INTERNAL: retries the transient HTTP/2 shapes" do
      for message <- [
            "Received RST_STREAM with code 0",
            "Call ended without gRPC status",
            "Received RST_STREAM with code 2"
          ] do
        assert Retry.retryable?(%GRPC.RPCError{status: 13, message: message}),
               "#{inspect(message)} should be retryable"
      end
    end

    test "INTERNAL: does not retry a TLS alert, where retrying never helps" do
      refute Retry.retryable?(%GRPC.RPCError{
               status: 13,
               message:
                 "Received RST_STREAM with code 2 triggered by internal client error: SSL alert number 42"
             })
    end

    test "INTERNAL: does not retry decode failures, validation or compression errors" do
      for message <- [
            "failed to decode protobuf message",
            "compression error",
            "server-side validation failed"
          ] do
        refute Retry.retryable?(%GRPC.RPCError{status: 13, message: message}),
               "#{inspect(message)} must not be retried"
      end
    end

    test "ALREADY_EXISTS is not retried, so start-already-started stays observable" do
      refute Retry.retryable?(%GRPC.RPCError{status: 6, message: "already started"})
    end

    test "non-gRPC reasons are not retried" do
      refute Retry.retryable?(:closed)
      refute Retry.retryable?(%RuntimeError{message: "boom"})
    end
  end

  describe "run/4" do
    test "returns success without retrying" do
      {fun, attempts} = flaky(0, 14)

      assert {:ok, :done} = Retry.run(fast(), :describe_workflow, %{}, fun)
      assert attempts.() == 1
    end

    test "retries a transient failure until it succeeds" do
      {fun, attempts} = flaky(3, 14)

      assert {:ok, :done} = Retry.run(fast(), :describe_workflow, %{}, fun)
      assert attempts.() == 4
    end

    test "gives up after max_attempts and returns the last error" do
      {fun, attempts} = flaky(99, 14)

      assert {:error, %GRPC.RPCError{status: 14}} =
               Retry.run(fast(max_attempts: 3), :describe_workflow, %{}, fun)

      assert attempts.() == 3
    end

    test "returns a non-retryable error immediately" do
      {fun, attempts} = flaky(99, 5)

      assert {:error, %GRPC.RPCError{status: 5}} =
               Retry.run(fast(), :describe_workflow, %{}, fun)

      assert attempts.() == 1
    end

    test "does not retry when disabled" do
      {fun, attempts} = flaky(99, 14)

      assert {:error, _} = Retry.run(Retry.config(false), :describe_workflow, %{}, fun)
      assert attempts.() == 1
    end

    test "stops once the elapsed budget is gone" do
      {fun, attempts} = flaky(99, 14)

      assert {:error, _} =
               Retry.run(
                 fast(max_attempts: 1_000, initial_interval_ms: 5, max_elapsed_ms: 30),
                 :describe_workflow,
                 %{},
                 fun
               )

      assert attempts.() < 100
    end
  end

  describe "long polls" do
    test "are never retried" do
      for rpc <- [
            :poll_workflow_task_queue,
            :poll_activity_task_queue,
            :poll_nexus_task_queue
          ] do
        {fun, attempts} = flaky(99, 14)

        assert {:error, _} = Retry.run(fast(), rpc, %{}, fun)
        assert attempts.() == 1, "#{rpc} must not be retried"
      end
    end

    test "history long polls are detected by wait_new_event" do
      assert Retry.long_poll?(:get_workflow_execution_history, %{wait_new_event: true})
      refute Retry.long_poll?(:get_workflow_execution_history, %{wait_new_event: false})
    end
  end

  describe "backoff" do
    test "grows and is capped by max_interval" do
      {fun, _attempts} = flaky(4, 14)
      test = self()

      # The waits the policy asked for are recorded rather than timed, so a busy machine cannot
      # make this test pass or fail.
      Retry.run(
        fast(
          initial_interval_ms: 10,
          max_interval_ms: 20,
          max_attempts: 6,
          sleep: fn interval -> send(test, {:slept, interval}) end
        ),
        :describe_workflow,
        %{},
        fun
      )

      waits =
        for _ <- 1..4 do
          assert_received {:slept, interval}
          interval
        end

      # Doubles from the initial interval, then holds at the cap instead of reaching 40 and 80.
      assert waits == [10, 20, 20, 20]
      refute_received {:slept, _interval}
    end
  end

  describe "telemetry" do
    test "reports attempts only when a retry happened" do
      :telemetry.attach_many(
        "retry-test",
        [[:temporal, :client, :rpc, :retries]],
        fn event, measurements, metadata, _ ->
          send(self(), {:telemetry, event, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach("retry-test") end)

      {clean, _} = flaky(0, 14)
      Retry.run(fast(), :describe_workflow, %{}, clean)
      refute_received {:telemetry, _, _, _}

      {retried, _} = flaky(2, 14)
      Retry.run(fast(), :describe_workflow, %{}, retried)

      assert_received {:telemetry, [:temporal, :client, :rpc, :retries], %{attempts: 3},
                       %{rpc: :describe_workflow}}
    end
  end

  describe "config/1" do
    test "defaults are enabled" do
      assert %Retry{enabled?: true, max_attempts: 10} = Retry.config(nil)
    end

    test "false disables" do
      assert %Retry{enabled?: false} = Retry.config(false)
    end

    test "a keyword list overrides defaults" do
      assert %Retry{max_attempts: 3, max_interval_ms: 100} =
               Retry.config(max_attempts: 3, max_interval_ms: 100)
    end
  end
end
