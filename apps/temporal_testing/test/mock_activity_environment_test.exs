defmodule Temporal.Testing.MockActivityEnvironmentTest do
  use ExUnit.Case, async: true

  alias Temporal.Testing.MockActivityEnvironment

  defmodule RecordingActivity do
    use Temporal.Activity, name: "recording"

    def execute([value]) do
      info = Temporal.Activity.info()
      :ok = Temporal.Activity.heartbeat({:seen, value})
      {value, info.activity_type, info.attempt, Temporal.Activity.Context.heartbeat_details()}
    end
  end

  defmodule CancellableActivity do
    use Temporal.Activity, name: "cancellable"

    def execute(_args) do
      :ok = Temporal.Activity.heartbeat(:started)
      Temporal.Activity.Context.sleep(30_000)
    end
  end

  defmodule RapidHeartbeatActivity do
    use Temporal.Activity, name: "rapid-heartbeats"

    def execute(_args) do
      Enum.each([:first, :second, :third], &Temporal.Activity.heartbeat/1)
      :done
    end
  end

  setup do
    {:ok, environment} = MockActivityEnvironment.create(attempt: 3)

    on_exit(fn ->
      if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
    end)

    %{environment: environment}
  end

  test "runs an Activity with metadata and captures heartbeats without a server", context do
    :ok = MockActivityEnvironment.subscribe(context.environment)

    assert {:ok, {"value", "recording", 3, [seen: "value"]}} =
             MockActivityEnvironment.run(context.environment, RecordingActivity, ["value"])

    assert_receive {:temporal_activity_heartbeat, environment, [seen: "value"]}
    assert environment == context.environment
    assert MockActivityEnvironment.heartbeats(context.environment) == [[seen: "value"]]
  end

  test "preserves synchronous heartbeat_handler delivery without coalescing", context do
    :ok = MockActivityEnvironment.subscribe(context.environment)

    assert {:ok, :done} =
             MockActivityEnvironment.run(context.environment, RapidHeartbeatActivity, [])

    assert_receive {:temporal_activity_heartbeat, _environment, [:first]}
    assert_receive {:temporal_activity_heartbeat, _environment, [:second]}
    assert_receive {:temporal_activity_heartbeat, _environment, [:third]}

    assert MockActivityEnvironment.heartbeats(context.environment) == [
             [:first],
             [:second],
             [:third]
           ]
  end

  test "injects cancellation into a running Activity", context do
    :ok = MockActivityEnvironment.subscribe(context.environment)

    task =
      Task.async(fn ->
        MockActivityEnvironment.run(context.environment, CancellableActivity, [])
      end)

    assert_receive {:temporal_activity_heartbeat, _environment, [:started]}
    assert :ok = MockActivityEnvironment.cancel(context.environment, :worker_shutdown)

    assert {:error, %Temporal.Failure.CancelledError{message: message}} = Task.await(task, 1_000)
    assert message =~ "worker_shutdown"
    assert MockActivityEnvironment.cancelled?(context.environment)

    assert %Temporal.Activity.CancellationDetails{reason: :worker_shutdown} =
             MockActivityEnvironment.cancellation_details(context.environment)
  end

  describe "context completeness" do
    defmodule IntrospectingActivity do
      use Temporal.Activity, name: "introspecting"

      def execute(_args) do
        info = Temporal.Activity.info()

        %{
          local?: Temporal.Activity.Context.local?(),
          retry_policy: info.retry_policy,
          priority: info.priority,
          headers: info.headers,
          start_to_close: info.start_to_close_timeout,
          schedule_to_close: info.schedule_to_close_timeout,
          heartbeat_timeout: info.heartbeat_timeout
        }
      end
    end

    test "fields that carry real values under a Worker are settable here" do
      {:ok, environment} =
        MockActivityEnvironment.create(
          is_local?: true,
          retry_policy: %{maximum_attempts: 3},
          priority: :high,
          headers: %{"x-tenant" => "acme"},
          start_to_close_timeout: 30_000,
          schedule_to_close_timeout: 60_000,
          heartbeat_timeout: 5_000
        )

      on_exit(fn ->
        if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
      end)

      assert {:ok, seen} = MockActivityEnvironment.run(environment, IntrospectingActivity, [])

      assert seen.local? == true
      assert seen.retry_policy == %{maximum_attempts: 3}
      assert seen.priority == :high
      assert seen.headers == %{"x-tenant" => "acme"}
      assert seen.start_to_close == 30_000
      assert seen.schedule_to_close == 60_000
      assert seen.heartbeat_timeout == 5_000
    end

    test "they default to the same absence a Worker would report" do
      {:ok, environment} = MockActivityEnvironment.create()

      on_exit(fn ->
        if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
      end)

      assert {:ok, seen} = MockActivityEnvironment.run(environment, IntrospectingActivity, [])

      assert seen.local? == false
      assert seen.retry_policy == nil
      assert seen.headers == %{}
    end

    test "Activity interceptors can be exercised" do
      defmodule ExecuteStageInterceptor do
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:execute_activity]

        @impl true
        def intercept(:execute_activity, input, next, test_pid) do
          send(test_pid, {:intercepted, input.activity_type, input.args, input.info.attempt})
          {:wrapped, next.(%{input | args: [:replaced]})}
        end
      end

      defmodule InterceptedActivity do
        use Temporal.Activity, name: "intercepted"

        def execute(args), do: {:ran, args}
      end

      {:ok, environment} =
        MockActivityEnvironment.create(
          attempt: 4,
          interceptors: [{ExecuteStageInterceptor, self()}]
        )

      on_exit(fn ->
        if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
      end)

      assert {:ok, {:wrapped, {:ran, [:replaced]}}} =
               MockActivityEnvironment.run(environment, InterceptedActivity, [:original])

      assert_receive {:intercepted, "intercepted", [:original], 4}
    end

    test "the assertion interceptor converts a failed assertion under the mock" do
      {:ok, environment} =
        MockActivityEnvironment.create(interceptors: [Temporal.Testing.AssertionInterceptor])

      on_exit(fn ->
        if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
      end)

      assert {:error, %Temporal.Failure.ApplicationError{} = error} =
               MockActivityEnvironment.run(environment, fn _args -> assert 1 == 2 end)

      assert Temporal.Testing.assertion_error?(error)
      assert error.message =~ "1 == 2"
    end

    test "log attribute interceptors still run" do
      defmodule TaggingInterceptor do
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:log_attributes, :metric_tags]

        @impl true
        def intercept(_operation, input, next, _config),
          do: next.(%{input | attributes: Keyword.put(input.attributes, :tenant, "acme")})
      end

      defmodule TagReadingActivity do
        use Temporal.Activity, name: "tag-reading"

        def execute(_args), do: Temporal.Activity.Logger.tags()
      end

      {:ok, environment} =
        MockActivityEnvironment.create(interceptors: [{TaggingInterceptor, nil}])

      on_exit(fn ->
        if Process.alive?(environment.pid), do: MockActivityEnvironment.stop(environment)
      end)

      assert {:ok, tags} = MockActivityEnvironment.run(environment, TagReadingActivity, [])

      assert tags[:tenant] == "acme"
    end
  end

  test "supports a one-shot Activity function" do
    assert {:ok, 5} = MockActivityEnvironment.run(fn [left, right] -> left + right end, [2, 3])
  end
end
