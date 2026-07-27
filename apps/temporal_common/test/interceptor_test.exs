defmodule Temporal.Common.InterceptorTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.{Interceptor, Telemetry}

  defmodule RecordingInterceptor do
    def operations, do: :all

    def intercept(operation, input, next, {owner, name}) do
      send(owner, {:before, name, operation, input.value})
      result = next.(%{input | value: input.value ++ [name]})
      send(owner, {:after, name, result})
      result
    end
  end

  defmodule ConfigFromInputInterceptor do
    def operations, do: :all

    def intercept(_operation, input, next) do
      next.(Map.put(input, :value, input.interceptor_config))
    end
  end

  defmodule ShortCircuitInterceptor do
    def operations, do: :all

    def intercept(_operation, input, _next), do: {:short_circuit, input.value}
  end

  test "composes interceptors in declaration order" do
    interceptors = [
      {RecordingInterceptor, {self(), :first}},
      {RecordingInterceptor, {self(), :second}}
    ]

    assert [:first, :second, :terminal] =
             Interceptor.call(interceptors, :operation, %{value: []}, fn input ->
               input.value ++ [:terminal]
             end)

    assert_receive {:before, :first, :operation, []}
    assert_receive {:before, :second, :operation, [:first]}
    assert_receive {:after, :second, [:first, :second, :terminal]}
    assert_receive {:after, :first, [:first, :second, :terminal]}
  end

  test "supports empty chains and tuple configuration for three-arity interceptors" do
    terminal = fn input -> input.value end
    assert :unchanged = Interceptor.call([], :operation, %{value: :unchanged}, terminal)

    assert :configured =
             Interceptor.call(
               [{ConfigFromInputInterceptor, :configured}],
               :operation,
               %{value: :initial},
               terminal
             )
  end

  test "supports intentional short-circuiting" do
    terminal = fn _input -> flunk("terminal must not run") end

    assert {:short_circuit, :value} =
             Interceptor.call([ShortCircuitInterceptor], :operation, %{value: :value}, terminal)
  end

  test "telemetry spans classify errors and ordinary return values" do
    assert {:error, :failed} =
             Telemetry.span([:test, :error], %{}, fn -> {:error, :failed} end)

    assert :ordinary = Telemetry.span([:test, :ordinary], %{}, fn -> :ordinary end)
    assert :ok = Telemetry.execute([:test, :event], %{count: 1}, %{source: :test})
  end

  test "emits canonical telemetry span lifecycle events" do
    handler_id = {__MODULE__, make_ref()}

    :ok =
      :telemetry.attach_many(
        handler_id,
        [
          [:temporal, :test, :span, :start],
          [:temporal, :test, :span, :stop]
        ],
        &__MODULE__.handle_event/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert {:ok, 42} = Telemetry.span([:test, :span], %{operation: :test}, fn -> {:ok, 42} end)

    assert_receive {[:temporal, :test, :span, :start], start_measurements, start_metadata}
    assert is_integer(start_measurements.monotonic_time)
    assert start_metadata.operation == :test

    assert_receive {[:temporal, :test, :span, :stop], stop_measurements, stop_metadata}
    assert is_integer(stop_measurements.duration)
    assert stop_metadata.status == :ok
  end

  test "an interceptor whose module is not loaded yet still declares its operations" do
    module = Temporal.Common.LazyInterceptor

    :code.purge(module)
    :code.delete(module)
    :code.purge(module)
    refute :erlang.function_exported(module, :operations, 0)

    assert Temporal.Common.Interceptor.call([module], :start_workflow, %{}, fn _ -> :terminal end) ==
             :intercepted
  end

  def handle_event(event, measurements, metadata, owner) do
    send(owner, {event, measurements, metadata})
  end
end
