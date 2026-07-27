defmodule Temporal.Common.Interceptor do
  @moduledoc """
  Cross-cutting SDK interception contract.

  An interceptor receives an operation atom, an input map, and a continuation. Client,
  activity, workflow, and worker operations all use the same composable shape.

  ## Selecting operations

  An interceptor declares the operations it wants with `c:operations/0`. Omitting the callback
  means `[:client_rpc]`, the raw-RPC stage — so an interceptor written against an earlier version
  keeps receiving exactly what it did before, and adding operation stages never turns a
  single-clause `intercept/3` into a `FunctionClauseError`. Return `:all` for a cross-cutting
  concern such as tracing.

      defmodule AuditInterceptor do
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:start_workflow, :signal_workflow]

        @impl true
        def intercept(operation, input, next, _config) do
          log(operation, input)
          next.(input)
        end
      end
  """

  @callback intercept(operation :: atom(), input :: map(), next :: (map() -> term())) :: term()

  @doc """
  Same as `c:intercept/3` with the configuration term the interceptor was registered with.

  An interceptor implements one arity or the other; `intercept/4` is preferred when present.
  """
  @callback intercept(
              operation :: atom(),
              input :: map(),
              next :: (map() -> term()),
              config :: term()
            ) :: term()

  @doc """
  Operations this interceptor handles, or `:all`.

  Omit the callback to receive only `:client_rpc`.
  """
  @callback operations() :: [atom()] | :all

  @optional_callbacks intercept: 3, intercept: 4, operations: 0

  @spec call([module() | {module(), term()}], atom(), map(), (map() -> term())) :: term()
  def call(interceptors, operation, input, terminal) do
    invoke = fn
      {module, config}, current, next ->
        if exports?(module, :intercept, 4) do
          module.intercept(operation, current, next, config)
        else
          module.intercept(operation, Map.put(current, :interceptor_config, config), next)
        end

      module, current, next ->
        module.intercept(operation, current, next)
    end

    interceptors
    |> Enum.filter(&handles?(&1, operation))
    |> Enum.reverse()
    |> Enum.reduce(terminal, fn interceptor, next ->
      fn current -> invoke.(interceptor, current, next) end
    end)
    |> then(& &1.(input))
  end

  defp handles?({module, _config}, operation), do: handles?(module, operation)

  defp handles?(module, operation) do
    if exports?(module, :operations, 0) do
      case module.operations() do
        :all -> true
        operations -> operation in operations
      end
    else
      operation == :client_rpc
    end
  end

  # `function_exported?/3` returns false for unloaded modules.
  defp exports?(module, function, arity) do
    Code.ensure_loaded?(module) and function_exported?(module, function, arity)
  end
end
