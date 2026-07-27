defmodule Temporal.Workflow.CancellationScope do
  @moduledoc """
  Structured cancellation for a group of Workflow operations.

  A scope owns everything started inside it. Cancelling the scope requests cancellation of every
  Activity, timer, Child Workflow, and Nexus operation still pending within it — and of every
  nested scope — which is what makes "abandon this whole sub-tree" and "race a timeout against
  work" expressible.

      # Cancel a sub-tree.
      scope = CancellationScope.new()

      CancellationScope.run(scope, fn ->
        Workflow.start_activity(Reserve, [order])
        Workflow.start_activity(Charge, [order])
      end)

      CancellationScope.cancel(scope)

  Cancellation is a *request*, matching Temporal's semantics everywhere else: an operation may
  still complete successfully after being asked to stop, which is exactly what makes compensation
  logic correct. Awaiting a cancelled-but-completed operation returns its result.

  A `non_cancellable/1` scope is a firewall in both directions — neither an enclosing scope nor
  Workflow-level cancellation reaches inside it.
  """

  @enforce_keys [:id]
  defstruct [:id, :parent_id, cancellable?: true]

  @type t :: %__MODULE__{id: term(), parent_id: term() | nil, cancellable?: boolean()}

  @doc "Builds a scope. `:cancellable` defaults to true."
  def new(options \\ []) do
    %__MODULE__{
      id: Keyword.get_lazy(options, :id, fn -> make_ref() end),
      cancellable?: Keyword.get(options, :cancellable, true)
    }
  end

  @doc """
  Runs `fun` with `scope` active, so operations started inside belong to it.

  With a `:timeout` option, returns `{:ok, result}` or `{:error, :timeout}` and cancels the scope
  when the timer wins — the `withTimeout` idiom.
  """
  def run(%__MODULE__{} = scope, fun) when is_function(fun, 0) do
    Temporal.Workflow.Runtime.run_cancellation_scope(scope, fun)
  end

  def run(options, fun) when is_list(options) do
    case Keyword.pop(options, :timeout) do
      {nil, options} ->
        options |> new() |> run(fun)

      {timeout, options} ->
        Temporal.Workflow.Runtime.run_scope_with_timeout(new(options), timeout, fun)
    end
  end

  @doc "Runs `fun` in a scope that no outer cancellation can reach."
  def non_cancellable(fun), do: run(new(cancellable: false), fun)

  @doc """
  Requests cancellation of every pending operation in `scope` and its descendants.

  A no-op for operations already resolved or already cancelled, and idempotent across replay.
  """
  def cancel(%__MODULE__{} = scope), do: Temporal.Workflow.Runtime.cancel_scope(scope)

  @doc "Whether `scope` — or an ancestor that can reach it — has been cancelled."
  def cancelled?(%__MODULE__{} = scope),
    do: Temporal.Workflow.Runtime.scope_cancelled?(scope)

  def cancellation_requested?, do: Temporal.Workflow.Runtime.cancellation_requested?()
end
