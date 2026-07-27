defmodule Temporal.Client.EagerDispatch do
  @moduledoc """
  Hand-off point for a Workflow Task the server returns inline with `StartWorkflowExecution`.

  Eager Workflow start skips the Task Queue round trip: the server answers the start request with
  the first Workflow Task attached, and a Worker in this VM runs it immediately. That is only
  correct if a Worker for the target namespace and Task Queue exists *and* has a free Workflow Task
  slot, so a slot is reserved before the request is sent and released if the server declines.

  The Worker application implements this behaviour. The client resolves it at runtime rather than
  depending on `temporal_worker`, which depends on `temporal_client`. Pass `:eager_dispatcher` to
  override the resolved module.
  """

  @typedoc "Opaque handle for a reserved Worker slot."
  @type reservation :: term()

  @doc "Reserves a Workflow Task slot on a local Worker, or returns `:error` if none can serve."
  @callback reserve(namespace :: String.t(), task_queue :: String.t()) ::
              {:ok, reservation()} | :error

  @doc "Runs an eagerly returned Workflow Task on the reserved Worker and frees the slot."
  @callback dispatch(reservation(), task :: struct()) :: :ok

  @doc "Frees a reservation the server did not use."
  @callback release(reservation()) :: :ok

  @worker_dispatcher Temporal.Worker.EagerDispatch

  @doc """
  Resolves the dispatcher module, or `nil` when eager start cannot be served locally.
  """
  @spec module(keyword()) :: module() | nil
  def module(options \\ []) do
    case Keyword.fetch(options, :eager_dispatcher) do
      {:ok, module} -> module
      :error -> default()
    end
  end

  defp default do
    if Code.ensure_loaded?(@worker_dispatcher), do: @worker_dispatcher
  end

  @doc """
  Reserves a slot for an eager start, returning `{module, reservation}` or `nil`.
  """
  @spec reserve(keyword(), String.t(), String.t()) :: {module(), reservation()} | nil
  def reserve(options, namespace, task_queue) do
    with module when not is_nil(module) <- module(options),
         {:ok, reservation} <- module.reserve(namespace, task_queue) do
      {module, reservation}
    else
      _ -> nil
    end
  end

  @doc "Dispatches an eagerly returned Workflow Task, or releases the reservation if there is none."
  @spec settle(nil | {module(), reservation()}, nil | struct()) :: :ok
  def settle(nil, _task), do: :ok

  def settle({module, reservation}, nil), do: module.release(reservation)

  def settle({module, reservation}, task), do: module.dispatch(reservation, task)
end
