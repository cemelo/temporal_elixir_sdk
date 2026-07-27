defmodule Temporal.Client do
  @moduledoc """
  Entry point for Temporal service clients.

  The struct mirrors the TypeScript `Client`: workflow, schedule, activity-completion,
  task-queue, batch, and operator APIs share one connection.
  """

  alias Temporal.Client.Connection

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  @spec connect(keyword()) :: {:ok, t()} | {:error, term()}
  def connect(options \\ []) do
    with {:ok, connection} <- Connection.connect(options) do
      {:ok, %__MODULE__{connection: connection}}
    end
  end

  @spec close(t()) :: :ok
  def close(%__MODULE__{connection: connection}), do: Connection.close(connection)

  def workflow(%__MODULE__{connection: connection}), do: Temporal.Client.Workflow.new(connection)
  def activity(%__MODULE__{connection: connection}), do: Temporal.Client.Activity.new(connection)
  def schedule(%__MODULE__{connection: connection}), do: Temporal.Client.Schedule.new(connection)

  def activity_completion(%__MODULE__{connection: connection}),
    do: Temporal.Client.AsyncActivity.new(connection)

  def task_queue(%__MODULE__{connection: connection}),
    do: Temporal.Client.TaskQueue.new(connection)

  def batch(%__MODULE__{connection: connection}), do: Temporal.Client.Batch.new(connection)
  def operator(%__MODULE__{connection: connection}), do: Temporal.Client.Operator.new(connection)

  def deployment(%__MODULE__{connection: connection}),
    do: Temporal.Client.Deployment.new(connection)

  def nexus(%__MODULE__{connection: connection}), do: Temporal.Client.Nexus.new(connection)

  @doc """
  Asks the server's gRPC health service whether it is serving.

  `{:ok, :serving}` when it is. See `Temporal.Client.Health` for the other statuses and for why
  this is not the same question as "is the connection open".
  """
  @spec health(t(), keyword()) :: {:ok, atom()} | {:error, term()}
  def health(%__MODULE__{connection: connection}, options \\ []),
    do: Temporal.Client.Health.check(connection, options)

  @doc """
  The server's version and capabilities, as `connect/1` recorded them.

  `nil` when the connection was built with `Temporal.Client.Connection.lazy/1` or the server did not
  answer the probe; call `Temporal.Client.Connection.system_info/2` to ask again.
  """
  @spec capabilities(t()) :: nil | struct()
  def capabilities(%__MODULE__{connection: connection}), do: connection.capabilities
end
