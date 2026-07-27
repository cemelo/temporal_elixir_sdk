defmodule Temporal.Worker.ConnectionOwner do
  @moduledoc false
  use GenServer

  alias Temporal.Client.Connection

  @enforce_keys [:connection, :close, :closed]
  defstruct [:connection, :close, :closed]

  def new(%Connection{} = connection, close \\ &Connection.close/1) when is_function(close, 1) do
    %__MODULE__{connection: connection, close: close, closed: :atomics.new(1, [])}
  end

  def start_link(%__MODULE__{} = owner), do: GenServer.start_link(__MODULE__, owner)

  def start_link(options) when is_list(options) do
    connection = Keyword.fetch!(options, :connection)
    close = Keyword.get(options, :close, &Connection.close/1)
    start_link(new(connection, close))
  end

  def close(%__MODULE__{connection: connection, close: close, closed: closed}) do
    # Supervisor rollback and the Worker startup fallback share this one-shot guard.
    case :atomics.exchange(closed, 1, 1) do
      0 ->
        close.(connection)
        :ok

      _already_closed ->
        :ok
    end
  end

  @impl true
  def init(%__MODULE__{} = owner) do
    Process.flag(:trap_exit, true)
    {:ok, owner}
  end

  @impl true
  def terminate(_reason, owner), do: close(owner)
end
