defmodule Temporal.Common.ExternalStorage.Driver.Memory do
  @moduledoc """
  Keeps stored payloads in an ETS table in this VM. For tests.

  Options:

    * `:table` — the ETS table name, default `#{inspect(__MODULE__)}`. The table is created on
      first use and owned by a long-lived process, so it outlives the test that first touched it.
    * `:name` — the driver name written into references, default `"local.memory"`.
  """

  @behaviour Temporal.Common.ExternalStorage.Driver

  alias Temporal.Api.Common.V1.Payload

  @impl true
  def type, do: "local.memory"

  @impl true
  def store(payloads, _context, options) do
    table = table(options)

    claims =
      Enum.map(payloads, fn payload ->
        bytes = Payload.encode(payload)
        key = :sha256 |> :crypto.hash(bytes) |> Base.encode16(case: :lower)
        :ets.insert(table, {key, bytes})
        %{"key" => key}
      end)

    {:ok, claims}
  end

  @impl true
  def retrieve(claims, _context, options) do
    table = table(options)

    Enum.reduce_while(claims, {:ok, []}, fn claim, {:ok, payloads} ->
      case :ets.lookup(table, Map.get(claim, "key")) do
        [{_key, bytes}] -> {:cont, {:ok, [Payload.decode(bytes) | payloads]}}
        [] -> {:halt, {:error, {:not_found, claim}}}
      end
    end)
    |> case do
      {:ok, payloads} -> {:ok, Enum.reverse(payloads)}
      error -> error
    end
  end

  @doc "The number of objects held in the table."
  @spec count(keyword()) :: non_neg_integer()
  def count(options \\ []), do: options |> table() |> :ets.info(:size)

  @doc "Deletes every stored object."
  @spec clear(keyword()) :: :ok
  def clear(options \\ []) do
    options |> table() |> :ets.delete_all_objects()
    :ok
  end

  defp table(options) do
    name = Keyword.get(options, :table, __MODULE__)

    if :ets.whereis(name) == :undefined do
      parent = self()

      # The owner must outlive the caller, or the table vanishes with the first test process.
      pid =
        spawn(fn ->
          created? =
            try do
              :ets.new(name, [:named_table, :public, :set, read_concurrency: true])
              true
            rescue
              # Another caller created it between the check and here.
              ArgumentError -> false
            end

          send(parent, {:table_ready, name})
          if created?, do: Process.sleep(:infinity)
        end)

      receive do
        {:table_ready, ^name} -> :ok
      after
        5_000 -> Process.exit(pid, :kill)
      end
    end

    name
  end
end
