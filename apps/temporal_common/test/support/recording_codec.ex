defmodule Temporal.Common.Test.RecordingCodec do
  @moduledoc false

  @behaviour Temporal.Common.PayloadCodec

  @key {__MODULE__, :contexts}

  def reset, do: Process.put(@key, [])

  def contexts, do: @key |> Process.get([]) |> Enum.reverse()

  @impl true
  def encode(payloads, context) do
    record({:encode, context})
    {:ok, payloads}
  end

  @impl true
  def decode(payloads, context) do
    record({:decode, context})
    {:ok, payloads}
  end

  defp record(entry), do: Process.put(@key, [entry | Process.get(@key, [])])
end
