defmodule Temporal do
  @moduledoc """
  Native Temporal SDK for Elixir.

  Use `Temporal.Client.connect/1`, `Temporal.Worker.start_link/1`, `use Temporal.Workflow`,
  and `use Temporal.Activity`. The implementation uses Elixir/OTP and direct gRPC; it does not
  delegate execution to the parent Erlang SDK or to a native Core bridge.
  """

  defdelegate connect(options \\ []), to: Temporal.Client
  defdelegate start_worker(options), to: Temporal.Worker, as: :start_link
end
