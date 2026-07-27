defmodule Temporal.Common.RawValue do
  @moduledoc "A payload whose bytes and metadata should pass through unchanged."
  @enforce_keys [:data, :metadata]
  defstruct [:data, :metadata]

  @type t :: %__MODULE__{data: binary(), metadata: %{binary() => binary()}}
end

defmodule Temporal.Common.DataConverter.Default do
  @moduledoc """
  The SDK's default payload converter.

  This converter delegates to `Temporal.Common.DataConverter.ErlangTerm` so native Elixir values
  round-trip without losing atoms, tuples, structs, or non-string map keys. Use
  `Temporal.Common.DataConverter.JSON` explicitly when cross-language interoperability is required.
  """

  @behaviour Temporal.Common.DataConverter

  @impl true
  defdelegate to_payload(value), to: Temporal.Common.DataConverter.ErlangTerm

  @impl true
  defdelegate from_payload(payload), to: Temporal.Common.DataConverter.ErlangTerm

  @impl true
  defdelegate encodings(), to: Temporal.Common.DataConverter.ErlangTerm
end
