defmodule Temporal.Common.DataConverter.Standard do
  @moduledoc """
  The cross-SDK standard converter chain: `binary/null`, then `binary/plain`, then `json/plain`.

  Byte-for-byte equivalent to `Temporal.Common.DataConverter.JSON` — same order, same encodings —
  but assembled from leaves, so a chain can be extended without hand-merging converter modules.
  Select it with `data_converter: :standard`.

  This is *not* the SDK default. `Temporal.Common.DataConverter.ErlangTerm` is, because it
  preserves atoms, tuples, structs, and non-string map keys that JSON cannot.
  """

  alias Temporal.Common.DataConverter.Encoding

  use Temporal.Common.DataConverter.Composite,
    converters: [Encoding.Null, Encoding.Binary, Encoding.Json]
end
