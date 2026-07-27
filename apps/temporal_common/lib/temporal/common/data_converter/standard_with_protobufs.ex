defmodule Temporal.Common.DataConverter.StandardWithProtobufs do
  @moduledoc """
  `Temporal.Common.DataConverter.Standard` with protobuf message support spliced in.

  Order is `binary/null`, `binary/plain`, protobuf, `json/plain`. Protobuf sits ahead of JSON so a
  registered message encodes as `binary/protobuf` rather than as whatever JSON makes of its struct
  fields. Select it with `data_converter: :standard_with_protobufs`.

  Message types still resolve through the `:protobuf_types` registry documented on
  `Temporal.Common.DataConverter.Protobuf`; an unregistered struct falls through to the JSON leaf
  like any other value.
  """

  alias Temporal.Common.DataConverter.{Encoding, Protobuf}

  use Temporal.Common.DataConverter.Composite,
    converters: [Encoding.Null, Encoding.Binary, Protobuf, Encoding.Json]
end
