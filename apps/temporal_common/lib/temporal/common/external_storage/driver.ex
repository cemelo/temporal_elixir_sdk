defmodule Temporal.Common.ExternalStorage.Driver do
  @moduledoc """
  A storage backend for `Temporal.Common.ExternalStorage`.

  A driver is registered as `module` or `{module, options}`, and every callback receives those
  options. The option `:name` overrides the driver's name, which defaults to `type/0`.

  The **name** is the routing key written into each reference, so it has to stay the same for as
  long as payloads stored under it must be readable, and it has to match across SDKs that share
  the storage. The **type** identifies the implementation (`"aws.s3driver"`, for instance) and is
  only reported in Worker heartbeats.

  Both `store/3` and `retrieve/3` are batched, and must answer with exactly one item per input,
  in the same order.

  A **claim** is a flat map of strings: whatever the driver needs to find the object again. What
  a driver stores is up to it; the bundled drivers store the serialized
  `temporal.api.common.v1.Payload`, as the other SDKs' drivers do.
  """

  alias Temporal.Api.Common.V1.Payload

  @type claim :: %{optional(String.t()) => String.t()}
  @type options :: keyword()

  @doc "A stable identifier of the driver implementation."
  @callback type() :: String.t()

  @doc """
  Stores `payloads`, returning one claim per payload in order.

  `context` is a `t:Temporal.Common.ExternalStorage.store_context/0`.
  """
  @callback store([Payload.t()], Temporal.Common.ExternalStorage.store_context(), options()) ::
              {:ok, [claim()]} | {:error, term()}

  @doc "Retrieves the payloads `claims` refer to, in order."
  @callback retrieve([claim()], map(), options()) :: {:ok, [Payload.t()]} | {:error, term()}
end
