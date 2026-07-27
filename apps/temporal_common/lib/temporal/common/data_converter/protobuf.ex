defmodule Temporal.Common.DataConverter.Protobuf do
  @moduledoc """
  Protobuf payload converter for cross-SDK message interop.

  Handles both encodings other SDKs emit — `binary/protobuf` and `json/protobuf` — each carrying
  the fully qualified message name in the `messageType` metadata key.

  Message types resolve through an explicit registry rather than by deriving a module name from
  the wire value, which would let a remote peer control atom creation:

      config :temporal_common, protobuf_types: %{
        "myapp.v1.OrderRequest" => MyApp.V1.OrderRequest
      }

  An unregistered type returns `{:error, {:unknown_protobuf_type, name}}` and does not fall
  through to another converter — a silent fallback would hand Workflow code the wrong shape.
  Encoding uses the same registry in reverse, so an unregistered module fails loudly instead of
  producing a payload no peer can decode.

  Not part of the default converter chain. Opt in explicitly.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload

  @binary "binary/protobuf"
  @json "json/protobuf"

  @impl true
  def encodings, do: [@binary, @json]

  @impl true
  def to_payload(%Payload{} = payload), do: {:ok, payload}

  def to_payload(%module{} = message) do
    name =
      Enum.find_value(registry(), fn
        {name, ^module} -> name
        _other -> nil
      end)

    case name do
      nil ->
        {:error, {:unregistered_protobuf_module, module}}

      name ->
        {:ok,
         %Payload{
           metadata: %{"encoding" => @binary, "messageType" => name},
           data: Elixir.Protobuf.encode(message)
         }}
    end
  end

  def to_payload(value), do: {:error, {:not_a_protobuf_message, value}}

  @impl true
  def from_payload(%Payload{metadata: metadata, data: data}) do
    name = Map.get(metadata, "messageType")

    case Map.get(registry(), name) do
      nil ->
        {:error, {:unknown_protobuf_type, name}}

      module ->
        decode(Map.get(metadata, "encoding"), data, module)
    end
  end

  defp decode(@binary, data, module), do: {:ok, Elixir.Protobuf.decode(data, module)}
  defp decode(@json, data, module), do: Elixir.Protobuf.JSON.decode(data, module)
  defp decode(encoding, _data, _module), do: {:error, {:unsupported_protobuf_encoding, encoding}}

  defp registry, do: Application.get_env(:temporal_common, :protobuf_types, %{})
end
