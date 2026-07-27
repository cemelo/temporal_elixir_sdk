defmodule Temporal.Common.DataConverter.ProtobufTest do
  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.WorkflowType
  alias Temporal.Common.DataConverter.Protobuf

  defmodule Unregistered do
    @moduledoc false
    defstruct [:x]
  end

  setup do
    Application.put_env(:temporal_common, :protobuf_types, %{
      "temporal.api.common.v1.WorkflowType" => WorkflowType
    })

    on_exit(fn -> Application.delete_env(:temporal_common, :protobuf_types) end)
  end

  test "claims both protobuf encodings so it can join a converter chain" do
    assert Protobuf.encodings() == ["binary/protobuf", "json/protobuf"]
  end

  test "round-trips binary/protobuf" do
    message = %WorkflowType{name: "MyWorkflow"}

    assert {:ok, payload} = Protobuf.to_payload(message)
    assert payload.metadata["encoding"] == "binary/protobuf"
    assert payload.metadata["messageType"] == "temporal.api.common.v1.WorkflowType"

    assert {:ok, decoded} = Protobuf.from_payload(payload)
    assert decoded.name == "MyWorkflow"
  end

  test "decodes json/protobuf" do
    {:ok, json} = Elixir.Protobuf.JSON.encode(%WorkflowType{name: "MyWorkflow"})

    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{
        "encoding" => "json/protobuf",
        "messageType" => "temporal.api.common.v1.WorkflowType"
      },
      data: json
    }

    assert {:ok, decoded} = Protobuf.from_payload(payload)
    assert decoded.name == "MyWorkflow"
  end

  test "unregistered message type returns an error rather than creating an atom" do
    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{
        "encoding" => "binary/protobuf",
        "messageType" => "not.registered.Type"
      },
      data: <<>>
    }

    assert {:error, {:unknown_protobuf_type, "not.registered.Type"}} =
             Protobuf.from_payload(payload)
  end

  test "encoding an unregistered struct is an error" do
    assert {:error, {:unregistered_protobuf_module, Unregistered}} =
             Protobuf.to_payload(%Unregistered{x: 1})
  end

  test "an unsupported encoding is an error" do
    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{
        "encoding" => "binary/plain",
        "messageType" => "temporal.api.common.v1.WorkflowType"
      },
      data: <<>>
    }

    assert {:error, {:unsupported_protobuf_encoding, "binary/plain"}} =
             Protobuf.from_payload(payload)
  end

  test "a missing messageType is an error" do
    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{"encoding" => "binary/protobuf"},
      data: <<>>
    }

    assert {:error, {:unknown_protobuf_type, nil}} = Protobuf.from_payload(payload)
  end
end
