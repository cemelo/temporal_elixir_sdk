defmodule Temporal.Client.ConnectionCodecContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()

    connection = %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns-1",
      identity: "test",
      payload_codecs: [RecordingCodec]
    }

    {:ok, connection: connection}
  end

  test "encode passes the namespace", %{connection: connection} do
    Connection.encode(connection, ["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
    assert context.workflow_id == nil
  end

  test "decode passes the namespace", %{connection: connection} do
    payloads = Connection.encode(connection, ["value"])
    RecordingCodec.reset()

    Connection.decode(connection, payloads)

    assert [{:decode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
  end

  test "with_serialization_context/2 adds fields over the namespace", %{connection: connection} do
    connection
    |> Connection.with_serialization_context(workflow_id: "wf-1", run_id: "r-1")
    |> Connection.encode(["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
    assert context.workflow_id == "wf-1"
    assert context.run_id == "r-1"
  end

  test "the connection namespace always wins", %{connection: connection} do
    connection
    |> Connection.with_serialization_context(namespace: "attacker-supplied")
    |> Connection.encode(["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
  end
end
