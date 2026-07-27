defmodule Temporal.Common.DataConverter.CompositeTest do
  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.{Payload, WorkflowType}
  alias Temporal.Common.{DataConverter, RawValue}

  alias Temporal.Common.DataConverter.{
    Composite,
    Encoding,
    ErlangTerm,
    JSON,
    Protobuf,
    Standard,
    StandardWithProtobufs
  }

  defmodule RecordingLeaf do
    @moduledoc false

    defmacro __using__(encoding: encoding) do
      quote do
        @behaviour Temporal.Common.DataConverter

        @impl true
        def encodings, do: [unquote(encoding)]

        @impl true
        def to_payload(_value), do: {:error, :recording_leaf_never_encodes}

        @impl true
        def from_payload(_payload) do
          Temporal.Common.DataConverter.CompositeTest.RecordingLeaf.record(__MODULE__)
          {:ok, {:decoded_by, __MODULE__}}
        end
      end
    end

    def record(module), do: Process.put(:decoded_by, Process.get(:decoded_by, []) ++ [module])
    def calls, do: Process.get(:decoded_by, [])
  end

  defmodule RecordingA do
    @moduledoc false
    use RecordingLeaf, encoding: "test/a"
  end

  defmodule RecordingB do
    @moduledoc false
    use RecordingLeaf, encoding: "test/b"
  end

  defmodule Recording do
    @moduledoc false
    use Composite, converters: [RecordingA, RecordingB]
  end

  defmodule Encodingless do
    @moduledoc false
    def to_payload(_value), do: {:error, :nope}
    def from_payload(_payload), do: {:error, :nope}
  end

  defmodule WithEncodingless do
    @moduledoc false
    use Composite, converters: [Encodingless, Encoding.Json]
  end

  defmodule JsonThenErlangTerm do
    @moduledoc false
    use Composite, converters: [Encoding.Null, Encoding.Binary, Encoding.Json, ErlangTerm]
  end

  defmodule RecordingJson do
    @moduledoc false
    use RecordingLeaf, encoding: "json/plain"
  end

  defmodule ShadowedJson do
    @moduledoc false
    use Composite, converters: [RecordingJson, Encoding.Json]
  end

  describe "encoding" do
    test "the standard chain is byte-identical to the JSON converter it replaces" do
      values = [
        nil,
        "hello",
        "unicode: ✓",
        <<255, 0, 1>>,
        42,
        -1.5,
        true,
        false,
        [],
        [1, 2, 3],
        %{"nested" => [1, %{"deep" => true}]},
        %{"" => ""}
      ]

      for value <- values do
        assert Standard.to_payload(value) == JSON.to_payload(value),
               "standard chain diverged from JSON for #{inspect(value)}"
      end

      assert DataConverter.encode(Standard, values) == DataConverter.encode(JSON, values)
    end

    test "the first converter that claims the value wins" do
      assert {:ok, %Payload{metadata: %{"encoding" => "binary/null"}, data: <<>>}} =
               Standard.to_payload(nil)

      assert {:ok, %Payload{metadata: %{"encoding" => "binary/plain"}, data: <<0xFF>>}} =
               Standard.to_payload(<<0xFF>>)

      assert {:ok, %Payload{metadata: %{"encoding" => "json/plain"}, data: "\"ok\""}} =
               Standard.to_payload("ok")
    end

    test "ErlangTerm at the tail of a JSON-first chain never wins on encode" do
      assert {:ok, payload} = JsonThenErlangTerm.to_payload(%{"a" => 1})
      assert payload.metadata["encoding"] == "json/plain"

      assert {:ok, %Payload{metadata: %{"encoding" => "binary/null"}}} =
               JsonThenErlangTerm.to_payload(nil)

      assert {:ok, payload} = JsonThenErlangTerm.to_payload({:ok, :ready})
      assert payload.metadata["encoding"] == "binary/erlang-term"
    end

    test "when nothing claims the value every reason comes back" do
      chain = [Encoding.Null, Encoding.Binary, Encoding.Json]
      value = {:not, :json}

      assert {:error, {:no_converter_for_value, ^value, reasons}} =
               Composite.to_payload(chain, value)

      assert [
               {Encoding.Null, :not_nil},
               {Encoding.Binary, :not_a_binary},
               {Encoding.Json, {:json_encode_error, %Protocol.UndefinedError{}}}
             ] = reasons
    end

    test "Payload and RawValue pass through a Null-first chain untouched" do
      payload = %Payload{metadata: %{"encoding" => "custom/test"}, data: "bytes"}
      assert Standard.to_payload(payload) == {:ok, payload}

      raw = %RawValue{metadata: %{"encoding" => "custom/raw"}, data: "raw"}

      assert {:ok, %Payload{metadata: %{"encoding" => "custom/raw"}, data: "raw"}} =
               Standard.to_payload(raw)

      assert DataConverter.encode_one!(Standard, payload) == payload
    end
  end

  describe "decoding" do
    setup do
      Process.delete(:decoded_by)
      :ok
    end

    test "dispatches on encoding and calls no other leaf" do
      payload = %Payload{metadata: %{"encoding" => "test/b"}, data: <<>>}

      assert Recording.from_payload(payload) == {:ok, {:decoded_by, RecordingB}}
      assert RecordingLeaf.calls() == [RecordingB]
    end

    test "an encoding no member claims is an error, not a guess" do
      payload = %Payload{metadata: %{"encoding" => "binary/erlang-term"}, data: "junk"}

      assert Recording.from_payload(payload) ==
               {:error, {:unknown_payload_encoding, "binary/erlang-term"}}

      assert RecordingLeaf.calls() == []

      assert Recording.from_payload(%Payload{metadata: %{}, data: ""}) ==
               {:error, {:unknown_payload_encoding, nil}}
    end

    test "overlapping encodings go to the first member that claims them" do
      payload = %Payload{metadata: %{"encoding" => "json/plain"}, data: "\"x\""}

      assert ShadowedJson.from_payload(payload) == {:ok, {:decoded_by, RecordingJson}}

      assert ShadowedJson.encodings() == ["json/plain"]
    end

    test "a JSON-first chain still decodes ETF through its tail" do
      etf = %Payload{
        metadata: %{"encoding" => "binary/erlang-term"},
        data: :erlang.term_to_binary({:ok, :ready})
      }

      assert JsonThenErlangTerm.from_payload(etf) == {:ok, {:ok, :ready}}

      assert JsonThenErlangTerm.encodings() == [
               "binary/null",
               "binary/plain",
               "json/plain",
               "binary/erlang-term"
             ]
    end

    test "round-trips every standard encoding" do
      for value <- [nil, "hello", <<255, 0>>, 42, [1, %{"a" => true}]] do
        assert {:ok, payload} = Standard.to_payload(value)
        assert Standard.from_payload(payload) == {:ok, value}
      end
    end
  end

  describe "chain validation" do
    test "a member without encodings/0 raises rather than silently never matching" do
      assert_raise ArgumentError, ~r/Encodingless cannot be part of a data converter chain/, fn ->
        WithEncodingless.from_payload(%Payload{
          metadata: %{"encoding" => "json/plain"},
          data: "1"
        })
      end

      assert_raise ArgumentError, ~r/does not export encodings\/0/, fn ->
        WithEncodingless.encodings()
      end
    end
  end

  describe "StandardWithProtobufs" do
    setup do
      Application.put_env(:temporal_common, :protobuf_types, %{
        "temporal.api.common.v1.WorkflowType" => WorkflowType
      })

      on_exit(fn -> Application.delete_env(:temporal_common, :protobuf_types) end)
    end

    test "round-trips a registered protobuf message" do
      message = %WorkflowType{name: "MyWorkflow"}

      assert {:ok, payload} = StandardWithProtobufs.to_payload(message)
      assert payload.metadata["encoding"] == "binary/protobuf"
      assert payload.metadata["messageType"] == "temporal.api.common.v1.WorkflowType"
      assert StandardWithProtobufs.from_payload(payload) == {:ok, message}
    end

    test "round-trips plain JSON values alongside protobufs" do
      values = [nil, "hello", <<0xFF, 0x00>>, 7, %{"a" => [1, 2]}]
      payloads = DataConverter.encode(StandardWithProtobufs, values)

      assert Enum.map(payloads.payloads, & &1.metadata["encoding"]) == [
               "binary/null",
               "json/plain",
               "binary/plain",
               "json/plain",
               "json/plain"
             ]

      assert DataConverter.decode(StandardWithProtobufs, payloads) == values
    end

    test "claims the protobuf encodings ahead of the JSON leaf" do
      assert StandardWithProtobufs.encodings() == [
               "binary/null",
               "binary/plain",
               "binary/protobuf",
               "json/protobuf",
               "json/plain"
             ]

      assert StandardWithProtobufs.converters() == [
               Encoding.Null,
               Encoding.Binary,
               Protobuf,
               Encoding.Json
             ]
    end
  end

  describe "selection" do
    test "resolve/1 maps shorthands and passes modules through" do
      assert DataConverter.resolve(:standard) == Standard
      assert DataConverter.resolve(:standard_with_protobufs) == StandardWithProtobufs
      assert DataConverter.resolve(:erlang_term) == ErlangTerm
      assert DataConverter.resolve(:json) == JSON
      assert DataConverter.resolve(:protobuf) == Protobuf

      assert DataConverter.resolve(Standard) == Standard
      assert DataConverter.resolve(MyApp.NotEvenCompiled) == MyApp.NotEvenCompiled

      assert_raise ArgumentError, ~r/unknown data converter :nope/, fn ->
        DataConverter.resolve(:nope)
      end
    end

    test "default/0 honours application configuration" do
      Application.put_env(:temporal_common, :data_converter, :standard)
      on_exit(fn -> Application.delete_env(:temporal_common, :data_converter) end)

      assert DataConverter.default() == Standard
    end
  end

  describe "the SDK default" do
    test "is still ErlangTerm and encodes native terms" do
      refute Application.get_env(:temporal_common, :data_converter)
      assert DataConverter.default() == ErlangTerm
      assert DataConverter.Default.encodings() == ["binary/erlang-term"]

      %{payloads: [payload]} = Temporal.Common.Payloads.encode({:ok, :ready})
      assert payload.metadata["encoding"] == "binary/erlang-term"
    end
  end
end
