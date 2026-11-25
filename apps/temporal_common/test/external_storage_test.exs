defmodule Temporal.Common.ExternalStorageTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{Payload, Payloads}
  alias Temporal.Common.{ConversionContext, ExternalStorage, SerializationContext}
  alias Temporal.Common.ExternalStorage.Driver.{FileSystem, Memory}

  alias Temporal.Common.ExternalStorage.{
    DriverError,
    NotConfiguredError,
    ReferenceError,
    UnregisteredDriverError
  }

  defmodule Failing do
    @moduledoc false
    @behaviour Temporal.Common.ExternalStorage.Driver

    @impl true
    def type, do: "test.failing"
    @impl true
    def store(_payloads, _context, _options), do: {:error, :bucket_unreachable}
    @impl true
    def retrieve(_claims, _context, _options), do: raise("boom")
  end

  defmodule Short do
    @moduledoc false
    @behaviour Temporal.Common.ExternalStorage.Driver

    @impl true
    def type, do: "test.short"
    @impl true
    def store(_payloads, _context, _options), do: {:ok, []}
    @impl true
    def retrieve(_claims, _context, _options), do: {:ok, []}
  end

  defp table, do: :"extstore_#{System.unique_integer([:positive])}"

  defp memory(options \\ []) do
    table = table()

    {ExternalStorage.new(
       [drivers: [{Memory, table: table}], payload_size_threshold: 64] ++ options
     ), table}
  end

  defp payload(size),
    do: %Payload{metadata: %{"encoding" => "binary/plain"}, data: :binary.copy("x", size)}

  describe "new/1" do
    test "needs a driver, unique names, and a selector for several drivers" do
      assert_raise ArgumentError, ~r/at least one driver/, fn ->
        ExternalStorage.new(drivers: [])
      end

      assert_raise ArgumentError, ~r/duplicate storage driver name/, fn ->
        ExternalStorage.new(drivers: [Memory, Memory], driver_selector: fn _, _ -> nil end)
      end

      assert_raise ArgumentError, ~r/:driver_selector is required/, fn ->
        ExternalStorage.new(drivers: [Memory, {Memory, name: "other"}])
      end
    end

    test "defaults the threshold to 256 KiB and names a driver after its type" do
      storage = ExternalStorage.new(drivers: [Memory])

      assert storage.payload_size_threshold == 256 * 1024
      assert [%{name: "local.memory"}] = storage.drivers
      assert ExternalStorage.driver_types(storage) == ["local.memory"]
      assert ExternalStorage.driver_types(nil) == []
    end
  end

  describe "store/3 and retrieve/2" do
    test "a payload below the threshold stays inline" do
      {storage, table} = memory()
      small = payload(8)

      assert ExternalStorage.store(storage, [small], nil) == [small]
      assert Memory.count(table: table) == 0
    end

    test "a payload at the threshold is replaced by a reference in the cross-SDK format" do
      {storage, _table} = memory()
      large = payload(200)

      assert [reference] = ExternalStorage.store(storage, [large], nil)

      assert reference.metadata == %{
               "encoding" => "json/protobuf",
               "messageType" => "temporal.api.sdk.v1.ExternalStorageReference"
             }

      assert %{"driverName" => "local.memory", "claimData" => %{"key" => key}} =
               Jason.decode!(reference.data)

      assert is_binary(key)
      assert [%{size_bytes: size}] = reference.external_payloads
      assert size == ExternalStorage.size(large)
      assert ExternalStorage.reference?(reference)
      refute ExternalStorage.reference?(large)

      assert ExternalStorage.retrieve(storage, [reference]) == [large]
    end

    test "order is preserved across a mix of inline and stored payloads" do
      {storage, _table} = memory()
      payloads = [payload(200), payload(4), payload(300)]

      stored = ExternalStorage.store(storage, payloads, nil)

      assert Enum.map(stored, &ExternalStorage.reference?/1) == [true, false, true]
      assert ExternalStorage.retrieve(storage, stored) == payloads
    end

    test "a reference is not stored a second time" do
      {storage, table} = memory(payload_size_threshold: 0)
      [reference] = ExternalStorage.store(storage, [payload(200)], nil)

      assert ExternalStorage.store(storage, [reference], nil) == [reference]
      assert Memory.count(table: table) == 1
    end

    test "a reference written with snake_case keys by another SDK still resolves" do
      {storage, _table} = memory()
      large = payload(200)
      [reference] = ExternalStorage.store(storage, [large], nil)
      %{"driverName" => name, "claimData" => claim} = Jason.decode!(reference.data)

      foreign = %{
        reference
        | data: Jason.encode!(%{driver_name: name, claim_data: claim, extra: 1})
      }

      assert ExternalStorage.retrieve(storage, [foreign]) == [large]
    end

    test "the selector picks the driver, and nil keeps the payload inline" do
      first = table()
      second = table()

      storage =
        ExternalStorage.new(
          drivers: [{Memory, table: first, name: "a"}, {Memory, table: second, name: "b"}],
          payload_size_threshold: 0,
          driver_selector: fn context, payload ->
            cond do
              byte_size(payload.data) < 10 -> nil
              context.kind == :workflow -> "a"
              true -> "b"
            end
          end
        )

      workflow = SerializationContext.new(namespace: "ns", workflow_id: "wf-1")
      activity = SerializationContext.new(namespace: "ns", activity_id: "act-1")

      assert [inline] = ExternalStorage.store(storage, [payload(4)], workflow)
      refute ExternalStorage.reference?(inline)

      [in_a] = ExternalStorage.store(storage, [payload(50)], workflow)
      [in_b] = ExternalStorage.store(storage, [payload(60)], activity)

      assert Jason.decode!(in_a.data)["driverName"] == "a"
      assert Jason.decode!(in_b.data)["driverName"] == "b"
      assert Memory.count(table: first) == 1
      assert Memory.count(table: second) == 1
    end
  end

  describe "failures" do
    test "a reference read with no storage configured is named, not handed to user code" do
      {storage, _table} = memory()
      [reference] = ExternalStorage.store(storage, [payload(200)], nil)

      assert_raise NotConfiguredError, ~r/TMPRL1105/, fn ->
        ExternalStorage.retrieve(nil, [reference])
      end
    end

    test "a reference naming an unregistered driver" do
      {storage, _table} = memory()
      [reference] = ExternalStorage.store(storage, [payload(200)], nil)
      other = ExternalStorage.new(drivers: [{Memory, name: "elsewhere"}])

      assert_raise UnregisteredDriverError,
                   ~r/no driver registered with name "local.memory"/,
                   fn ->
                     ExternalStorage.retrieve(other, [reference])
                   end
    end

    test "a driver error or exception is wrapped with the driver's name" do
      storage = ExternalStorage.new(drivers: [Failing], payload_size_threshold: 0)

      error =
        assert_raise DriverError, ~r/"test.failing" failed to store/, fn ->
          ExternalStorage.store(storage, [payload(10)], nil)
        end

      assert error.reason == :bucket_unreachable

      reference = %Payload{
        metadata: %{
          "encoding" => "json/protobuf",
          "messageType" => "temporal.api.sdk.v1.ExternalStorageReference"
        },
        data: ~s({"driverName":"test.failing","claimData":{}})
      }

      assert_raise DriverError, ~r/failed to retrieve payloads: boom/, fn ->
        ExternalStorage.retrieve(storage, [reference])
      end
    end

    test "a driver that answers with the wrong number of items" do
      storage = ExternalStorage.new(drivers: [Short], payload_size_threshold: 0)

      assert_raise ReferenceError, ~r/returned 0 items for 1 payloads/, fn ->
        ExternalStorage.store(storage, [payload(10)], nil)
      end
    end

    test "a malformed reference" do
      {storage, _table} = memory()

      malformed = %Payload{
        metadata: %{
          "encoding" => "json/protobuf",
          "messageType" => "temporal.api.sdk.v1.ExternalStorageReference"
        },
        data: ~s({"driverName":""})
      }

      assert_raise ReferenceError, fn -> ExternalStorage.retrieve(storage, [malformed]) end
    end
  end

  describe "the conversion pipeline" do
    test "stores after the codec and retrieves before it" do
      {storage, _table} = memory()

      context = %{
        data_converter: Temporal.Common.DataConverter.Default,
        payload_codecs: [Temporal.Common.PayloadCodec.Zlib],
        external_storage: storage
      }

      # Random bytes do not compress, so the codec's output stays above the threshold.
      value = :crypto.strong_rand_bytes(4_096)

      %Payloads{payloads: [reference]} = encoded = ConversionContext.encode(context, [value])

      assert ExternalStorage.reference?(reference)
      # What was stored is the codec's output, so the stored bytes are protected by it too.
      assert [stored] = ExternalStorage.retrieve(storage, [reference])
      assert stored.metadata["encoding"] == "binary/zlib"

      assert ConversionContext.decode(context, encoded) == [value]
    end

    test "a context without storage refuses a reference" do
      {storage, _table} = memory()
      context = %{data_converter: Temporal.Common.DataConverter.Default, payload_codecs: []}

      stored =
        ConversionContext.encode(Map.put(context, :external_storage, storage), [payload_value()])

      assert_raise NotConfiguredError, fn -> ConversionContext.decode(context, stored) end
    end
  end

  describe "the file system driver" do
    @describetag :tmp_dir

    test "round-trips, content-addresses, and lays objects out by execution", %{tmp_dir: dir} do
      storage =
        ExternalStorage.new(drivers: [{FileSystem, directory: dir}], payload_size_threshold: 0)

      context = SerializationContext.new(namespace: "ns", workflow_id: "wf/1")
      large = payload(500)

      [reference] = ExternalStorage.store(storage, [large], context)
      [again] = ExternalStorage.store(storage, [large], context)

      assert reference == again
      claim = Jason.decode!(reference.data)["claimData"]
      assert claim["hash_algorithm"] == "sha256"
      assert claim["key"] =~ ~r|^ns/ns/workflow/wf%2F1/sha256/[0-9a-f]{64}$|
      assert File.exists?(Path.join(dir, claim["key"]))

      assert ExternalStorage.retrieve(storage, [reference]) == [large]
    end

    test "detects a corrupted object and refuses a key outside the directory", %{tmp_dir: dir} do
      options = [directory: dir]
      {:ok, [claim]} = FileSystem.store([payload(100)], %{namespace: "ns"}, options)

      File.write!(Path.join(dir, claim["key"]), "tampered")
      assert {:error, {:hash_mismatch, _}} = FileSystem.retrieve([claim], %{}, options)

      assert {:error, {:invalid_key, _}} =
               FileSystem.retrieve([%{"key" => "../../etc/passwd"}], %{}, options)
    end
  end

  defp payload_value, do: :crypto.strong_rand_bytes(1_000)
end
