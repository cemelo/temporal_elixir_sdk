defmodule Temporal.Common.ExternalStorage do
  @moduledoc """
  Stores large payloads outside Event History, leaving a small reference in their place.

  Temporal limits the size of a single payload and of a whole Workflow Task completion. External
  storage lifts that limit for payloads that are legitimately large: a payload at or above
  `:payload_size_threshold` is handed to a storage driver, and what travels to the server is a
  reference naming the driver and the driver's claim on the stored object. Reading reverses it.
  The feature is experimental upstream.

      storage =
        Temporal.Common.ExternalStorage.new(
          drivers: [{Temporal.Common.ExternalStorage.Driver.FileSystem, directory: "/var/payloads"}]
        )

      Temporal.Client.connect(external_storage: storage)

  Configure the same storage on every client and Worker that reads the affected Workflows. A
  process that meets a reference without storage configured raises
  `Temporal.Common.ExternalStorage.NotConfiguredError` rather than handing user code a reference
  in place of its value.

  ## Options

    * `:drivers` — a non-empty list of `module` or `{module, options}`; see
      `Temporal.Common.ExternalStorage.Driver`. Each driver's name must be unique, because the name
      is what a reference records.
    * `:driver_selector` — `fn store_context, payload -> driver_name | nil end`, choosing the
      driver for a payload, or `nil` to keep it inline. Required with more than one driver;
      defaults to the only driver otherwise.
    * `:payload_size_threshold` — bytes, default 256 KiB, measured on the serialized payload.
      Smaller payloads are left inline. `0` stores every payload.

  ## Where it sits

  Storing happens after the payload codec chain has encoded a payload, and retrieving before the
  chain decodes it, so the stored object is the codec's output: an encryption codec protects the
  stored bytes too, and the reference itself is never encoded.

  Search Attributes are never stored externally, because the server has to index their values.
  This SDK also leaves headers inline.

  ## Wire format

  A reference is a `json/protobuf` payload of `temporal.api.sdk.v1.ExternalStorageReference`
  carrying `driverName` and `claimData`, with the original payload's size recorded in the
  payload's `external_payloads`. That is the format the other Temporal SDKs write, so a payload
  stored by one SDK can be retrieved by another that has a driver registered under the same name.
  """

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.SerializationContext

  alias Temporal.Common.ExternalStorage.{
    DriverError,
    NotConfiguredError,
    ReferenceError,
    UnregisteredDriverError
  }

  @default_threshold 256 * 1024
  @encoding "json/protobuf"
  @message_type "temporal.api.sdk.v1.ExternalStorageReference"

  defmodule Entry do
    @moduledoc false
    @enforce_keys [:module, :name, :options]
    defstruct [:module, :name, :options]
  end

  @enforce_keys [:drivers]
  defstruct drivers: [], driver_selector: nil, payload_size_threshold: @default_threshold

  @type t :: %__MODULE__{}

  @typedoc """
  What a payload being stored belongs to, as far as the SDK knows at that point.

  `:kind` is `:workflow`, `:activity`, or `nil` when the payload is not tied to an execution.
  Drivers use it to lay out stored objects; every field other than `:namespace` may be `nil`.
  """
  @type store_context :: %{
          kind: :workflow | :activity | nil,
          namespace: String.t() | nil,
          id: String.t() | nil,
          run_id: String.t() | nil,
          type: String.t() | nil
        }

  @doc "Builds a storage configuration. Raises `ArgumentError` on an invalid one."
  @spec new(keyword()) :: t()
  def new(options) do
    drivers = options |> Keyword.get(:drivers, []) |> Enum.map(&entry/1)
    selector = Keyword.get(options, :driver_selector)
    threshold = Keyword.get(options, :payload_size_threshold, @default_threshold)

    if drivers == [], do: raise(ArgumentError, "external storage needs at least one driver")

    case drivers |> Enum.map(& &1.name) |> Enum.frequencies() |> Enum.find(&(elem(&1, 1) > 1)) do
      {name, _count} -> raise ArgumentError, "duplicate storage driver name: #{inspect(name)}"
      nil -> :ok
    end

    if length(drivers) > 1 and is_nil(selector) do
      raise ArgumentError, ":driver_selector is required when more than one driver is registered"
    end

    unless is_nil(selector) or is_function(selector, 2) do
      raise ArgumentError, ":driver_selector must be a function of (store_context, payload)"
    end

    unless is_integer(threshold) and threshold >= 0 do
      raise ArgumentError,
            ":payload_size_threshold must be a non-negative integer, got: #{inspect(threshold)}"
    end

    %__MODULE__{drivers: drivers, driver_selector: selector, payload_size_threshold: threshold}
  end

  defp entry(module) when is_atom(module), do: entry({module, []})

  defp entry({module, options}) when is_atom(module) and is_list(options) do
    Code.ensure_loaded(module)
    name = Keyword.get_lazy(options, :name, fn -> module.type() end)

    unless is_binary(name) and name != "" do
      raise ArgumentError, "storage driver name must be a non-empty string, got: #{inspect(name)}"
    end

    %Entry{module: module, name: name, options: options}
  end

  defp entry(other) do
    raise ArgumentError,
          "a storage driver is a module or {module, options}, got: #{inspect(other)}"
  end

  @doc """
  The distinct driver types in use, as reported in Worker heartbeats.
  """
  @spec driver_types(nil | t()) :: [String.t()]
  def driver_types(nil), do: []

  def driver_types(%__MODULE__{drivers: drivers}),
    do: drivers |> Enum.map(& &1.module.type()) |> Enum.uniq()

  @doc "Whether `payload` is a reference to an externally stored payload."
  @spec reference?(term()) :: boolean()
  def reference?(%Payload{metadata: %{"encoding" => @encoding, "messageType" => @message_type}}),
    do: true

  def reference?(_payload), do: false

  @doc """
  The storage a conversion context carries, or `nil`.
  """
  @spec from_context(term()) :: nil | t()
  def from_context(%{external_storage: %__MODULE__{} = storage}), do: storage
  def from_context(_context), do: nil

  @doc """
  Replaces each payload at or above the threshold with a reference, storing the original.

  Called with payloads the codec chain has already encoded. A `nil` storage returns the payloads
  unchanged. Raises `Temporal.Common.ExternalStorage.DriverError` when a driver fails.
  """
  @spec store(nil | t(), [Payload.t()], SerializationContext.t() | store_context() | nil) ::
          [Payload.t()]
  def store(nil, payloads, _context), do: payloads

  def store(%__MODULE__{} = storage, payloads, context) do
    context = store_context(context)

    selected =
      payloads
      |> Enum.with_index()
      |> Enum.flat_map(fn {payload, index} ->
        size = size(payload)

        with true <- storable?(payload) and size >= storage.payload_size_threshold,
             %Entry{} = driver <- select(storage, context, payload) do
          [{index, payload, size, driver}]
        else
          _inline -> []
        end
      end)

    replacements =
      selected
      |> Enum.group_by(fn {_index, _payload, _size, driver} -> driver.name end)
      |> Enum.flat_map(fn {_name, [{_index, _payload, _size, driver} | _] = group} ->
        originals = Enum.map(group, &elem(&1, 1))
        claims = run(driver, :store, [originals, context, driver.options], length(originals))

        Enum.zip_with(group, claims, fn {index, _payload, size, _driver}, claim ->
          {index, reference(driver.name, claim, size)}
        end)
      end)
      |> Map.new()

    payloads
    |> Enum.with_index()
    |> Enum.map(fn {payload, index} -> Map.get(replacements, index, payload) end)
  end

  @doc """
  Replaces each reference with the payload it names.

  Called before the codec chain decodes. Payloads that are not references pass through. Raises
  `NotConfiguredError` when a reference is found and `storage` is `nil`, `UnregisteredDriverError`
  when the reference names a driver that is not registered, and `DriverError` when a driver fails.
  """
  @spec retrieve(nil | t(), [Payload.t()]) :: [Payload.t()]
  def retrieve(storage, payloads) do
    if Enum.any?(payloads, &reference?/1) do
      do_retrieve(storage, payloads)
    else
      payloads
    end
  end

  defp do_retrieve(nil, _payloads), do: raise(NotConfiguredError)

  defp do_retrieve(%__MODULE__{} = storage, payloads) do
    indexed = Enum.with_index(payloads)

    retrieved =
      indexed
      |> Enum.filter(fn {payload, _index} -> reference?(payload) end)
      |> Enum.map(fn {payload, index} -> {index, parse_reference(payload)} end)
      |> Enum.group_by(fn {_index, {driver_name, _claim}} -> driver_name end)
      |> Enum.flat_map(fn {driver_name, group} ->
        driver =
          Enum.find(storage.drivers, &(&1.name == driver_name)) ||
            raise UnregisteredDriverError, driver_name: driver_name

        claims = Enum.map(group, fn {_index, {_name, claim}} -> claim end)
        context = %{namespace: nil}
        originals = run(driver, :retrieve, [claims, context, driver.options], length(claims))

        Enum.zip_with(group, originals, fn {index, _reference}, original -> {index, original} end)
      end)
      |> Map.new()

    Enum.map(indexed, fn {payload, index} -> Map.get(retrieved, index, payload) end)
  end

  defp run(driver, operation, arguments, expected) do
    result =
      try do
        apply(driver.module, operation, arguments)
      rescue
        error ->
          reraise DriverError,
                  [driver_name: driver.name, operation: operation, reason: error],
                  __STACKTRACE__
      end

    case result do
      {:ok, items} when is_list(items) and length(items) == expected ->
        items

      {:ok, items} when is_list(items) ->
        raise ReferenceError,
          message:
            "driver #{inspect(driver.name)} returned #{length(items)} items for #{expected} " <>
              "payloads on #{operation}"

      {:error, reason} ->
        raise DriverError, driver_name: driver.name, operation: operation, reason: reason

      other ->
        raise DriverError, driver_name: driver.name, operation: operation, reason: other
    end
  end

  defp select(%__MODULE__{driver_selector: nil, drivers: [driver]}, _context, _payload),
    do: driver

  defp select(%__MODULE__{driver_selector: selector} = storage, context, payload) do
    case selector.(context, payload) do
      nil ->
        nil

      name ->
        Enum.find(storage.drivers, &(&1.name == name)) ||
          raise UnregisteredDriverError,
            driver_name: name,
            message:
              "driver #{inspect(name)} returned by :driver_selector is not registered in " <>
                "the external storage's drivers"
    end
  end

  # A reference is never stored again: a payload that passes through two pipelines — written by
  # a client, forwarded by a Workflow — must still resolve in one retrieval.
  #
  # Nor is a system Nexus envelope: the server reads that payload itself.
  defp storable?(%Payload{metadata: %{"__temporal_system_payload" => "true"}}), do: false
  defp storable?(%Payload{} = payload), do: not reference?(payload)
  defp storable?(_other), do: false

  @doc "The serialized size of a payload in bytes, which is what the threshold is compared to."
  @spec size(Payload.t()) :: non_neg_integer()
  def size(%Payload{} = payload), do: payload |> Payload.encode() |> byte_size()

  defp reference(driver_name, claim, size) when is_map(claim) do
    claim = Map.new(claim, fn {key, value} -> {to_string(key), to_string(value)} end)

    data =
      [{"driverName", driver_name}, {"claimData", claim}]
      |> Jason.OrderedObject.new()
      |> Jason.encode!()

    %Payload{
      metadata: %{"encoding" => @encoding, "messageType" => @message_type},
      data: data,
      external_payloads: [%Payload.ExternalPayloadDetails{size_bytes: size}]
    }
  end

  defp reference(driver_name, claim, _size) do
    raise ReferenceError,
      message:
        "driver #{inspect(driver_name)} returned a claim that is not a map: #{inspect(claim)}"
  end

  defp parse_reference(%Payload{data: data}) do
    with {:ok, %{} = json} <- Jason.decode(data),
         name when is_binary(name) and name != "" <-
           Map.get(json, "driverName") || Map.get(json, "driver_name"),
         %{} = claim <- Map.get(json, "claimData") || Map.get(json, "claim_data") || %{} do
      {name, claim}
    else
      _malformed ->
        raise ReferenceError, message: "failed to decode external storage reference"
    end
  end

  @doc false
  def store_context(%SerializationContext{} = context) do
    cond do
      present?(context.workflow_id) ->
        %{
          kind: :workflow,
          namespace: context.namespace,
          id: context.workflow_id,
          run_id: context.run_id,
          type: context.workflow_type
        }

      present?(context.activity_id) ->
        %{
          kind: :activity,
          namespace: context.namespace,
          id: context.activity_id,
          run_id: context.run_id,
          type: context.activity_type
        }

      true ->
        %{kind: nil, namespace: context.namespace, id: nil, run_id: nil, type: nil}
    end
  end

  def store_context(%{kind: _kind} = context), do: context
  def store_context(_other), do: %{kind: nil, namespace: nil, id: nil, run_id: nil, type: nil}

  defp present?(value), do: is_binary(value) and value != ""
end
