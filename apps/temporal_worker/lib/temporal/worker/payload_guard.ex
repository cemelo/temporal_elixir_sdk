defmodule Temporal.Worker.PayloadGuard do
  @moduledoc false
  # What a Worker does to the payloads of a request just before sending it: store the large ones
  # externally. Kept apart from the executors because the same step applies to Workflow Task
  # completions, query answers, and anything else that leaves the Worker carrying payloads.

  alias Temporal.Common.{ExternalStorage, PayloadVisitor}

  @storage_errors [
    ExternalStorage.DriverError,
    ExternalStorage.NotConfiguredError,
    ExternalStorage.ReferenceError,
    ExternalStorage.UnregisteredDriverError
  ]

  @doc "The exceptions external storage raises, for callers that turn them into a task failure."
  def storage_errors, do: @storage_errors

  @doc "Whether `reason` is an external storage failure."
  def storage_error?({:error, reason}), do: storage_error?(reason)
  def storage_error?(%module{}), do: module in @storage_errors
  def storage_error?(_reason), do: false

  @doc """
  Stores the large payloads inside `message` externally, in one batch per driver.

  Returns `message` unchanged when the connection has no external storage. Raises one of
  `storage_errors/0` when a driver fails.
  """
  def externalize(message, connection, store_context) do
    case Map.get(connection, :external_storage) do
      nil ->
        message

      storage ->
        payloads = message |> PayloadVisitor.reduce([], &[&1 | &2]) |> Enum.reverse()
        stored = ExternalStorage.store(storage, payloads, store_context)

        if stored == payloads do
          message
        else
          {message, []} =
            PayloadVisitor.map_reduce(message, stored, fn _payload, [next | rest] ->
              {next, rest}
            end)

          message
        end
    end
  end

  # -- size limits -----------------------------------------------------------

  @payloads_warn_size 512 * 1024

  @doc """
  The first payload-bearing field of `message` larger than the Namespace allows, if any.

  The server rejects a request carrying an oversized field, and for a Workflow Task that
  rejection is terminal for the task attempt in a way the Worker cannot see coming. Checking
  first lets the Worker fail the task itself with a cause that says why.

  Measured the way the server and the other SDKs measure: the serialized size of each `Payloads`
  field (or lone `Payload`, `Failure`, or message body) against the blob limit, and of each
  `Memo` against the memo limit. Headers and Search Attributes are not checked.

  Returns `:ok` when limits are unknown, `options` has `disable_payload_error_limit: true`, or
  nothing is over. Logs a warning for a field over #{div(@payloads_warn_size, 1024)} KiB either way.
  """
  @spec check_limits(term(), keyword()) :: :ok | {:error, Temporal.Failure.ApplicationError.t()}
  def check_limits(message, options) do
    info =
      case Keyword.fetch(options, :namespace_info) do
        {:ok, info} -> info
        :error -> options |> Keyword.get(:id) |> lookup()
      end

    enforce? = Keyword.get(options, :disable_payload_error_limit, false) != true

    limits = %{
      payloads: enforce? && info && info.blob_size_limit,
      memo: enforce? && info && info.memo_size_limit
    }

    case largest(message, %{}) do
      sizes when map_size(sizes) == 0 ->
        :ok

      sizes ->
        warn(sizes)

        Enum.find_value([:payloads, :memo], :ok, fn kind ->
          size = Map.get(sizes, kind, 0)
          limit = Map.get(limits, kind)

          if is_integer(limit) and size > limit do
            {:error, too_large(kind, size, limit)}
          end
        end)
    end
  end

  defp lookup(nil), do: nil
  defp lookup(id), do: Temporal.Worker.NamespaceInfo.get(id)

  @doc "Whether `reason` is the failure `check_limits/2` returns."
  def too_large?({:error, reason}), do: too_large?(reason)
  def too_large?(%Temporal.Failure.ApplicationError{type: "PayloadsTooLarge"}), do: true
  def too_large?(_reason), do: false

  defp too_large(kind, size, limit) do
    %Temporal.Failure.ApplicationError{
      message:
        "[TMPRL1103] Attempted to upload #{kind} with size that exceeded the error limit. " <>
          "(size: #{size} bytes, limit: #{limit} bytes)",
      type: "PayloadsTooLarge",
      non_retryable: false
    }
  end

  defp warn(%{payloads: size}) when size > @payloads_warn_size do
    require Logger

    Logger.warning(
      "[TMPRL1103] Attempted to upload payloads with size that exceeded the warning limit. " <>
        "(size: #{size} bytes, limit: #{@payloads_warn_size} bytes)"
    )
  end

  defp warn(_sizes), do: :ok

  # The size of the largest field of each kind.
  defp largest(%Temporal.Api.Common.V1.Payloads{} = payloads, sizes),
    do: bump(sizes, :payloads, encoded_size(payloads))

  defp largest(%Temporal.Api.Common.V1.Payload{} = payload, sizes),
    do: bump(sizes, :payloads, encoded_size(payload))

  defp largest(%Temporal.Api.Common.V1.Memo{} = memo, sizes),
    do: bump(sizes, :memo, encoded_size(memo))

  defp largest(%Temporal.Api.Failure.V1.Failure{} = failure, sizes),
    do: bump(sizes, :payloads, encoded_size(failure))

  defp largest(%Google.Protobuf.Any{value: value}, sizes),
    do: bump(sizes, :payloads, byte_size(value))

  defp largest(%Temporal.Api.Common.V1.Header{}, sizes), do: sizes
  defp largest(%Temporal.Api.Common.V1.SearchAttributes{}, sizes), do: sizes

  defp largest(%module{} = struct, sizes) do
    case Atom.to_string(module) do
      "Elixir.Temporal.Api." <> _rest ->
        struct |> Map.from_struct() |> Map.values() |> Enum.reduce(sizes, &largest/2)

      _other ->
        sizes
    end
  end

  defp largest(list, sizes) when is_list(list), do: Enum.reduce(list, sizes, &largest/2)

  defp largest(map, sizes) when is_map(map),
    do: map |> Map.values() |> Enum.reduce(sizes, &largest/2)

  defp largest({tag, value}, sizes) when is_atom(tag), do: largest(value, sizes)
  defp largest(_other, sizes), do: sizes

  defp bump(sizes, kind, size), do: Map.update(sizes, kind, size, &max(&1, size))

  defp encoded_size(%module{} = message), do: message |> module.encode() |> byte_size()
end
