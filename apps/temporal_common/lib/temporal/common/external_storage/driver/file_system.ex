defmodule Temporal.Common.ExternalStorage.Driver.FileSystem do
  @moduledoc """
  Stores payloads as files under a directory.

  Suited to development, tests, and deployments where every client and Worker mounts the same
  volume. Objects are content-addressed by SHA-256, so storing the same payload twice writes one
  file, and the hash is checked when the payload is read back.

  Options:

    * `:directory` — required. Created if missing.
    * `:name` — the driver name written into references, default `"local.filesystem"`.

  Each object holds the serialized `temporal.api.common.v1.Payload`. The claim carries `key`
  (the path relative to the directory), `hash_algorithm` and `hash_value`.
  """

  @behaviour Temporal.Common.ExternalStorage.Driver

  alias Temporal.Api.Common.V1.Payload

  @impl true
  def type, do: "local.filesystem"

  @impl true
  def store(payloads, context, options) do
    directory = Keyword.fetch!(options, :directory)

    claims =
      Enum.map(payloads, fn payload ->
        bytes = Payload.encode(payload)
        hash = :sha256 |> :crypto.hash(bytes) |> Base.encode16(case: :lower)
        key = Path.join(prefix(context) ++ ["sha256", hash])
        path = Path.join(directory, key)

        unless File.exists?(path) do
          File.mkdir_p!(Path.dirname(path))
          # Written to a sibling and renamed, so a reader never observes a partial object.
          temporary = path <> ".#{System.unique_integer([:positive])}.tmp"
          File.write!(temporary, bytes)
          File.rename!(temporary, path)
        end

        %{"key" => key, "hash_algorithm" => "sha256", "hash_value" => hash}
      end)

    {:ok, claims}
  rescue
    error in [File.Error] -> {:error, error}
  end

  @impl true
  def retrieve(claims, _context, options) do
    directory = Keyword.fetch!(options, :directory)

    Enum.reduce_while(claims, {:ok, []}, fn claim, {:ok, payloads} ->
      with {:ok, key} <- safe_key(claim),
           {:ok, bytes} <- File.read(Path.join(directory, key)),
           :ok <- verify(claim, bytes) do
        {:cont, {:ok, [Payload.decode(bytes) | payloads]}}
      else
        {:error, reason} -> {:halt, {:error, {reason, claim}}}
      end
    end)
    |> case do
      {:ok, payloads} -> {:ok, Enum.reverse(payloads)}
      error -> error
    end
  end

  defp prefix(%{namespace: namespace, kind: kind, id: id}) when kind in [:workflow, :activity],
    do: ["ns", segment(namespace), Atom.to_string(kind), segment(id)]

  defp prefix(%{namespace: namespace}), do: ["ns", segment(namespace)]
  defp prefix(_context), do: ["ns", "null"]

  defp segment(nil), do: "null"
  defp segment(""), do: "null"
  defp segment(value), do: URI.encode(to_string(value), &URI.char_unreserved?/1)

  # A claim comes off the wire, so its key is not trusted to stay inside the directory.
  defp safe_key(%{"key" => key}) when is_binary(key) do
    if Path.type(key) == :relative and ".." not in Path.split(key),
      do: {:ok, key},
      else: {:error, :invalid_key}
  end

  defp safe_key(_claim), do: {:error, :missing_key}

  defp verify(%{"hash_algorithm" => "sha256", "hash_value" => expected}, bytes) do
    actual = :sha256 |> :crypto.hash(bytes) |> Base.encode16(case: :lower)
    if actual == String.downcase(expected), do: :ok, else: {:error, :hash_mismatch}
  end

  defp verify(_claim, _bytes), do: :ok
end
