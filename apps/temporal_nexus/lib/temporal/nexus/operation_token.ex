defmodule Temporal.Nexus.OperationToken do
  @moduledoc """
  The typed, versioned token identifying an asynchronous Nexus operation.

  The token is the only state carried between a Nexus start and the later cancel or completion, so
  an opaque string means a handler cannot reliably recover what to act on. This gives it a defined
  shape, serialised as base64url-encoded JSON — the format other SDKs emit and parse, so an
  operation can cross an SDK boundary.

  ## Wire format

  The object carries `t` (type code), `ns` (Namespace), and `wid` (Workflow id), **in that order**,
  and deliberately omits the version field. Version 0 is implied by its absence; a token that
  carries a non-zero `v` comes from a future format whose fields may mean something else, and every
  SDK rejects it rather than guessing. Emitting `v` at all makes the token unreadable to the
  TypeScript and Go SDKs, which treat its presence as malformed.

  Key order matches the other SDKs so a token this SDK writes is byte-identical to theirs. Nothing
  depends on that — every reader parses JSON — but it makes cross-SDK fixtures exact rather than
  approximate.

  The token deliberately does **not** carry a run ID. A token pinned to a run cannot survive
  continue-as-new, and Workflow-backed operations must.
  """

  @version 0
  @types [:workflow_run]

  defstruct version: @version, type: :workflow_run, namespace: nil, workflow_id: nil

  @type t :: %__MODULE__{
          version: non_neg_integer(),
          type: :workflow_run,
          namespace: String.t() | nil,
          workflow_id: String.t() | nil
        }

  @doc "The token format version this SDK writes. Implied by omission on the wire."
  @spec version() :: non_neg_integer()
  def version, do: @version

  @doc "Builds a Workflow-run token."
  @spec workflow_run(String.t(), String.t()) :: t()
  def workflow_run(namespace, workflow_id),
    do: %__MODULE__{namespace: namespace, workflow_id: workflow_id}

  @doc """
  Serialises to the cross-SDK wire form.

  The `v` field is never emitted — see the module documentation.
  """
  @spec encode(t()) :: String.t()
  def encode(%__MODULE__{type: :workflow_run} = token) do
    [{"t", 1}, {"ns", token.namespace}, {"wid", token.workflow_id}]
    |> Jason.OrderedObject.new()
    |> Jason.encode!()
    |> Base.url_encode64(padding: false)
  end

  @doc """
  Parses a token.

  A token carrying a non-zero `v` is rejected rather than read on a best-effort basis: the fields
  may mean something different in that version, and acting on a misread token cancels the wrong
  Workflow. A missing `v` means version 0, which is what every SDK writes today.
  """
  @spec decode(String.t()) ::
          {:ok, t()} | {:error, :invalid_token | {:unsupported_token_version, term()}}
  def decode(encoded) when is_binary(encoded) and encoded != "" do
    with {:ok, json} <- Base.url_decode64(encoded, padding: false),
         {:ok, map} when is_map(map) <- Jason.decode(json) do
      decode_map(map)
    else
      _other -> {:error, :invalid_token}
    end
  end

  def decode(_other), do: {:error, :invalid_token}

  @doc "The operation types this version understands."
  @spec types() :: [atom()]
  def types, do: @types

  defp decode_map(map) do
    version = Map.get(map, "v", @version)
    type = if Map.get(map, "t") == 1, do: :workflow_run

    cond do
      not (is_integer(version) and version == @version) ->
        {:error, {:unsupported_token_version, version}}

      is_nil(type) ->
        {:error, :invalid_token}

      not is_binary(Map.get(map, "ns")) ->
        {:error, :invalid_token}

      type == :workflow_run and
          not (is_binary(Map.get(map, "wid")) and Map.get(map, "wid") != "") ->
        {:error, :invalid_token}

      true ->
        {:ok,
         %__MODULE__{
           version: version,
           type: type,
           namespace: Map.get(map, "ns"),
           workflow_id: Map.get(map, "wid")
         }}
    end
  end
end
