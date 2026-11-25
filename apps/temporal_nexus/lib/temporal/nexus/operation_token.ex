defmodule Temporal.Nexus.OperationToken do
  @moduledoc """
  The typed, versioned token identifying an asynchronous Nexus operation.

  The token is the only state carried between a Nexus start and the later cancel or completion, so
  an opaque string means a handler cannot reliably recover what to act on. This gives it a defined
  shape, serialised as base64url-encoded JSON — the format other SDKs emit and parse, so an
  operation can cross an SDK boundary.

  ## Wire format

  A Workflow-run token carries `t` (type code 1), `ns` (Namespace), and `wid` (Workflow id), **in
  that order**. A standalone-Activity token is `t` 2 with `aid` and `rid`; a Workflow-Update token
  is `t` 3 with `wid`, `rid` (omitted when unknown) and `uid`. Every form deliberately omits the
  version field. Version 0 is implied by its absence; a token that
  carries a non-zero `v` comes from a future format whose fields may mean something else, and every
  SDK rejects it rather than guessing. Emitting `v` at all makes the token unreadable to the
  TypeScript and Go SDKs, which treat its presence as malformed.

  Key order matches the other SDKs so a token this SDK writes is byte-identical to theirs. Nothing
  depends on that — every reader parses JSON — but it makes cross-SDK fixtures exact rather than
  approximate.

  A Workflow-run token deliberately does **not** carry a run ID. A token pinned to a run cannot
  survive continue-as-new, and Workflow-backed operations must. An Update belongs to one run, so
  its token does carry the run it was accepted on.
  """

  @version 0
  @types [:workflow_run, :activity, :workflow_update]
  @codes %{workflow_run: 1, activity: 2, workflow_update: 3}

  defstruct version: @version,
            type: :workflow_run,
            namespace: nil,
            workflow_id: nil,
            run_id: nil,
            activity_id: nil,
            update_id: nil

  @type t :: %__MODULE__{
          version: non_neg_integer(),
          type: :workflow_run | :activity | :workflow_update,
          namespace: String.t() | nil,
          workflow_id: String.t() | nil,
          run_id: String.t() | nil,
          activity_id: String.t() | nil,
          update_id: String.t() | nil
        }

  @doc "The token format version this SDK writes. Implied by omission on the wire."
  @spec version() :: non_neg_integer()
  def version, do: @version

  @doc "Builds a Workflow-run token."
  @spec workflow_run(String.t(), String.t()) :: t()
  def workflow_run(namespace, workflow_id),
    do: %__MODULE__{namespace: namespace, workflow_id: workflow_id}

  @doc """
  Builds a token for an operation backed by a standalone Activity.

  Unlike a Workflow-run token it carries the run id: a standalone Activity does not continue as
  new, and the id alone can be reused by a later execution.
  """
  @spec activity(String.t(), String.t(), String.t() | nil) :: t()
  def activity(namespace, activity_id, run_id \\ nil),
    do: %__MODULE__{
      type: :activity,
      namespace: namespace,
      activity_id: activity_id,
      run_id: presence(run_id)
    }

  @doc """
  Builds a token for an operation backed by a Workflow Update.

  `run_id` is left out of the token when it is not known, which addresses the Workflow's latest
  run.
  """
  @spec workflow_update(String.t(), String.t(), String.t() | nil, String.t()) :: t()
  def workflow_update(namespace, workflow_id, run_id, update_id),
    do: %__MODULE__{
      type: :workflow_update,
      namespace: namespace,
      workflow_id: workflow_id,
      run_id: presence(run_id),
      update_id: update_id
    }

  defp presence(value) when value in [nil, ""], do: nil
  defp presence(value), do: value

  @doc """
  Serialises to the cross-SDK wire form.

  The `v` field is never emitted — see the module documentation.
  """
  @spec encode(t()) :: String.t()
  def encode(%__MODULE__{} = token) do
    token
    |> fields()
    |> Jason.OrderedObject.new()
    |> Jason.encode!()
    |> Base.url_encode64(padding: false)
  end

  defp fields(%__MODULE__{type: :workflow_run} = token),
    do: [{"t", 1}, {"ns", token.namespace}, {"wid", token.workflow_id}]

  defp fields(%__MODULE__{type: :activity} = token),
    do: [{"t", 2}, {"ns", token.namespace}, {"aid", token.activity_id}] ++ run(token)

  defp fields(%__MODULE__{type: :workflow_update} = token),
    do:
      [{"t", 3}, {"ns", token.namespace}, {"wid", token.workflow_id}] ++
        run(token) ++ [{"uid", token.update_id}]

  # An absent run id is omitted rather than written as an empty string, as the other SDKs do.
  defp run(%__MODULE__{run_id: nil}), do: []
  defp run(%__MODULE__{run_id: run_id}), do: [{"rid", run_id}]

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
    type = Enum.find_value(@codes, fn {type, code} -> if Map.get(map, "t") == code, do: type end)

    cond do
      not (is_integer(version) and version == @version) ->
        {:error, {:unsupported_token_version, version}}

      is_nil(type) ->
        {:error, :invalid_token}

      not is_binary(Map.get(map, "ns")) ->
        {:error, :invalid_token}

      not Enum.all?(required(type), &filled?(map, &1)) ->
        {:error, :invalid_token}

      not (is_nil(Map.get(map, "rid")) or is_binary(Map.get(map, "rid"))) ->
        {:error, :invalid_token}

      true ->
        {:ok,
         %__MODULE__{
           version: version,
           type: type,
           namespace: Map.get(map, "ns"),
           workflow_id: Map.get(map, "wid"),
           run_id: presence(Map.get(map, "rid")),
           activity_id: Map.get(map, "aid"),
           update_id: Map.get(map, "uid")
         }}
    end
  end

  defp required(:workflow_run), do: ["wid"]
  defp required(:activity), do: ["aid"]
  defp required(:workflow_update), do: ["wid", "uid"]

  defp filled?(map, key), do: is_binary(Map.get(map, key)) and Map.get(map, key) != ""
end
