defmodule Temporal.Client.UserMetadata do
  @moduledoc """
  Conversion for the `user_metadata` option every start path accepts.

  `user_metadata` is a `Temporal.Api.Sdk.V1.UserMetadata` **message** field holding two payloads:
  a one-line `summary` and a longer `details`, both of which the Web UI and `tctl` show beside the
  execution. Every start path used to assign the option straight into that field, so a caller who
  wrote the obvious thing —

      user_metadata: %{summary: "nightly reconciliation"}

  — hit protobuf-elixir's map coercion: the map became an *empty* `UserMetadata`, the request
  encoded with nothing in it, and there was no error at the call site or on the wire. The same
  class of failure as the Schedule memo that used to be assigned as a bare map.

  So this module accepts the friendly shape and converts it. An already-built `%UserMetadata{}`
  passes through untouched, which is what keeps a caller who assembled the message by hand — or who
  needs a field this shape does not model — working.

  ## Why the JSON converter

  `summary` and `details` are display text that the *server* renders; it holds no codec key, and an
  Erlang-term blob in a UI field helps nobody. `Temporal.Workflow.Command` made the same call for
  the same field on the Workflow side, and search attributes are always JSON for the same reason.
  """

  alias Temporal.Api.Sdk.V1.UserMetadata
  alias Temporal.Common.DataConverter

  @doc """
  Converts the `:user_metadata` option to a `UserMetadata` message.

  Accepts `nil`, an existing `%UserMetadata{}`, or a keyword list or map with `:summary` and/or
  `:details`. Anything else raises rather than silently encoding as an empty message.
  """
  @spec to_proto(nil | UserMetadata.t() | keyword() | map()) :: nil | UserMetadata.t()
  def to_proto(nil), do: nil
  def to_proto(%UserMetadata{} = metadata), do: metadata

  def to_proto(fields) when is_list(fields) or (is_map(fields) and not is_struct(fields)) do
    fields = if is_list(fields), do: Map.new(fields), else: fields
    summary = Map.get(fields, :summary)
    details = Map.get(fields, :details)

    case Map.keys(fields) -- [:summary, :details] do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              ":user_metadata accepts only :summary and :details, got: #{inspect(unknown)}"
    end

    if is_nil(summary) and is_nil(details) do
      nil
    else
      %UserMetadata{
        summary:
          if(is_nil(summary),
            do: nil,
            else: DataConverter.encode_one!(DataConverter.JSON, summary)
          ),
        details:
          if(is_nil(details),
            do: nil,
            else: DataConverter.encode_one!(DataConverter.JSON, details)
          )
      }
    end
  end

  def to_proto(other) do
    raise ArgumentError,
          ":user_metadata must be a %Temporal.Api.Sdk.V1.UserMetadata{} or a keyword list or map " <>
            "with :summary and/or :details, got: #{inspect(other)}"
  end

  @doc "Reverses `to_proto/1`, as `%{summary: term(), details: term()}`."
  @spec from_proto(nil | UserMetadata.t()) :: map()
  def from_proto(nil), do: %{summary: nil, details: nil}

  def from_proto(%UserMetadata{} = metadata) do
    %{
      summary:
        if(is_nil(metadata.summary),
          do: nil,
          else: DataConverter.decode_one!(DataConverter.JSON, metadata.summary)
        ),
      details:
        if(is_nil(metadata.details),
          do: nil,
          else: DataConverter.decode_one!(DataConverter.JSON, metadata.details)
        )
    }
  end
end
