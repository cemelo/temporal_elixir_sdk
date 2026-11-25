defmodule Temporal.Nexus.Completion do
  @moduledoc """
  What a Nexus handler receives when the server reports that an operation has completed.

  A standalone Nexus operation can be started with a completion callback naming another Nexus
  operation — see the `:completion_callbacks` option of `Temporal.Client.Nexus.start/6`. When the
  first operation finishes, the server invokes the second with one of these as its input.

    * `:result` — `{:ok, value}` if the source operation succeeded, or `{:error, failure}` with the
      decoded failure if it did not.
    * `:source_context` — whatever value was attached when the callback was registered, for the
      handler to recognise what completed.

  The server may deliver a completion more than once, so a handler acting on it must be
  idempotent. The feature is experimental upstream.
  """

  alias Temporal.Api.Notificationservice.V1.OnCompleteRequest
  alias Temporal.Client.Connection
  alias Temporal.Common.FailureConverter

  defstruct [:result, :source_context]

  @type t :: %__MODULE__{result: {:ok, term()} | {:error, term()}, source_context: term()}

  @message_type "temporal.api.notificationservice.v1.OnCompleteRequest"
  @system_key "__temporal_system_payload"

  @doc "Whether `payload` is a system envelope: a server message rather than a user value."
  @spec system_payload?(term()) :: boolean()
  def system_payload?(%{metadata: %{@system_key => "true"}}), do: true
  def system_payload?(_payload), do: false

  @doc """
  Decodes a system envelope the server sent as a Nexus operation's input.

  Returns `{:ok, completion}` for a completion notification, and `{:error, message_type}` for an
  envelope of a kind this SDK does not know, which the caller reports as a retryable failure
  rather than handing an undecoded server message to user code.
  """
  @spec decode(map(), Connection.t()) :: {:ok, t()} | {:error, String.t()}
  def decode(%{metadata: %{"messageType" => @message_type}, data: data}, connection) do
    request = OnCompleteRequest.decode(data)

    result =
      case request.result do
        {:success, payload} -> {:ok, Connection.decode_one(connection, payload)}
        {:failure, failure} -> {:error, FailureConverter.from_failure(failure, connection)}
        nil -> {:ok, nil}
      end

    source_context =
      case request.source_context do
        nil -> nil
        payload -> Connection.decode_one(connection, payload)
      end

    {:ok, %__MODULE__{result: result, source_context: source_context}}
  end

  def decode(%{metadata: metadata}, _connection),
    do: {:error, Map.get(metadata, "messageType", "")}
end
