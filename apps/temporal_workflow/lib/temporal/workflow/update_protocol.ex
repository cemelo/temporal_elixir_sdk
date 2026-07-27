defmodule Temporal.Workflow.UpdateProtocol do
  @moduledoc false

  alias Temporal.Common.FailureConverter
  alias Temporal.Workflow.Codec
  alias Temporal.Api.Protocol.V1.Message
  alias Temporal.Api.Update.V1

  @request_type "temporal.api.update.v1.Request"

  def incoming(messages) do
    messages
    |> Enum.flat_map(fn message ->
      if request?(message.body) do
        request = V1.Request.decode(message.body.value)
        sequencing_event_id = sequencing_event_id(message.sequencing_id)

        [
          %{
            status: :new,
            protocol_instance_id: message.protocol_instance_id,
            request_message_id: message.id,
            sequencing_event_id: sequencing_event_id,
            request: request
          }
        ]
      else
        []
      end
    end)
  end

  def acceptance(update) do
    body = %V1.Acceptance{
      accepted_request_message_id: update.request_message_id,
      accepted_request_sequencing_event_id: update.sequencing_event_id,
      accepted_request: update.request
    }

    message(update, "accept", body, "temporal.api.update.v1.Acceptance")
  end

  def rejection(update, error, codec, stacktrace \\ []) do
    body = %V1.Rejection{
      rejected_request_message_id: update.request_message_id,
      rejected_request_sequencing_event_id: update.sequencing_event_id,
      rejected_request: update.request,
      failure: FailureConverter.to_failure(error, stacktrace, codec)
    }

    message(update, "reject", body, "temporal.api.update.v1.Rejection")
  end

  def completion(update, {:ok, result}, %Codec{} = codec) do
    outcome = %V1.Outcome{value: {:success, Codec.encode(codec, [result])}}
    response(update, outcome)
  end

  def completion(update, {:error, error, stacktrace}, %Codec{} = codec) do
    failure = FailureConverter.to_failure(error, stacktrace, codec)
    response(update, %V1.Outcome{value: {:failure, failure}})
  end

  defp response(update, outcome) do
    request_meta = update.request.meta || %V1.Meta{}
    body = %V1.Response{meta: request_meta, outcome: outcome}
    message(update, "complete", body, "temporal.api.update.v1.Response")
  end

  defp message(update, suffix, body, type) do
    %Message{
      id: "#{update.protocol_instance_id}/#{suffix}",
      protocol_instance_id: update.protocol_instance_id,
      body: %Google.Protobuf.Any{
        type_url: "type.googleapis.com/#{type}",
        value: Protobuf.encode(body)
      }
    }
  end

  defp request?(%Google.Protobuf.Any{type_url: type_url}) do
    String.ends_with?(type_url, @request_type)
  end

  defp request?(_), do: false
  defp sequencing_event_id({:event_id, event_id}), do: event_id
  defp sequencing_event_id(_), do: 0
end
