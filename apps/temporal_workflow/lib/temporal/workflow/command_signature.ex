defmodule Temporal.Workflow.CommandSignature do
  @moduledoc false

  # Replay identity for a Workflow command, matching Temporal's `sdk-core`.
  #
  # Nondeterminism detection compares the **kind and order** of commands against history, plus the
  # identity fields the operation is addressed by. It deliberately does *not* compare options:
  # inputs, headers, timeouts, retry policies, priority, memo, Search Attributes, cron schedules,
  # Task Queues, and Build ID behaviour are all excluded.
  #
  # That is not an omission — comparing them causes false nondeterminism, which is strictly worse
  # than missing a change. A Workflow Task that fails this check fails forever, while Temporal's
  # recovery model assumes replay succeeds whenever the code has not changed. Options drift for
  # reasons that have nothing to do with Workflow code:
  #
  #   * The server resolves defaults before persisting (Activity retry policies, Child Workflow
  #     Workflow Task timeouts from cluster configuration) and those defaults change across server
  #     versions.
  #   * Payload bytes change whenever a Data Converter or payload codec changes, which is a
  #     supported operation on a running system.
  #   * Other SDKs set option defaults differently, so comparing them breaks cross-SDK replay.
  #
  # `sdk-core` compares exactly these fields, and gates even those behind
  # `CoreInternalFlags::IdAndTypeDeterminismChecks` so that histories written before the check
  # existed cannot retroactively fail:
  #
  #   | Machine        | Compared                          |
  #   | -------------- | --------------------------------- |
  #   | Activity       | `activity_id`, `activity_type`    |
  #   | Child Workflow | `workflow_id`, `workflow_type`    |
  #   | Local Activity | sequence, activity type           |
  #   | Timer          | `timer_id`                        |
  #   | Patch          | change id                         |
  #
  # Everything else it detects comes from a command having no matching event, or an event reaching
  # a state machine that cannot handle it.

  alias Temporal.Common.FailureConverter
  alias Temporal.Api.Update.V1

  @acceptance_type "temporal.api.update.v1.Acceptance"
  @rejection_type "temporal.api.update.v1.Rejection"
  @response_type "temporal.api.update.v1.Response"

  def command_attributes(%{attributes: {_field, attrs}}), do: attrs

  def activity(attrs), do: {:activity, string(attrs.activity_id), type_name(attrs.activity_type)}

  def timer(attrs), do: {:timer, string(attrs.timer_id)}

  def child(attrs),
    do: {:child_workflow, string(attrs.workflow_id), type_name(attrs.workflow_type)}

  def nexus(id, attrs),
    do: {:nexus, id, string(attrs.endpoint), string(attrs.service), string(attrs.operation)}

  @doc """
  Identity of an external Signal. The Signal name is part of how the operation is addressed.
  """
  def external_signal(id, attrs) do
    {:signal_external, id, string(workflow_execution(attrs).workflow_id),
     string(attrs.signal_name)}
  end

  @doc "Identity of an external cancellation request."
  def external_cancel(id, attrs),
    do: {:cancel_external, id, string(workflow_execution(attrs).workflow_id)}

  # These commands carry no identity of their own; only their position in the command stream
  # distinguishes them, which is exactly what `sdk-core` relies on.
  def memo(_attrs), do: {:upsert_memo}
  def search_attributes(_attrs), do: {:upsert_search_attributes}

  def protocol_message(message) do
    type_url = message.body.type_url

    cond do
      String.ends_with?(type_url, @acceptance_type) ->
        update_acceptance(message.protocol_instance_id)

      String.ends_with?(type_url, @rejection_type) ->
        update_rejection(message.protocol_instance_id)

      String.ends_with?(type_url, @response_type) ->
        update_completion(V1.Response.decode(message.body.value).meta.update_id)

      true ->
        raise ArgumentError, "unsupported Workflow Update protocol message type: #{type_url}"
    end
  end

  def update_acceptance(update_id), do: {:update_acceptance, string(update_id)}
  def update_rejection(update_id), do: {:update_rejection, string(update_id)}
  def update_completion(update_id), do: {:update_completion, string(update_id)}

  @doc """
  Decodes a persisted `Failure` for a replayed local Activity marker.

  Not part of command comparison — a replayed marker has to hand the recorded failure back to
  Workflow code.
  """
  def failure(_codec, nil), do: nil
  def failure(codec, failure), do: FailureConverter.from_failure(failure, codec)

  # The Signal command carries the target as `execution`, the persisted initiated event as
  # `workflow_execution`, and the cancellation command flattens it into `workflow_id`.
  defp workflow_execution(%{execution: %{} = execution}), do: execution
  defp workflow_execution(%{workflow_execution: %{} = execution}), do: execution

  defp workflow_execution(%{workflow_id: workflow_id}), do: %{workflow_id: workflow_id}

  defp workflow_execution(_attrs), do: %{workflow_id: ""}

  defp type_name(%{name: name}), do: string(name)
  defp type_name(_type), do: ""

  defp string(nil), do: ""
  defp string(value), do: to_string(value)
end
