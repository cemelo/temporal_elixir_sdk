defmodule Temporal.Client.AsyncActivity do
  @moduledoc """
  Completes or heartbeats Activities outside a Worker process.

  Two addressing modes. A task token identifies one Activity attempt exactly and is what an
  Activity hands to whatever finishes it asynchronously. The `*_by_id` variants address an
  Activity by id instead, for callers that never saw the token:

      AsyncActivity.complete_by_id(client, "activity-id", result, workflow_id: "wf-1")

      AsyncActivity.complete_by_id(client, "activity-id", result)

  `workflow_id` is optional because a Standalone Activity has no Workflow. Passing one narrows the
  lookup; omitting it addresses the Activity by its own id.

  ## Serialization context

  Every payload converted here is scoped to the Activity it belongs to, so a codec can select a key
  per Workflow or Activity rather than only per Namespace — the same fields
  `Temporal.Activity.Executor` builds Worker side.

  The `*_by_id` calls derive that context from the ids they were given. The task-token calls cannot:
  a task token is an opaque server-internal blob with no SDK-side proto, so decoding it would mean
  guessing at a message the server is free to change. They take the fields explicitly instead:

      AsyncActivity.complete(client, token, result,
        serialization_context: [workflow_id: "wf-1", activity_id: "act-1"]
      )

  Without it a task-token call is scoped to the Namespace alone, exactly as before.
  """

  alias Temporal.Client.{Connection, Error, Service}
  alias Temporal.Common.FailureConverter
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  @spec new(Connection.t()) :: t()
  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @spec complete(t(), binary(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def complete(client, task_token, result, options \\ []) when is_binary(task_token) do
    request = %WS.RespondActivityTaskCompletedRequest{
      task_token: task_token,
      result: Connection.encode(token_scoped(client, options), [result]),
      identity: client.connection.identity,
      namespace: namespace(client, options)
    }

    rpc(client, :respond_activity_task_completed, request, options)
  end

  @spec complete_by_id(t(), String.t(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def complete_by_id(client, activity_id, result, options \\ []) do
    request = %WS.RespondActivityTaskCompletedByIdRequest{
      namespace: namespace(client, options),
      workflow_id: workflow_id(options),
      run_id: Keyword.get(options, :run_id, ""),
      activity_id: activity_id,
      resource_id: Temporal.Common.ResourceId.for_activity(workflow_id(options), activity_id),
      result: Connection.encode(id_scoped(client, activity_id, options), [result]),
      identity: client.connection.identity
    }

    rpc(client, :respond_activity_task_completed_by_id, request, options,
      activity_id: activity_id
    )
  end

  @spec heartbeat(t(), binary(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def heartbeat(client, task_token, details \\ [], options \\ []) do
    request = %WS.RecordActivityTaskHeartbeatRequest{
      task_token: task_token,
      details: Connection.encode(token_scoped(client, options), List.wrap(details)),
      identity: client.connection.identity,
      namespace: namespace(client, options)
    }

    rpc(client, :record_activity_task_heartbeat, request, options)
  end

  @spec heartbeat_by_id(t(), String.t(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def heartbeat_by_id(client, activity_id, details \\ [], options \\ []) do
    request = %WS.RecordActivityTaskHeartbeatByIdRequest{
      namespace: namespace(client, options),
      workflow_id: workflow_id(options),
      run_id: Keyword.get(options, :run_id, ""),
      activity_id: activity_id,
      resource_id: Temporal.Common.ResourceId.for_activity(workflow_id(options), activity_id),
      details: Connection.encode(id_scoped(client, activity_id, options), List.wrap(details)),
      identity: client.connection.identity
    }

    rpc(client, :record_activity_task_heartbeat_by_id, request, options, activity_id: activity_id)
  end

  @spec fail(t(), binary(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def fail(client, task_token, reason, options \\ []) do
    scoped = token_scoped(client, options)

    request = %WS.RespondActivityTaskFailedRequest{
      task_token: task_token,
      failure: FailureConverter.to_failure(reason, [], scoped),
      identity: client.connection.identity,
      namespace: namespace(client, options),
      last_heartbeat_details:
        Connection.encode(scoped, Keyword.get(options, :last_heartbeat_details, []))
    }

    rpc(client, :respond_activity_task_failed, request, options)
  end

  @spec fail_by_id(t(), String.t(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def fail_by_id(client, activity_id, reason, options \\ []) do
    scoped = id_scoped(client, activity_id, options)

    request = %WS.RespondActivityTaskFailedByIdRequest{
      namespace: namespace(client, options),
      workflow_id: workflow_id(options),
      run_id: Keyword.get(options, :run_id, ""),
      activity_id: activity_id,
      resource_id: Temporal.Common.ResourceId.for_activity(workflow_id(options), activity_id),
      failure: FailureConverter.to_failure(reason, [], scoped),
      identity: client.connection.identity,
      last_heartbeat_details:
        Connection.encode(scoped, Keyword.get(options, :last_heartbeat_details, []))
    }

    rpc(client, :respond_activity_task_failed_by_id, request, options, activity_id: activity_id)
  end

  @spec cancel(t(), binary(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def cancel(client, task_token, details \\ [], options \\ []) do
    request = %WS.RespondActivityTaskCanceledRequest{
      task_token: task_token,
      details: Connection.encode(token_scoped(client, options), List.wrap(details)),
      identity: client.connection.identity,
      namespace: namespace(client, options)
    }

    rpc(client, :respond_activity_task_canceled, request, options)
  end

  @spec cancel_by_id(t(), String.t(), term(), keyword()) :: {:ok, struct()} | {:error, term()}
  def cancel_by_id(client, activity_id, details \\ [], options \\ []) do
    request = %WS.RespondActivityTaskCanceledByIdRequest{
      namespace: namespace(client, options),
      workflow_id: workflow_id(options),
      run_id: Keyword.get(options, :run_id, ""),
      activity_id: activity_id,
      resource_id: Temporal.Common.ResourceId.for_activity(workflow_id(options), activity_id),
      details: Connection.encode(id_scoped(client, activity_id, options), List.wrap(details)),
      identity: client.connection.identity
    }

    rpc(client, :respond_activity_task_canceled_by_id, request, options, activity_id: activity_id)
  end

  defp workflow_id(options), do: Keyword.get(options, :workflow_id, "")

  defp id_scoped(client, activity_id, options) do
    workflow_id = Keyword.get(options, :workflow_id)
    run_id = Keyword.get(options, :run_id)

    client.connection
    |> Connection.for_namespace(options)
    |> Connection.with_serialization_context(
      activity_id: activity_id,
      workflow_id: if(workflow_id in [nil, ""], do: nil, else: workflow_id),
      run_id: if(run_id in [nil, ""], do: nil, else: run_id),
      activity_type: Keyword.get(options, :activity_type),
      task_queue: Keyword.get(options, :task_queue)
    )
  end

  defp token_scoped(client, options) do
    client.connection
    |> Connection.for_namespace(options)
    |> Connection.with_serialization_context(Keyword.get(options, :serialization_context, []))
  end

  defp namespace(client, options),
    do: Keyword.get(options, :namespace, client.connection.namespace)

  defp rpc(client, name, request, options, context \\ []) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(Keyword.merge([kind: :activity], context))
  end
end
