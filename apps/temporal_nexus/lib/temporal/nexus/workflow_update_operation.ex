defmodule Temporal.Nexus.WorkflowUpdateOperation do
  @moduledoc """
  A Nexus operation backed by a Workflow Update.

  Where `Temporal.Nexus.WorkflowRunOperation` starts a Workflow and completes when it does, this
  sends an Update to a Workflow that is already running and completes when the Update does.

      defmodule MyService do
        use Temporal.Nexus.Service, service: "my-service"

        operation "approve",
          update: "approve",
          workflow_id: &"order-\#{&1.order_id}"
      end

  The definition takes:

    * `:update` — the Update name. Required.
    * `:workflow_id` — the target Workflow: a string, or a function of the operation input.
      Required.
    * `:run_id` — pin the Update to one run; a string or a function of the input. Optional.
    * `:update_id` — a string or a function of the input. Defaults to the Nexus request id, so a
      retried start addresses the same Update instead of sending a second one.
    * `:args` — a function of the input returning the Update's argument list. Defaults to
      `[input]`.
    * `:cancel` — `fn %Temporal.Nexus.OperationToken{}, context -> :ok | {:error, term} end`.
      An Update cannot be cancelled by the server, so without this a cancel request is answered
      with a `NOT_IMPLEMENTED` handler error.

  ## How it completes

  The Update is sent waiting for acceptance, carrying a completion callback that bears the
  operation token, so the server delivers the Update's eventual outcome to the Nexus caller. That
  requires the caller to have supplied a callback URL, which a Workflow caller always does; a
  request without one is refused as a bad request, because there would be no way to report the
  result.

  An Update that has already completed by the time it is accepted — a retried start, or a fast
  handler — is answered synchronously: its result becomes the operation's result, and a failed or
  rejected Update becomes a failed operation.

  Needs a server whose Namespace advertises Update callbacks (`workflow_update_callbacks`).
  """

  alias Temporal.Client.{WorkflowHandle, WorkflowUpdateHandle}
  alias Temporal.Failure.NexusHandlerError
  alias Temporal.Nexus.{Context, Link, OperationToken}

  @accepted [
    :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
    :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
  ]

  @doc """
  Sends the Update and returns its result if already complete, or an async token otherwise.
  """
  @spec start(map(), term(), Context.t(), keyword()) ::
          {:ok, term()} | {:async, String.t()} | {:error, term()}
  def start(definition, input, %{} = context, options \\ []) do
    client = Keyword.fetch!(options, :client)

    with {:ok, callback} <- callback_url(context) do
      namespace = Map.get(context, :namespace)
      workflow_id = resolve!(definition, :workflow_id, input)
      run_id = resolve(definition, :run_id, input)
      update_id = resolve(definition, :update_id, input) || Map.get(context, :request_id)
      links = Link.to_temporal_links(Map.get(context, :links) || [])

      # The callback's token is built before the server has resolved the run, so it names the
      # run only when the caller pinned one.
      header_token =
        OperationToken.encode(
          OperationToken.workflow_update(namespace, workflow_id, run_id, update_id)
        )

      handle =
        WorkflowHandle.new(client.connection, workflow_id: workflow_id, run_id: run_id || "")

      update_options =
        [
          update_id: update_id,
          namespace: namespace,
          wait_for_stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED,
          request_id: Map.get(context, :request_id) || "",
          links: links,
          propagated_nexus_serialization_context:
            Temporal.Common.SerializationContext.to_propagated_nexus(
              Map.get(context, :endpoint),
              Map.get(context, :service),
              Map.get(context, :operation)
            ),
          completion_callbacks: [callback(context, callback, header_token, links)]
        ]
        |> Enum.reject(fn {_key, value} -> is_nil(value) end)

      args = args(definition, input)

      case start_until_accepted(handle, Map.fetch!(definition, :update), args, update_options, 5) do
        {:ok, %WorkflowUpdateHandle{} = update} ->
          Context.put_outbound_link(update.link)
          settle(update, namespace, workflow_id, update_id)

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  # The server may answer before the Update is accepted when its own wait times out; asking
  # again with the same Update id waits on the same Update rather than sending another.
  defp start_until_accepted(_handle, _update, _args, _options, 0),
    do: {:error, :update_not_accepted}

  defp start_until_accepted(handle, update, args, options, attempts) do
    case WorkflowHandle.start_update(handle, update, args, options) do
      {:ok, %WorkflowUpdateHandle{stage: stage, outcome: outcome} = started}
      when stage in @accepted or not is_nil(outcome) or is_nil(stage) ->
        {:ok, started}

      {:ok, _not_yet_accepted} ->
        start_until_accepted(handle, update, args, options, attempts - 1)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp settle(%WorkflowUpdateHandle{outcome: nil} = update, namespace, workflow_id, update_id) do
    token = OperationToken.workflow_update(namespace, workflow_id, update.run_id, update_id)
    {:async, OperationToken.encode(token)}
  end

  defp settle(%WorkflowUpdateHandle{} = update, _namespace, _workflow_id, _update_id) do
    case WorkflowUpdateHandle.result(update) do
      {:ok, result} -> {:ok, result}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Answers a cancel request for the Update behind `token`.

  Calls the definition's `:cancel` function when there is one. Otherwise the request is refused:
  the server offers no way to cancel an Update.
  """
  @spec cancel(OperationToken.t(), map() | nil, Context.t()) :: :ok | {:error, term()}
  def cancel(%OperationToken{type: :workflow_update} = token, definition, context) do
    case definition && Map.get(definition, :cancel) do
      fun when is_function(fun, 2) ->
        fun.(token, context)

      _none ->
        {:error,
         %NexusHandlerError{
           type: "NOT_IMPLEMENTED",
           message: "cannot cancel an UpdateWorkflow operation"
         }}
    end
  end

  defp callback_url(%{callback: callback}) when is_binary(callback) and callback != "",
    do: {:ok, callback}

  defp callback_url(_context) do
    {:error,
     %NexusHandlerError{
       type: "BAD_REQUEST",
       message: "A callback URL is required for async UpdateWorkflow operation invocations"
     }}
  end

  defp callback(context, url, token, links) do
    headers =
      context
      |> Map.get(:callback_headers)
      |> Kernel.||(%{})
      |> Map.new()
      |> Map.put("nexus-operation-token", token)

    %Temporal.Api.Common.V1.Callback{
      variant: {:nexus, %Temporal.Api.Common.V1.Callback.Nexus{url: url, header: headers}},
      links: links
    }
  end

  defp args(definition, input) do
    case Map.get(definition, :args) do
      fun when is_function(fun, 1) -> fun.(input)
      nil -> [input]
    end
  end

  defp resolve!(definition, key, input) do
    resolve(definition, key, input) ||
      raise ArgumentError, "an Update-backed Nexus operation requires #{inspect(key)}"
  end

  defp resolve(definition, key, input) do
    case Map.get(definition, key) do
      fun when is_function(fun, 1) -> fun.(input)
      value when is_binary(value) and value != "" -> value
      _unset -> nil
    end
  end
end
