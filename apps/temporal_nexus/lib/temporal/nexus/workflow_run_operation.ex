defmodule Temporal.Nexus.WorkflowRunOperation do
  @moduledoc """
  A Nexus operation backed by a Workflow.

  The overwhelmingly common shape — "this operation starts a Workflow and completes when the
  Workflow completes" — which otherwise means writing token plumbing, callback wiring, and
  cancellation lookup by hand for every operation.

      defmodule MyService do
        use Temporal.Nexus.Service, service: "my-service"

        operation "provision",
          workflow: ProvisionWorkflow,
          workflow_id: &"provision-\#{&1.tenant_id}",
          task_queue: "provisioning"
      end

  ## Correctness under retry

  Two races make a hand-written version wrong, and both are handled here.

  A Workflow can finish *before* the server has recorded the operation start, in which case its
  completion callback fires against an operation the server does not yet know about and the result
  is dropped. The callback carries a `nexus-operation-token` header so the server can reconcile the
  two once the start lands.

  A retried Nexus start request must not start a second Workflow, and must not lose its callback.
  Starts use `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING` so a retry attaches to the existing
  execution — which is why `:workflow_id` must be derived from the input rather than generated
  randomly — together with `on_conflict_options` telling the server to attach the retry's callback,
  links, and request id to that execution. Without the second half, every retry that attaches
  silently drops its callback and the caller waits forever.
  """

  alias Temporal.Api.Common.V1.Link, as: TemporalLink
  alias Temporal.Nexus.{Context, Link, OperationToken}

  @doc """
  Starts the backing Workflow and returns either a synchronous result or an async token.

  `definition` carries `:workflow`, `:workflow_id` (a function of the input, or a string), and
  `:task_queue`.
  """
  @spec start(map(), term(), Temporal.Nexus.Context.t(), keyword()) ::
          {:ok, term()} | {:async, String.t()} | {:error, term()}
  def start(definition, input, %{} = context, options \\ []) do
    client = Keyword.fetch!(options, :client)
    workflow_id = resolve_workflow_id(definition, input)
    namespace = Map.get(context, :namespace)
    token = OperationToken.encode(OperationToken.workflow_run(namespace, workflow_id))
    links = Link.to_temporal_links(Map.get(context, :links) || [])
    callbacks = callbacks(context, token, links)

    start_options =
      [
        id: workflow_id,
        task_queue: Map.get(definition, :task_queue),
        namespace: namespace,
        id_conflict_policy: :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
        # Retried starts must carry callbacks and links onto an existing execution.
        on_conflict_options: %Temporal.Api.Workflow.V1.OnConflictOptions{
          attach_request_id: true,
          attach_completion_callbacks: true,
          attach_links: true
        }
      ]

    start_options =
      Enum.reduce(
        [
          request_id: Map.get(context, :request_id),
          propagated_nexus_serialization_context: propagated(context),
          completion_callbacks: callbacks,
          links: if(links == [], do: nil, else: links)
        ],
        start_options,
        fn
          {_key, nil}, options -> options
          {key, value}, options -> Keyword.put(options, key, value)
        end
      )

    case Temporal.Client.Workflow.start(
           client,
           Map.fetch!(definition, :workflow),
           [input],
           start_options
         ) do
      {:ok, handle} ->
        Context.put_outbound_link(started_link(namespace, workflow_id, handle.run_id))
        {:async, token}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # The Workflow's result goes back to the Nexus caller, so it is written under the operation's
  # identity; the Workflow's Worker learns that identity from this.
  defp propagated(context) do
    Temporal.Common.SerializationContext.to_propagated_nexus(
      Map.get(context, :endpoint),
      Map.get(context, :service),
      Map.get(context, :operation)
    )
  end

  @doc """
  Cancels the Workflow behind `token`.

  This is what makes Nexus operation cancellation work at all: the bare `cancel/3` callback has no
  way to find what to cancel.
  """
  @spec cancel(String.t(), keyword()) :: :ok | {:error, term()}
  def cancel(token, options) do
    client = Keyword.fetch!(options, :client)

    with {:ok, %OperationToken{workflow_id: workflow_id, namespace: namespace}} <-
           OperationToken.decode(token) do
      handle =
        Temporal.Client.WorkflowHandle.new(client.connection,
          workflow_id: workflow_id,
          run_id: ""
        )

      case Temporal.Client.WorkflowHandle.cancel(handle, namespace: namespace) do
        {:ok, _} -> :ok
        other -> other
      end
    end
  end

  @doc false
  def resolve_workflow_id(definition, input) do
    case Map.get(definition, :workflow_id) do
      fun when is_function(fun, 1) -> fun.(input)
      id when is_binary(id) -> id
      nil -> raise ArgumentError, "a Workflow-backed Nexus operation requires :workflow_id"
    end
  end

  # The token reconciles callbacks from Workflows that finish before the operation start is stored.
  defp callbacks(%{callback: callback} = context, token, links)
       when is_binary(callback) and callback != "" do
    headers =
      context
      |> Map.get(:callback_headers)
      |> Kernel.||(%{})
      |> Map.new()
      |> Map.put("nexus-operation-token", token)

    [
      %Temporal.Api.Common.V1.Callback{
        variant: {:nexus, %Temporal.Api.Common.V1.Callback.Nexus{url: callback, header: headers}},
        # Kept here for servers that predate links on the start request.
        links: links
      }
    ]
  end

  defp callbacks(_context, _token, _links), do: nil

  # WorkflowExecutionStarted is always event 1, so no history lookup is needed.
  defp started_link(namespace, workflow_id, run_id) do
    %TemporalLink{
      variant:
        {:workflow_event,
         %TemporalLink.WorkflowEvent{
           namespace: namespace,
           workflow_id: workflow_id,
           run_id: run_id,
           reference:
             {:event_ref,
              %TemporalLink.WorkflowEvent.EventReference{
                event_id: 1,
                event_type: :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
              }}
         }}
    }
  end

  @doc """
  The caller's link, decoded from the Nexus request.

  `context.links` carries `Temporal.Api.Nexus.V1.Link` structs, not strings, so the URL has to be
  read off the struct — an earlier version guarded on `is_binary/1` and could never match.
  """
  @spec caller_link(Temporal.Nexus.Context.t()) :: map() | nil
  def caller_link(%{links: [%{url: url} | _]}) when is_binary(url), do: Link.from_link(url)
  def caller_link(%{links: [url | _]}) when is_binary(url), do: Link.from_link(url)
  def caller_link(_context), do: nil

  @doc "Builds a link URL for a Workflow event reference."
  def link_to(reference), do: Link.to_link(reference)
end
