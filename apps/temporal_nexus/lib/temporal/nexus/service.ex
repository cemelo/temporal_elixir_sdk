defmodule Temporal.Nexus.Service do
  @moduledoc """
  Declares a Nexus service whose operations are backed by Workflows or Workflow Updates.

      defmodule MyService do
        use Temporal.Nexus.Service, service: "my-service"

        operation "provision",
          workflow: ProvisionWorkflow,
          workflow_id: &"provision-\#{&1.tenant_id}",
          task_queue: "provisioning"
      end

  Generates the `Temporal.Nexus` callbacks, so `execute/3` starts the Workflow and returns an
  operation token, and `cancel/3` cancels the Workflow that token names — which the bare behaviour
  cannot do, having no way to find what to cancel.

  `:workflow_id` takes a function of the operation input. It must be deterministic: starts use
  `USE_EXISTING` conflict handling so a retried Nexus request attaches to the existing execution
  instead of starting a second one, and a random id would defeat that.

  An operation declared with `update:` instead of `workflow:` sends an Update to a running
  Workflow and completes when the Update does; see `Temporal.Nexus.WorkflowUpdateOperation`.

      operation "approve", update: "approve", workflow_id: &"order-\#{&1.order_id}"

  Operations that are neither can still implement `Temporal.Nexus` directly.
  """

  alias Temporal.Nexus.{OperationToken, WorkflowRunOperation, WorkflowUpdateOperation}

  defmacro __using__(options \\ []) do
    quote bind_quoted: [options: options] do
      import Temporal.Nexus.Service, only: [operation: 2]

      @behaviour Temporal.Nexus
      @temporal_nexus_service Keyword.get(options, :service, inspect(__MODULE__))
      @before_compile Temporal.Nexus.Service

      Module.register_attribute(__MODULE__, :temporal_nexus_operation_names, accumulate: true)

      def __temporal_nexus_service__, do: @temporal_nexus_service
      defoverridable __temporal_nexus_service__: 0
    end
  end

  @doc "Declares a Workflow-backed operation."
  defmacro operation(name, definition) do
    # Closures such as `:workflow_id` cannot be escaped into a module attribute.
    quote do
      @temporal_nexus_operation_names to_string(unquote(name))

      def __temporal_nexus_operation__(unquote(to_string(name))),
        do: {:ok, Map.new(unquote(definition))}
    end
  end

  defmacro __before_compile__(_env) do
    quote do
      def __temporal_nexus_operation__(_other), do: :error

      @doc "The names of the Workflow-backed operations this service declares."
      def __temporal_nexus_operations__, do: Enum.sort(@temporal_nexus_operation_names)

      @impl Temporal.Nexus
      def execute(operation, input, context) do
        case __temporal_nexus_operation__(operation) do
          {:ok, definition} ->
            Temporal.Nexus.Service.start_operation(definition, input, context)

          :error ->
            {:error, {:unknown_operation, operation}}
        end
      end

      @impl Temporal.Nexus
      def cancel(operation, token, context) do
        definition =
          case __temporal_nexus_operation__(operation) do
            {:ok, definition} -> definition
            :error -> nil
          end

        Temporal.Nexus.Service.cancel_operation(token, context, definition)
      end

      defoverridable execute: 3, cancel: 3
    end
  end

  @doc false
  def start_operation(definition, input, context) do
    case context do
      %{client: %{} = client} ->
        if Map.has_key?(definition, :update),
          do: WorkflowUpdateOperation.start(definition, input, context, client: client),
          else: WorkflowRunOperation.start(definition, input, context, client: client)

      _context ->
        {:error, :no_client_in_nexus_context}
    end
  end

  @doc false
  # What the token names decides how it is cancelled; the operation name only supplies the
  # definition an Update-backed operation may have attached a cancel function to.
  def cancel_operation(token, context, definition \\ nil) do
    case {context, OperationToken.decode(token)} do
      {_context, {:ok, %OperationToken{type: :workflow_update} = decoded}} ->
        WorkflowUpdateOperation.cancel(decoded, definition, context)

      {%{client: %{} = client}, {:ok, %OperationToken{type: :activity} = decoded}} ->
        cancel_activity(client, decoded)

      {_context, {:error, _invalid}} ->
        {:error,
         %Temporal.Failure.NexusHandlerError{
           type: "BAD_REQUEST",
           message: "invalid Nexus operation token"
         }}

      {%{client: %{} = client}, {:ok, _workflow_run}} ->
        WorkflowRunOperation.cancel(token, client: client)

      {_context, _token} ->
        {:error, :no_client_in_nexus_context}
    end
  end

  defp cancel_activity(client, %OperationToken{} = token) do
    handle =
      Temporal.Client.ActivityHandle.new(client.connection, token.activity_id, token.run_id || "")

    case Temporal.Client.ActivityHandle.cancel(
           handle,
           "Nexus Operation cancellation requested",
           namespace: token.namespace
         ) do
      {:ok, _response} -> :ok
      other -> other
    end
  end
end
