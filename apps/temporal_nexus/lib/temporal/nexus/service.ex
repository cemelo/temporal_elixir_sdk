defmodule Temporal.Nexus.Service do
  @moduledoc """
  Declares a Nexus service whose operations are backed by Workflows.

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

  Operations that are not Workflow-backed can still implement `Temporal.Nexus` directly.
  """

  alias Temporal.Nexus.WorkflowRunOperation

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
      def cancel(_operation, token, context) do
        Temporal.Nexus.Service.cancel_operation(token, context)
      end

      defoverridable execute: 3, cancel: 3
    end
  end

  @doc false
  def start_operation(definition, input, context) do
    case context do
      %{client: %{} = client} ->
        WorkflowRunOperation.start(definition, input, context, client: client)

      _context ->
        {:error, :no_client_in_nexus_context}
    end
  end

  @doc false
  def cancel_operation(token, context) do
    case context do
      %{client: %{} = client} -> WorkflowRunOperation.cancel(token, client: client)
      _context -> {:error, :no_client_in_nexus_context}
    end
  end
end
