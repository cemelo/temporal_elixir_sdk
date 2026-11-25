defmodule Temporal.Common.SerializationContext do
  @moduledoc """
  Addressing metadata handed to a `Temporal.Common.PayloadCodec`.

  A codec receives this alongside the payloads it is encoding or decoding, so it can select
  behaviour per Namespace, Workflow, Activity, or Nexus Endpoint — the standard multi-tenant
  key-selection
  pattern. Fields are populated on a best-effort basis: a call site that genuinely has no
  Workflow context passes `empty/0` rather than omitting the argument, so codec authors can
  always pattern-match a struct.

  Distinct from `Temporal.Common.ConversionContext`, which selects the converter and codec chain
  itself. This one describes *what* is being converted, not *how*.

  ## Local Activities

  `is_local?` says whether the Activity being converted is a Local Activity. A Local Activity's
  payloads never leave the Worker's own Workflow Task -- they are recorded in the Workflow's
  history as marker data rather than dispatched to an Activity Worker -- so a codec keyed per
  Activity Worker, or one that talks to a remote KMS on every conversion, can reasonably take a
  cheaper path. It is `nil` outside an Activity, and `false` for an ordinary one.
  """

  @fields [
    :namespace,
    :workflow_id,
    :workflow_type,
    :run_id,
    :activity_id,
    :activity_type,
    :task_queue,
    :is_local?,
    :nexus_endpoint,
    :nexus_service,
    :nexus_operation
  ]

  defstruct @fields

  @type t :: %__MODULE__{
          namespace: String.t() | nil,
          workflow_id: String.t() | nil,
          workflow_type: String.t() | nil,
          run_id: String.t() | nil,
          activity_id: String.t() | nil,
          activity_type: String.t() | nil,
          task_queue: String.t() | nil,
          is_local?: boolean() | nil,
          nexus_endpoint: String.t() | nil,
          nexus_service: String.t() | nil,
          nexus_operation: String.t() | nil
        }

  @doc "A context with every field unset."
  @spec empty() :: t()
  def empty, do: %__MODULE__{}

  @doc """
  Builds a context from a keyword list or map, ignoring unknown keys.

  Passing an existing context returns it unchanged.
  """
  @spec new(keyword() | map() | t()) :: t()
  def new(%__MODULE__{} = context), do: context

  def new(fields) do
    fields
    |> Map.new()
    |> Map.take(@fields)
    |> then(&struct(__MODULE__, &1))
  end

  @doc """
  The context for the outcome of something a Nexus operation handler started.

  When a handler backs an operation with a Workflow, an Update or a standalone Activity, that
  execution's result is ultimately read by the Nexus caller, who knows the operation and nothing
  about the execution. The handler therefore records the operation's identity on the execution,
  the server hands it back to whoever writes or reads the outcome, and both sides use this
  context — the operation's, not the execution's — for the result and failure.

  `propagated` is the server's `PropagatedSerializationContext`, or `nil`, in which case this
  returns `nil` and the ordinary context applies.
  """
  @spec from_propagated_nexus(String.t() | nil, nil | map()) :: nil | t()
  def from_propagated_nexus(_namespace, nil), do: nil

  def from_propagated_nexus(namespace, %{
        endpoint: endpoint,
        service: service,
        operation: operation
      }) do
    %__MODULE__{
      namespace: namespace,
      nexus_endpoint: endpoint,
      nexus_service: service,
      nexus_operation: operation
    }
  end

  @doc "Builds the `PropagatedSerializationContext` a handler attaches to what it starts."
  @spec to_propagated_nexus(String.t() | nil, String.t() | nil, String.t() | nil) ::
          nil | Temporal.Api.Nexus.V1.PropagatedSerializationContext.t()
  def to_propagated_nexus(endpoint, service, operation) do
    if Enum.all?([service, operation], &(is_binary(&1) and &1 != "")) do
      %Temporal.Api.Nexus.V1.PropagatedSerializationContext{
        endpoint: endpoint || "",
        service: service,
        operation: operation
      }
    end
  end

  @doc """
  Layers `fields` over `base`, ignoring keys whose value is `nil`.

  A `nil` never clears an existing value. Call sites routinely pass fields that may be absent —
  `task.workflow_execution && task.workflow_execution.workflow_id` is `nil` for a Activity not
  started by a Workflow — and a narrower scope that simply does not know a field must not erase
  what a wider one did know.

  Use `new/1` instead when the point is to *replace* identity rather than refine it: a Child
  Workflow is a different execution, so the parent's `workflow_id` must not survive into it.
  """
  @spec merge(t(), keyword() | map() | t()) :: t()
  def merge(%__MODULE__{} = base, fields) do
    fields
    |> Map.new()
    |> Map.take(@fields)
    |> Map.reject(fn {_key, value} -> is_nil(value) end)
    |> then(&struct(base, &1))
  end
end
