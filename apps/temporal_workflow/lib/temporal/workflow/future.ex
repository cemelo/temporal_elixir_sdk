defmodule Temporal.Workflow.Future do
  @moduledoc "A deterministic handle to an Activity, timer, Child Workflow, Nexus operation, or external command."

  @enforce_keys [:kind, :id]
  defstruct [:kind, :id, :metadata]

  @type kind ::
          :activity | :timer | :child_workflow | :nexus | :external_signal | :external_cancel
  @type t :: %__MODULE__{kind: kind(), id: String.t(), metadata: map() | nil}
end
