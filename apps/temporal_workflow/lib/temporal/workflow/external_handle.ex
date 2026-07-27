defmodule Temporal.Workflow.ExternalHandle do
  @moduledoc "A deterministic Workflow-side handle for signalling or cancelling another Workflow."
  @enforce_keys [:workflow_id]
  defstruct [:workflow_id, :run_id, :namespace]
end
