defmodule Temporal.Workflow.Definition do
  @moduledoc false

  @callback execute([term()]) :: term()
  @callback execute([term()], Temporal.Workflow.Context.t()) :: term()
  @optional_callbacks execute: 1, execute: 2
end
