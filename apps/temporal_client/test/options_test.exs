defmodule Temporal.Client.OptionsTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Options

  defmodule NamedWorkflow do
    def __temporal_workflow_type__, do: "named-workflow"
  end

  defmodule NamedActivity do
    def __temporal_activity_type__, do: "named-activity"
  end

  defmodule UnnamedWorkflow do
  end

  test "conditionally inserts only meaningful option values" do
    assert Options.put_if(%{existing: true}, :value, nil) == %{existing: true}
    assert Options.put_if(%{existing: true}, :value, false) == %{existing: true}
    assert Options.put_if(%{}, :value, 0) == %{value: 0}
    assert Options.put_if(%{}, :value, "") == %{value: ""}
  end

  test "resolves registered, unregistered, and string Workflow and Activity types" do
    assert Options.workflow_type(NamedWorkflow) == "named-workflow"
    assert Options.workflow_type(UnnamedWorkflow) == inspect(UnnamedWorkflow)
    assert Options.workflow_type("string-workflow") == "string-workflow"

    assert Options.activity_type(NamedActivity) == "named-activity"
    assert Options.activity_type(UnnamedWorkflow) == inspect(UnnamedWorkflow)
    assert Options.activity_type(:atom_activity) == inspect(:atom_activity)
    assert Options.activity_type("string-activity") == "string-activity"
  end
end
