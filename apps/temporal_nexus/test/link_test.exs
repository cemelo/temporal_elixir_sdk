defmodule Temporal.Nexus.LinkTest do
  use ExUnit.Case, async: true

  alias Temporal.Nexus.Link

  test "round-trips a Workflow event reference" do
    reference = %{
      namespace: "ns-1",
      workflow_id: "wf-1",
      run_id: "run-1",
      event_id: 7,
      event_type: "WorkflowExecutionStarted"
    }

    parsed = reference |> Link.to_link() |> Link.from_link()

    assert parsed.namespace == "ns-1"
    assert parsed.workflow_id == "wf-1"
    assert parsed.run_id == "run-1"
    assert parsed.event_id == 7
    assert parsed.event_type == "WorkflowExecutionStarted"
  end

  test "uses the temporal:// scheme other SDKs parse" do
    url = Link.to_link(%{namespace: "ns", workflow_id: "wf", run_id: "run"})

    assert String.starts_with?(url, "temporal://")
  end

  test "ids needing escaping survive the round trip" do
    parsed =
      %{namespace: "ns/1", workflow_id: "wf 1?x", run_id: "run#1"}
      |> Link.to_link()
      |> Link.from_link()

    assert parsed.workflow_id == "wf 1?x"
    assert parsed.namespace == "ns/1"
  end

  test "optional fields may be omitted" do
    parsed =
      %{namespace: "ns", workflow_id: "wf", run_id: "run"}
      |> Link.to_link()
      |> Link.from_link()

    assert parsed.event_id == nil
    assert parsed.event_type == nil
  end

  test "an unrecognised link returns nil rather than raising" do
    assert Link.from_link("https://example.com/whatever") == nil
    assert Link.from_link("temporal:///something/else") == nil
    assert Link.from_link("not a url at all") == nil
    assert Link.from_link(nil) == nil
  end
end
