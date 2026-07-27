defmodule Temporal.Nexus.CompletionCallbackTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Callback
  alias Temporal.Nexus.{Context, WorkflowRunOperation}

  defmodule StubWorkflow do
    @moduledoc false
    def __temporal_workflow_type__, do: "provision"
  end

  defmodule CapturingInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:start_workflow]

    @impl true
    def intercept(:start_workflow, input, _next, owner) do
      send(owner, {:start_options, input.options})
      {:error, :captured}
    end
  end

  defp client do
    connection = %Temporal.Client.Connection{
      channel: nil,
      target: "t",
      namespace: "ns",
      identity: "i",
      interceptors: [{CapturingInterceptor, self()}]
    }

    Temporal.Client.Workflow.new(connection)
  end

  defp definition,
    do: %{workflow: StubWorkflow, workflow_id: fn _input -> "wf-1" end, task_queue: "tq"}

  test "the Nexus callback URL reaches the start request" do
    context = %Context{
      namespace: "ns",
      callback: "https://caller/complete",
      callback_headers: %{"x-token" => "abc"}
    }

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}

    assert [%Callback{variant: {:nexus, nexus}}] = options[:completion_callbacks]
    assert nexus.url == "https://caller/complete"
    assert nexus.header["x-token"] == "abc"
  end

  test "the callback carries the operation token so a fast Workflow's result is not dropped" do
    context = %Context{namespace: "ns", callback: "https://caller/complete"}

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}
    assert [%Callback{variant: {:nexus, nexus}}] = options[:completion_callbacks]

    assert {:ok, token} =
             Temporal.Nexus.OperationToken.decode(nexus.header["nexus-operation-token"])

    assert token.namespace == "ns"
    assert token.workflow_id == "wf-1"
  end

  test "a retried start that attaches to an existing run keeps its callback" do
    context = %Context{namespace: "ns", callback: "https://caller/complete"}

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}

    assert options[:id_conflict_policy] == :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
    assert options[:on_conflict_options].attach_completion_callbacks
    assert options[:on_conflict_options].attach_request_id
    assert options[:on_conflict_options].attach_links
  end

  test "the Nexus request id is reused, so a retried start is idempotent" do
    context = %Context{namespace: "ns", request_id: "nexus-req-1"}

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}
    assert options[:request_id] == "nexus-req-1"
  end

  test "without a callback no completion_callbacks option is set" do
    WorkflowRunOperation.start(definition(), %{}, %Context{namespace: "ns"}, client: client())

    assert_received {:start_options, options}
    refute Keyword.has_key?(options, :completion_callbacks)
  end

  test "an empty callback string is treated as absent" do
    context = %Context{namespace: "ns", callback: ""}

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}
    refute Keyword.has_key?(options, :completion_callbacks)
  end

  test "missing callback headers default to the token alone rather than crashing" do
    context = %Context{namespace: "ns", callback: "https://caller/complete"}

    WorkflowRunOperation.start(definition(), %{}, context, client: client())

    assert_received {:start_options, options}
    assert [%Callback{variant: {:nexus, nexus}}] = options[:completion_callbacks]
    assert Map.keys(nexus.header) == ["nexus-operation-token"]
  end

  describe "caller_link/1" do
    test "reads the URL off the link struct, not a bare string" do
      url =
        Temporal.Nexus.Link.to_link(%{
          namespace: "ns",
          workflow_id: "caller-wf",
          run_id: "caller-run"
        })

      assert %{workflow_id: "caller-wf"} =
               WorkflowRunOperation.caller_link(%Context{links: [%{url: url}]})
    end

    test "returns nil when there are no links" do
      assert WorkflowRunOperation.caller_link(%Context{links: []}) == nil
      assert WorkflowRunOperation.caller_link(%Context{}) == nil
    end
  end
end
