defmodule Temporal.Workflow.SystemNexusTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Common.PayloadCodec.Zlib
  alias Temporal.Workflow.{Codec, Command, SystemNexus}

  defp codec(codecs \\ []) do
    Codec.from_options(
      namespace: "default",
      workflow_id: "caller",
      data_converter: Temporal.Common.DataConverter.JSON,
      payload_codecs: codecs
    )
  end

  @caller %{namespace: "default", task_queue: "caller-queue"}

  test "the envelope is binary protobuf, named, and flagged as a system payload" do
    request = %WS.SignalWithStartWorkflowExecutionRequest{workflow_id: "wf-1", signal_name: "go"}
    envelope = SystemNexus.envelope(request)

    assert envelope.metadata == %{
             "encoding" => "binary/protobuf",
             "messageType" =>
               "temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest",
             "__temporal_system_payload" => "true"
           }

    assert SystemNexus.system_payload?(envelope)
    refute SystemNexus.system_payload?(%Payload{metadata: %{"encoding" => "json/plain"}})
    assert SystemNexus.open(envelope, WS.SignalWithStartWorkflowExecutionRequest) == request
  end

  test "the request defaults to the caller's namespace and task queue" do
    request =
      SystemNexus.signal_with_start_request(codec(), @caller, "Target", [1], :go, ["x"],
        id: "wf-1"
      )

    assert request.namespace == "default"
    assert request.workflow_id == "wf-1"
    assert request.workflow_type.name == "Target"
    assert request.task_queue.name == "caller-queue"
    assert request.signal_name == "go"
    assert request.workflow_id_reuse_policy == :WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
    # Filled in by the server from the Nexus operation, never by the Workflow.
    assert request.identity == ""
    assert request.request_id == ""
    assert request.links == []
  end

  test "options are applied, and an unknown one is refused" do
    request =
      SystemNexus.signal_with_start_request(codec(), @caller, "Target", [], "go", [],
        id: "wf-1",
        task_queue: "other",
        run_timeout: {1, :minute},
        memo: %{"k" => "v"},
        versioning_override: :auto_upgrade,
        id_conflict_policy: :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
      )

    assert request.task_queue.name == "other"
    assert request.workflow_run_timeout.seconds == 60
    assert Map.has_key?(request.memo.fields, "k")
    assert request.versioning_override.override == {:auto_upgrade, true}
    assert request.workflow_id_conflict_policy == :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING

    assert_raise ArgumentError, ~r/unsupported option\(s\) \[:namespace\]/, fn ->
      SystemNexus.signal_with_start_request(codec(), @caller, "Target", [], "go", [],
        id: "wf-1",
        namespace: "elsewhere"
      )
    end
  end

  test "nested values go through the codec chain; the envelope does not" do
    request =
      SystemNexus.signal_with_start_request(
        codec([Zlib]),
        @caller,
        "Target",
        ["arg"],
        "go",
        ["sig"],
        id: "wf-1"
      )

    assert [%{metadata: %{"encoding" => "binary/zlib"}}] = request.input.payloads
    assert [%{metadata: %{"encoding" => "binary/zlib"}}] = request.signal_input.payloads

    command =
      Command.nexus(
        codec([Zlib]),
        SystemNexus.endpoint(),
        SystemNexus.workflow_service(),
        "SignalWithStartWorkflowExecution",
        SystemNexus.envelope(request),
        []
      )

    {:schedule_nexus_operation_command_attributes, attributes} = command.attributes

    assert attributes.endpoint == "__temporal_system"
    assert attributes.service == "temporal.api.workflowservice.v1.WorkflowService"
    assert attributes.input.metadata["encoding"] == "binary/protobuf"
    assert attributes.nexus_header == %{}
  end
end
