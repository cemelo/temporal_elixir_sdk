defmodule Temporal.Nexus.LinkConverterTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Link, as: TemporalLink
  alias Temporal.Api.Nexus.V1.Link, as: NexusLink
  alias Temporal.Nexus.Link

  # Emitted by the TypeScript SDK at bf38692 for
  #   {namespace: "ns", workflowId: "wf-1", runId: "run-1",
  #    eventRef: {eventId: 5, eventType: EVENT_TYPE_NEXUS_OPERATION_SCHEDULED}}
  # via convertWorkflowEventLinkToNexusLink (packages/nexus/src/link-converter.ts:57).
  @typescript_url "temporal:///namespaces/ns/workflows/wf-1/run-1/history" <>
                    "?referenceType=EventReference&eventID=5&eventType=NexusOperationScheduled"
  @typescript_type "temporal.api.common.v1.Link.WorkflowEvent"

  describe "cross-SDK wire format" do
    test "the type string is the protobuf full name other SDKs emit" do
      assert Link.workflow_event_type() == @typescript_type
      assert Link.nexus_operation_type() == "temporal.api.common.v1.Link.NexusOperation"
    end

    test "converts a TypeScript-emitted link into the Temporal proto" do
      nexus_link = %NexusLink{url: @typescript_url, type: @typescript_type}

      assert %TemporalLink{variant: {:workflow_event, event}} =
               Link.to_temporal_link(nexus_link)

      assert event.namespace == "ns"
      assert event.workflow_id == "wf-1"
      assert event.run_id == "run-1"
      assert {:event_ref, ref} = event.reference
      assert ref.event_id == 5
      assert ref.event_type == :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
    end

    test "emits the same URL TypeScript does" do
      event = %TemporalLink.WorkflowEvent{
        namespace: "ns",
        workflow_id: "wf-1",
        run_id: "run-1",
        reference:
          {:event_ref,
           %TemporalLink.WorkflowEvent.EventReference{
             event_id: 5,
             event_type: :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
           }}
      }

      assert %NexusLink{url: url, type: @typescript_type} =
               Link.from_temporal_link(%TemporalLink{variant: {:workflow_event, event}})

      assert URI.parse(url).path == URI.parse(@typescript_url).path

      assert URI.decode_query(URI.parse(url).query) ==
               URI.decode_query(URI.parse(@typescript_url).query)
    end
  end

  describe "to_temporal_link/1" do
    test "produces a common.v1.Link, not the nexus.v1.Link it was given" do
      link = Link.to_temporal_link(%NexusLink{url: @typescript_url, type: @typescript_type})

      assert %TemporalLink{} = link

      request =
        struct(Temporal.Api.Workflowservice.V1.StartWorkflowExecutionRequest, links: [link])

      assert is_binary(
               Temporal.Api.Workflowservice.V1.StartWorkflowExecutionRequest.encode(request)
             )
    end

    test "converts a Nexus-operation link" do
      url = "temporal:///namespaces/ns/nexus-operations/op-1/run-1/details"

      assert %TemporalLink{variant: {:nexus_operation, operation}} =
               Link.to_temporal_link(%NexusLink{url: url, type: Link.nexus_operation_type()})

      assert operation.namespace == "ns"
      assert operation.operation_id == "op-1"
      assert operation.run_id == "run-1"
    end

    test "converts a request-id reference" do
      url =
        "temporal:///namespaces/ns/workflows/wf-1/run-1/history" <>
          "?referenceType=RequestIdReference&requestID=req-9&eventType=NexusOperationScheduled"

      assert %TemporalLink{variant: {:workflow_event, event}} =
               Link.to_temporal_link(%NexusLink{url: url, type: @typescript_type})

      assert {:request_id_ref, ref} = event.reference
      assert ref.request_id == "req-9"
      assert ref.event_type == :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
    end

    test "returns nil rather than raising for a link it does not understand" do
      assert Link.to_temporal_link(%NexusLink{url: @typescript_url, type: "future.Link"}) == nil

      assert Link.to_temporal_link(%NexusLink{url: "https://example.com", type: @typescript_type}) ==
               nil

      assert Link.to_temporal_link(%NexusLink{url: "temporal:///nope", type: @typescript_type}) ==
               nil

      assert Link.to_temporal_link(:not_a_link) == nil
    end

    test "drops unconvertible links from a batch instead of failing it" do
      good = %NexusLink{url: @typescript_url, type: @typescript_type}
      bad = %NexusLink{url: "https://example.com", type: @typescript_type}

      assert [%TemporalLink{}] = Link.to_temporal_links([good, bad])
      assert Link.to_temporal_links([]) == []
      assert Link.to_temporal_links(nil) == []
    end
  end

  describe "round-trip" do
    test "survives a Nexus -> Temporal -> Nexus round trip" do
      original = %NexusLink{url: @typescript_url, type: @typescript_type}

      assert %NexusLink{} =
               round_tripped = original |> Link.to_temporal_link() |> Link.from_temporal_link()

      assert round_tripped.type == original.type
      assert URI.parse(round_tripped.url).path == URI.parse(original.url).path

      assert URI.decode_query(URI.parse(round_tripped.url).query) ==
               URI.decode_query(URI.parse(original.url).query)
    end

    test "omits a zero event id, so a round trip through a peer is stable" do
      event = %TemporalLink.WorkflowEvent{
        namespace: "ns",
        workflow_id: "wf-1",
        run_id: "run-1",
        reference:
          {:event_ref,
           %TemporalLink.WorkflowEvent.EventReference{
             event_id: 0,
             event_type: :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
           }}
      }

      assert %NexusLink{url: url} =
               Link.from_temporal_link(%TemporalLink{variant: {:workflow_event, event}})

      refute URI.decode_query(URI.parse(url).query) |> Map.has_key?("eventID")
    end

    test "escapes identifiers that contain URL-significant characters" do
      event = %TemporalLink.WorkflowEvent{
        namespace: "ns/with slash",
        workflow_id: "wf?with=query",
        run_id: "run-1",
        reference: {:event_ref, %TemporalLink.WorkflowEvent.EventReference{event_id: 1}}
      }

      assert %NexusLink{url: url} =
               Link.from_temporal_link(%TemporalLink{variant: {:workflow_event, event}})

      assert %TemporalLink{variant: {:workflow_event, decoded}} =
               Link.to_temporal_link(%NexusLink{url: url, type: @typescript_type})

      assert decoded.namespace == "ns/with slash"
      assert decoded.workflow_id == "wf?with=query"
    end

    test "returns nil for a Temporal link with no Nexus representation" do
      assert Link.from_temporal_link(%TemporalLink{variant: {:batch_job, nil}}) == nil
      assert Link.from_temporal_link(%TemporalLink{variant: nil}) == nil
      assert Link.from_temporal_links(nil) == []
    end

    test "refuses to build a URL from an incomplete workflow event" do
      for event <- [
            %TemporalLink.WorkflowEvent{namespace: "ns", workflow_id: "wf-1", run_id: nil},
            %TemporalLink.WorkflowEvent{namespace: "", workflow_id: "wf-1", run_id: "r"}
          ] do
        assert Link.from_temporal_link(%TemporalLink{variant: {:workflow_event, event}}) == nil
      end
    end
  end
end
