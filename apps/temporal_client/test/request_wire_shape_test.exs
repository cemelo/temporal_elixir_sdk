defmodule Temporal.Client.RequestWireShapeTest do
  @moduledoc """
  Options that land in protobuf *message* fields must be converted before they get there.

  protobuf-elixir does not reject a bare map assigned to a message field — it coerces it, emits a
  deprecation warning to the logger, and encodes the field **empty**. So `memo: %{"owner" => "x"}`
  passed to a request whose `memo` field is a `Common.V1.Memo` message travels as nothing at all:
  no exception, no rejection, and at the call site no signal whatsoever. The value is simply gone
  by the time it reaches the server.

  That makes it invisible to any test that stops at the request struct, because the struct still
  holds the map it was given. These tests encode the request and decode it back, which is the only
  point at which the loss becomes observable. They are written per option rather than per request
  so a new start path that forgets the conversion fails here rather than in production.

  A future protobuf release turns the coercion into an error, so this is also the difference
  between a silent bug now and a crash on a dependency bump.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Sdk.V1.UserMetadata
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Activity, Connection, Nexus, Schedule, ScheduleHandle, Workflow}

  defmodule Capture do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:request, input.request})
      {:ok, response_for(input.request)}
    end

    defp response_for(%WS.CreateScheduleRequest{}), do: %WS.CreateScheduleResponse{}
    defp response_for(%WS.UpdateScheduleRequest{}), do: %WS.UpdateScheduleResponse{}

    defp response_for(%WS.StartNexusOperationExecutionRequest{}),
      do: %WS.StartNexusOperationExecutionResponse{run_id: "run-1", started: true}

    defp response_for(%WS.StartWorkflowExecutionRequest{}),
      do: %WS.StartWorkflowExecutionResponse{run_id: "run-1"}

    defp response_for(%WS.StartActivityExecutionRequest{}),
      do: %WS.StartActivityExecutionResponse{run_id: "run-1"}

    defp response_for(_), do: %{}
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "ns",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Standard,
      payload_codecs: [],
      interceptors: [{Capture, self()}]
    }
  end

  defp round_trip(%module{} = request), do: module.decode(Protobuf.encode(request))

  defp captured do
    assert_receive {:request, request}
    round_trip(request)
  end

  describe "Schedule.create" do
    test "memo survives to the wire" do
      Schedule.create(
        connection() |> Schedule.new(),
        "nightly",
        %Temporal.Api.Schedule.V1.Schedule{},
        memo: %{"owner" => "billing"}
      )

      assert %WS.CreateScheduleRequest{memo: %Temporal.Api.Common.V1.Memo{fields: fields}} =
               captured()

      assert Map.has_key?(fields, "owner"),
             "schedule memo was dropped between the call and the wire"
    end

    test "search attributes survive to the wire, typed" do
      Schedule.create(
        connection() |> Schedule.new(),
        "nightly",
        %Temporal.Api.Schedule.V1.Schedule{},
        search_attributes: %{"Tier" => "gold"}
      )

      assert %WS.CreateScheduleRequest{
               search_attributes: %Temporal.Api.Common.V1.SearchAttributes{
                 indexed_fields: %{"Tier" => payload}
               }
             } = captured()

      assert payload.metadata["encoding"] == "json/plain"
      assert payload.data =~ "gold"
    end

    test "omitting both leaves the fields unset rather than empty messages" do
      Schedule.create(
        connection() |> Schedule.new(),
        "nightly",
        %Temporal.Api.Schedule.V1.Schedule{}
      )

      assert %WS.CreateScheduleRequest{memo: nil, search_attributes: nil} = captured()
    end
  end

  describe "Nexus.start" do
    test "search attributes survive to the wire" do
      Nexus.start(
        connection() |> Nexus.new(),
        "endpoint",
        "service",
        "operation",
        nil,
        id: "op-1",
        search_attributes: %{"Tier" => "gold"}
      )

      assert %WS.StartNexusOperationExecutionRequest{
               search_attributes: %Temporal.Api.Common.V1.SearchAttributes{
                 indexed_fields: %{"Tier" => _}
               }
             } = captured()
    end
  end

  describe "ScheduleHandle.update" do
    test "search attributes are sent, so they can be changed after creation" do
      connection()
      |> ScheduleHandle.new("nightly")
      |> ScheduleHandle.update(%Temporal.Api.Schedule.V1.Schedule{},
        search_attributes: %{"Tier" => "gold"}
      )

      assert %WS.UpdateScheduleRequest{
               search_attributes: %Temporal.Api.Common.V1.SearchAttributes{
                 indexed_fields: %{"Tier" => _}
               }
             } = captured()
    end

    test "omitting them leaves the field unset rather than clearing them" do
      connection()
      |> ScheduleHandle.new("nightly")
      |> ScheduleHandle.update(%Temporal.Api.Schedule.V1.Schedule{})

      assert %WS.UpdateScheduleRequest{search_attributes: nil} = captured()
    end
  end

  describe ":user_metadata" do
    test "a friendly map survives to the wire on Workflow start" do
      Workflow.start(connection() |> Workflow.new(), "MyWorkflow", [],
        id: "wf-1",
        task_queue: "queue",
        user_metadata: %{summary: "nightly reconciliation", details: "runs at 02:00"}
      )

      assert %WS.StartWorkflowExecutionRequest{user_metadata: %UserMetadata{} = metadata} =
               captured()

      assert %{summary: "nightly reconciliation", details: "runs at 02:00"} =
               Temporal.Client.UserMetadata.from_proto(metadata)
    end

    test "a keyword list with only a summary survives on Activity start" do
      Activity.start(connection() |> Activity.new(), "Charge", [],
        id: "act-1",
        task_queue: "queue",
        user_metadata: [summary: "charge the card"]
      )

      assert %WS.StartActivityExecutionRequest{user_metadata: %UserMetadata{} = metadata} =
               captured()

      assert %{summary: "charge the card", details: nil} =
               Temporal.Client.UserMetadata.from_proto(metadata)
    end

    test "survives on Nexus start" do
      Nexus.start(connection() |> Nexus.new(), "endpoint", "service", "operation", nil,
        id: "op-1",
        user_metadata: %{summary: "charge"}
      )

      assert %WS.StartNexusOperationExecutionRequest{user_metadata: %UserMetadata{} = metadata} =
               captured()

      assert %{summary: "charge"} = Temporal.Client.UserMetadata.from_proto(metadata)
    end

    test "survives on a Schedule action" do
      Schedule.create(connection() |> Schedule.new(), "nightly",
        spec: [intervals: [{1, :hour}]],
        action: [
          workflow: "ReportWorkflow",
          id: "report-1",
          task_queue: "reports",
          user_metadata: %{summary: "nightly report"}
        ]
      )

      assert %WS.CreateScheduleRequest{
               schedule: %Temporal.Api.Schedule.V1.Schedule{
                 action: %Temporal.Api.Schedule.V1.ScheduleAction{
                   action: {:start_workflow, info}
                 }
               }
             } = captured()

      assert %{summary: "nightly report"} =
               Temporal.Client.UserMetadata.from_proto(info.user_metadata)
    end

    test "an already-built message passes through" do
      built = %UserMetadata{
        summary:
          Temporal.Common.DataConverter.encode_one!(
            Temporal.Common.DataConverter.JSON,
            "prebuilt"
          )
      }

      Workflow.start(connection() |> Workflow.new(), "MyWorkflow", [],
        id: "wf-1",
        task_queue: "queue",
        user_metadata: built
      )

      assert %WS.StartWorkflowExecutionRequest{user_metadata: %UserMetadata{} = metadata} =
               captured()

      assert %{summary: "prebuilt"} = Temporal.Client.UserMetadata.from_proto(metadata)
    end

    test "omitting it leaves the field unset rather than an empty message" do
      Workflow.start(connection() |> Workflow.new(), "MyWorkflow", [],
        id: "wf-1",
        task_queue: "queue"
      )

      assert %WS.StartWorkflowExecutionRequest{user_metadata: nil} = captured()
    end

    test "a shape it cannot convert is rejected rather than silently emptied" do
      assert_raise ArgumentError, ~r/:user_metadata/, fn ->
        Workflow.start(connection() |> Workflow.new(), "MyWorkflow", [],
          id: "wf-1",
          task_queue: "queue",
          user_metadata: %{note: "wrong key"}
        )
      end
    end
  end
end
