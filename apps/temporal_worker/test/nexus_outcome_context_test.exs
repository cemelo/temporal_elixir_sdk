defmodule Temporal.Worker.NexusOutcomeContextTest do
  @moduledoc """
  An execution a Nexus handler started writes its outcome under the operation's identity, and
  whoever reads the outcome uses the same identity.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, Payload, WorkflowExecution}
  alias Temporal.Api.Nexus.V1.PropagatedSerializationContext
  alias Temporal.Api.Update.V1.{Outcome, UpdateRef}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowHandle}
  alias Temporal.Common.SerializationContext
  alias Temporal.Nexus.Context
  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor
  alias Temporal.Workflow.Codec

  @propagated %PropagatedSerializationContext{
    endpoint: "payments",
    service: "billing",
    operation: "charge"
  }

  defmodule Recording do
    @moduledoc false
    # Tags each payload with the Nexus endpoint and Workflow id of the context it was given.
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, context) do
      {:ok,
       Enum.map(payloads, fn payload ->
         %Payload{
           metadata: %{
             "encoding" => "binary/recorded",
             "endpoint" => context.nexus_endpoint || "",
             "workflow" => context.workflow_id || "",
             "activity" => context.activity_id || ""
           },
           data: Payload.encode(payload)
         }
       end)}
    end

    @impl true
    def decode(payloads, context) do
      send(self(), {:decoded_with, context})

      {:ok,
       Enum.map(payloads, fn
         %Payload{metadata: %{"encoding" => "binary/recorded"}, data: data} ->
           Payload.decode(data)

         payload ->
           payload
       end)}
    end
  end

  defmodule Rpc do
    @moduledoc false
    def intercept(:client_rpc, input, _next, {owner, reply}) do
      send(owner, {:rpc, input.rpc, input.request})
      reply.(input)
    end
  end

  defp connection(reply \\ fn _input -> {:ok, %{}} end) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "test",
      data_converter: Temporal.Common.DataConverter.Default,
      payload_codecs: [Recording],
      interceptors: [{Rpc, {self(), reply}}]
    }
  end

  describe "the context itself" do
    test "names only the operation and the namespace" do
      assert SerializationContext.from_propagated_nexus("default", nil) == nil

      assert %SerializationContext{
               namespace: "default",
               nexus_endpoint: "payments",
               nexus_service: "billing",
               nexus_operation: "charge",
               workflow_id: nil
             } = SerializationContext.from_propagated_nexus("default", @propagated)
    end

    test "a Workflow codec switches to it for outcomes only when the server propagated one" do
      codec = Codec.from_options(namespace: "default", workflow_id: "wf-1")

      assert Codec.for_outcome(codec, nil) == codec

      switched = Codec.for_outcome(codec, @propagated)
      assert switched.serialization_context.nexus_endpoint == "payments"
      assert switched.serialization_context.workflow_id == nil
    end
  end

  describe "a handler-started Workflow" do
    defmodule Target do
      @moduledoc false
      def __temporal_workflow_type__, do: "target"
    end

    defmodule Service do
      @moduledoc false
      use Temporal.Nexus.Service, service: "billing"

      operation("charge", workflow: Target, workflow_id: "charge-1", task_queue: "queue")
    end

    test "the start request records the operation's identity" do
      connection =
        connection(fn _ -> {:ok, %WS.StartWorkflowExecutionResponse{run_id: "run-1"}} end)

      context = %Context{
        namespace: "default",
        endpoint: "payments",
        service: "billing",
        operation: "charge",
        request_id: "request-1",
        links: [],
        client: %Temporal.Client{connection: connection}
      }

      assert {:async, _token} = Service.execute("charge", %{amount: 5}, context)

      assert_receive {:rpc, :start_workflow_execution, request}
      assert request.propagated_nexus_serialization_context == @propagated
    end

    test "a client decodes the result under the identity the server returns" do
      writer = Connection.for_nexus_outcome(connection(), @propagated)
      result = Connection.encode(writer, [:charged])
      assert [%{metadata: %{"endpoint" => "payments", "workflow" => ""}}] = result.payloads

      close = %Temporal.Api.History.V1.HistoryEvent{
        event_id: 5,
        attributes:
          {:workflow_execution_completed_event_attributes,
           %Temporal.Api.History.V1.WorkflowExecutionCompletedEventAttributes{result: result}}
      }

      reader =
        connection(fn %{rpc: :get_workflow_execution_history} ->
          {:ok,
           %WS.GetWorkflowExecutionHistoryResponse{
             history: %Temporal.Api.History.V1.History{events: [close]},
             propagated_nexus_serialization_context: @propagated
           }}
        end)

      handle = WorkflowHandle.new(reader, workflow_id: "charge-1", run_id: "run-1")

      assert {:ok, :charged} = WorkflowHandle.result(handle)
      assert_received {:decoded_with, %{nexus_endpoint: "payments", workflow_id: nil}}
    end

    test "without a propagated identity the result is decoded as the Workflow's" do
      plain = Connection.with_serialization_context(connection(), workflow_id: "wf-1")

      close = %Temporal.Api.History.V1.HistoryEvent{
        event_id: 5,
        attributes:
          {:workflow_execution_completed_event_attributes,
           %Temporal.Api.History.V1.WorkflowExecutionCompletedEventAttributes{
             result: Connection.encode(plain, [:done])
           }}
      }

      reader =
        connection(fn _input ->
          {:ok,
           %WS.GetWorkflowExecutionHistoryResponse{
             history: %Temporal.Api.History.V1.History{events: [close]}
           }}
        end)

      assert {:ok, :done} =
               WorkflowHandle.result(WorkflowHandle.new(reader, workflow_id: "wf-1", run_id: "r"))

      assert_received {:decoded_with, %{nexus_endpoint: nil, workflow_id: "wf-1"}}
    end
  end

  test "an Update outcome is decoded under the identity on the Update response" do
    writer = Connection.for_nexus_outcome(connection(), @propagated)

    reader =
      connection(fn %{rpc: :update_workflow_execution} ->
        {:ok,
         %WS.UpdateWorkflowExecutionResponse{
           update_ref: %UpdateRef{
             workflow_execution: %WorkflowExecution{workflow_id: "wf-1", run_id: "run-1"},
             update_id: "u-1"
           },
           stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
           outcome: %Outcome{value: {:success, Connection.encode(writer, [:approved])}},
           propagated_nexus_serialization_context: @propagated
         }}
      end)

    handle = WorkflowHandle.new(reader, workflow_id: "wf-1", run_id: "run-1")

    assert {:ok, :approved} = WorkflowHandle.execute_update(handle, "approve", [])
    assert_received {:decoded_with, %{nexus_endpoint: "payments", workflow_id: nil}}
  end

  describe "a handler-started standalone Activity" do
    defmodule Echo do
      use Temporal.Activity, name: "outcome-echo"

      @impl true
      def execute([value]), do: value
    end

    defp run(task_fields) do
      connection = connection()

      task =
        struct(
          WS.PollActivityTaskQueueResponse,
          [
            task_token: "token",
            activity_id: "activity-1",
            activity_type: %ActivityType{name: "outcome-echo"},
            input:
              Connection.encode(
                Connection.with_serialization_context(connection,
                  activity_id: "activity-1",
                  activity_type: "outcome-echo",
                  task_queue: "queue"
                ),
                [:ok]
              ),
            attempt: 1
          ] ++ task_fields
        )

      ActivityExecutor.execute(task,
        connection: connection,
        task_queue: "queue",
        activities: %{"outcome-echo" => Echo}
      )

      assert_receive {:rpc, :respond_activity_task_completed, request}
      hd(request.result.payloads).metadata
    end

    test "writes its result under the operation's identity" do
      assert %{"endpoint" => "payments", "activity" => ""} =
               run(propagated_nexus_serialization_context: @propagated)
    end

    test "writes it as the Activity's own otherwise" do
      assert %{"endpoint" => "", "activity" => "activity-1"} = run([])
    end
  end
end
