defmodule Temporal.Worker.AuditFixesTest do
  @moduledoc """
  Regression cover for defects found comparing this SDK against the TypeScript SDK and `sdk-core`.

  Each test names the defect it guards, because each one was silently wrong rather than failing
  loudly.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Nexus.V1, as: NexusV1
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.{DataConverter, FailureConverter, SearchAttributes}
  alias Temporal.Worker.SlotSupplier

  describe "Nexus handler failures" do
    defmodule FailingService do
      use Temporal.Nexus, service: "audit-nexus"

      def execute("operation-error", _input, _context), do: {:operation_error, "no such customer"}
      def execute("bad-request", _input, _context), do: {:error, %ArgumentError{message: "bad"}}
      def execute("transient", _input, _context), do: {:error, "database unavailable"}
      def execute(_operation, input, _context), do: {:ok, input}
    end

    test "an operation error is terminal for the caller, not a retried task" do
      # Previously every {:error, _} became a task failure, so the server retried forever instead
      # of failing the caller's operation.
      assert {:ok, request} = run_nexus("operation-error")
      assert %WS.RespondNexusTaskCompletedRequest{} = request

      assert {:start_operation, %NexusV1.StartOperationResponse{variant: {:failure, failure}}} =
               request.response.variant

      assert failure.message =~ "no such customer"
      assert {:application_failure_info, info} = failure.failure_info
      assert info.type == "OperationError"
      assert info.non_retryable
    end

    test "an old server still gets the deprecated shape, with a decodable failure" do
      assert {:ok, request} = run_nexus("operation-error", capabilities: false)

      assert {:start_operation,
              %NexusV1.StartOperationResponse{variant: {:operation_error, error}}} =
               request.response.variant

      assert error.operation_state == "failed"
      assert error.failure.message =~ "no such customer"

      assert error.failure.metadata["type"] == "temporal.api.failure.v1.Failure"

      assert {:ok, embedded} =
               Protobuf.JSON.decode(error.failure.details, Temporal.Api.Failure.V1.Failure)

      assert {:application_failure_info, info} = embedded.failure_info
      assert info.type == "OperationError"
      assert info.non_retryable
    end

    test "a handler failure carries the retry behaviour the server needs" do
      assert {:ok, request} = run_nexus("transient")
      assert %WS.RespondNexusTaskFailedRequest{} = request

      assert {:nexus_handler_failure_info, info} = request.failure.failure_info
      assert info.type == "INTERNAL"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
    end

    test "a handler failure reaches an old server through the legacy error field" do
      assert {:ok, request} = run_nexus("transient", capabilities: false)
      assert %WS.RespondNexusTaskFailedRequest{} = request

      assert request.failure == nil
      assert request.error.error_type == "INTERNAL"
      assert request.error.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      assert request.error.failure.metadata["type"] == "temporal.api.failure.v1.Failure"
    end

    test "a bad request is marked non-retryable" do
      assert {:ok, request} = run_nexus("bad-request")
      assert {:nexus_handler_failure_info, info} = request.failure.failure_info
      assert info.type == "BAD_REQUEST"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    defp run_nexus(operation, options \\ []) do
      owner = self()

      responder = fn input ->
        send(owner, {:responded, input.request})
        {:ok, %{}}
      end

      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: DataConverter.Default,
        interceptors: [{__MODULE__.Responder, {owner, responder}}]
      }

      capabilities =
        if Keyword.get(options, :capabilities, true),
          do: %NexusV1.Request.Capabilities{temporal_failure_responses: true}

      task = %WS.PollNexusTaskQueueResponse{
        task_token: "task-token",
        request: %NexusV1.Request{
          capabilities: capabilities,
          variant:
            {:start_operation,
             %NexusV1.StartOperationRequest{
               service: "audit-nexus",
               operation: operation,
               payload: Connection.encode_one(connection, "input")
             }}
        }
      }

      Temporal.Worker.Executor.Nexus.execute(task,
        connection: connection,
        namespace: "default",
        task_queue: "test",
        nexus: %{"audit-nexus" => FailingService}
      )

      assert_receive {:responded, request}
      {:ok, request}
    end
  end

  defmodule Responder do
    def operations, do: [:client_rpc]

    def intercept(:client_rpc, input, _next, {_owner, responder}), do: responder.(input)
  end

  describe "failure round-tripping" do
    test "Activity, Child Workflow, and Nexus failures survive an encode/decode cycle" do
      # Encode previously had no clause for these, so re-raising a caught Activity failure lost its
      # failure info and arrived as a generic ApplicationError.
      errors = [
        %Temporal.Failure.ActivityError{
          message: "activity failed",
          activity_id: "a-1",
          activity_type: "my-activity",
          identity: "worker",
          scheduled_event_id: 5,
          started_event_id: 6
        },
        %Temporal.Failure.ChildWorkflowError{
          message: "child failed",
          namespace: "default",
          workflow_id: "child-1",
          run_id: "run-1",
          workflow_type: "child-workflow",
          initiated_event_id: 4,
          started_event_id: 5
        },
        %Temporal.Failure.NexusOperationError{
          message: "nexus failed",
          endpoint: "endpoint",
          service: "service",
          operation: "operation",
          scheduled_event_id: 7
        }
      ]

      for error <- errors do
        decoded =
          error
          |> FailureConverter.to_failure([], DataConverter.Default)
          |> FailureConverter.from_failure(DataConverter.Default)

        assert decoded.__struct__ == error.__struct__,
               "#{inspect(error.__struct__)} did not round-trip"
      end
    end

    test "an Activity failure keeps its identifying fields" do
      decoded =
        %Temporal.Failure.ActivityError{
          message: "activity failed",
          activity_id: "a-1",
          activity_type: "my-activity"
        }
        |> FailureConverter.to_failure([], DataConverter.Default)
        |> FailureConverter.from_failure(DataConverter.Default)

      assert decoded.activity_id == "a-1"
      assert decoded.activity_type == "my-activity"
    end
  end

  describe "typed Search Attribute decoding" do
    test "a Datetime comes back as a DateTime, not the stored string" do
      key = SearchAttributes.key("When", :datetime)
      moment = ~U[2026-03-01 12:30:00Z]

      decoded =
        %{key => moment}
        |> SearchAttributes.to_proto()
        |> SearchAttributes.from_proto()

      assert %{"When" => %DateTime{} = value} = decoded
      assert DateTime.compare(value, moment) == :eq
    end

    test "a KeywordList round-trips as a list of strings" do
      # Temporal has no DatetimeList type; KeywordList is the only list-valued attribute.
      decoded =
        %{SearchAttributes.key("Tags", :keyword_list) => ["a", "b"]}
        |> SearchAttributes.to_proto()
        |> SearchAttributes.from_proto()

      assert %{"Tags" => ["a", "b"]} = decoded
    end

    test "other types are unaffected" do
      decoded =
        %{
          SearchAttributes.key("Name", :keyword) => "value",
          SearchAttributes.key("Count", :integer) => 7,
          SearchAttributes.key("Flag", :boolean) => true
        }
        |> SearchAttributes.to_proto()
        |> SearchAttributes.from_proto()

      assert %{"Name" => "value", "Count" => 7, "Flag" => true} = decoded
    end
  end

  describe "slot supplier" do
    test "a slot handed to a dead waiter is reclaimed rather than lost" do
      name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
      start_supervised!({SlotSupplier, name: name, slots: 1})

      assert :ok = SlotSupplier.acquire(name)

      # A poller killed mid-queue (which shutdown does) used to take the slot with it.
      waiter = spawn(fn -> SlotSupplier.acquire(name) end)
      wait_until(fn -> %{waiting: 1} = SlotSupplier.status(name) end)
      Process.exit(waiter, :kill)

      SlotSupplier.release(name)

      wait_until(fn ->
        %{reserved: 0, used: 0, waiting: 0, limit: 1} = SlotSupplier.status(name)
      end)

      assert :ok = SlotSupplier.acquire(name)
    end

    test "a live waiter still receives the released slot" do
      name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
      start_supervised!({SlotSupplier, name: name, slots: 1})

      assert :ok = SlotSupplier.acquire(name)
      task = Task.async(fn -> SlotSupplier.acquire(name) end)

      wait_until(fn -> %{waiting: 1} = SlotSupplier.status(name) end)
      SlotSupplier.release(name)

      assert :ok = Task.await(task, 5_000)
    end
  end

  defp wait_until(assertion, attempts \\ 100) do
    assertion.()
  rescue
    error ->
      if attempts > 0 do
        Process.sleep(10)
        wait_until(assertion, attempts - 1)
      else
        reraise error, __STACKTRACE__
      end
  end
end
