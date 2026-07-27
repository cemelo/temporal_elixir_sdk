defmodule Temporal.Common.CrossSdkFailureTest do
  @moduledoc """
  Failures written by other SDKs must decode into this SDK's typed errors.

  A failure crosses an SDK boundary whenever an Activity, Child Workflow, or Nexus operation is
  served by a different language than the one that called it — which is most of the reason Temporal
  has a Failure protocol at all. Reading one wrong is silent: an unrecognised variant used to fall
  through to `ApplicationError` typed `"UnknownFailure"`, losing the type and the retry behaviour
  the caller needed.

  Fixtures are proto-JSON, the same encoding the replay fixtures use, so they can be read against
  the protobuf definition rather than trusting one SDK's serialiser.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Failure.V1.Failure, as: Proto
  alias Temporal.Common.{DataConverter, FailureConverter}
  alias Temporal.Failure

  @fixtures __DIR__
            |> Path.join("fixtures/cross_sdk/failures.json")
            |> File.read!()
            |> Jason.decode!()

  defp decode(%{"failure" => failure}) do
    {:ok, proto} = Protobuf.JSON.decode(Jason.encode!(failure), Proto)
    FailureConverter.from_failure(proto, DataConverter.Standard)
  end

  defp fixture(name), do: Enum.find(@fixtures, &(&1["name"] == name))

  test "every fixture decodes to something other than the unknown-failure fallback" do
    for record <- @fixtures do
      decoded = decode(record)

      refute match?(%Failure.ApplicationError{type: "UnknownFailure"}, decoded),
             "#{record["name"]} fell through to the unknown-failure fallback"
    end
  end

  test "an application failure keeps its type, retryability, and stack trace" do
    assert %Failure.ApplicationError{
             message: "order rejected",
             type: "OrderRejected",
             non_retryable: true,
             stack_trace: stack
           } = decode(fixture("application_failure"))

    assert stack =~ "rejectOrder"
  end

  test "a benign category survives" do
    assert %Failure.ApplicationError{category: :benign} =
             decode(fixture("application_failure_benign"))
  end

  test "each variant decodes to its own error type" do
    assert %Failure.TimeoutError{timeout_type: :TIMEOUT_TYPE_START_TO_CLOSE} =
             decode(fixture("timeout_failure"))

    assert %Failure.CancelledError{} = decode(fixture("cancelled_failure"))
    assert %Failure.TerminatedError{} = decode(fixture("terminated_failure"))
    assert %Failure.ServerError{} = decode(fixture("server_failure"))
  end

  test "a cause chain is preserved" do
    assert %Failure.ActivityError{
             activity_id: "activity-1",
             activity_type: "charge",
             retry_state: :RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
             cause: %Failure.ApplicationError{type: "CardDeclined", non_retryable: true}
           } = decode(fixture("activity_failure_with_cause"))
  end

  test "child workflow metadata survives" do
    assert %Failure.ChildWorkflowError{
             namespace: "other",
             workflow_id: "child-1",
             run_id: "run-1",
             workflow_type: "ChildWorkflow"
           } = decode(fixture("child_workflow_failure"))
  end

  test "a Nexus operation failure keeps its addressing" do
    assert %Failure.NexusOperationError{
             endpoint: "payments",
             service: "billing",
             operation: "charge",
             operation_token: "token-1"
           } = decode(fixture("nexus_operation_failure"))
  end

  test "a Nexus handler failure keeps its type and retry behaviour" do
    assert %Failure.NexusHandlerError{
             type: "NOT_FOUND",
             retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
           } = decode(fixture("nexus_handler_failure"))
  end

  test "re-encoding a decoded failure reproduces the peer's proto exactly" do
    stacktrace = [{__MODULE__, :local_frame, 1, [file: ~c"local.ex", line: 1]}]

    for record <- @fixtures do
      decoded = decode(record)
      {:ok, original} = Protobuf.JSON.decode(Jason.encode!(record["failure"]), Proto)

      reencoded = FailureConverter.to_failure(decoded, stacktrace, DataConverter.Standard)

      assert reencoded == original, "#{record["name"]} did not survive re-encode unchanged"
    end
  end

  test "a peer's detail payload keeps its encoding under the SDK's shipping default converter" do
    record = fixture("activity_failure_with_json_details")
    {:ok, original} = Protobuf.JSON.decode(Jason.encode!(record["failure"]), Proto)

    reencoded =
      original
      |> FailureConverter.from_failure(DataConverter.ErlangTerm)
      |> FailureConverter.to_failure([], DataConverter.ErlangTerm)

    {:application_failure_info, info} = reencoded.cause.failure_info
    assert [detail] = info.details.payloads
    assert detail.metadata["encoding"] == "json/plain"
    assert detail.data == ~s({"code":51})
    assert reencoded.source == "TypeScriptSDK"
    assert reencoded.stack_trace == "    at chargeCard (charge.ts:8:11)"
  end
end
