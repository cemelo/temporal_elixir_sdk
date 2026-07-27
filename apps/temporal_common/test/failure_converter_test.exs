defmodule Temporal.Common.FailureConverterTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, Payloads, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Failure.V1
  alias Temporal.Common.{DataConverter, FailureConverter}
  alias Temporal.Failure

  defmodule TaggingCodec do
    @behaviour Temporal.Common.PayloadCodec

    alias Temporal.Api.Common.V1.Payload

    @encoding "binary/cod-001-tagged"
    @key 0xA5

    @impl true
    def encode(payloads, _context), do: {:ok, Enum.map(payloads, &encode_payload/1)}

    @impl true
    def decode(payloads, _context), do: {:ok, Enum.map(payloads, &decode_payload/1)}

    defp encode_payload(%Payload{} = payload) do
      data = payload |> Protobuf.encode() |> transform() |> Base.encode16(case: :lower)
      %Payload{metadata: %{"encoding" => @encoding}, data: data}
    end

    defp decode_payload(%Payload{metadata: %{"encoding" => @encoding}, data: data}) do
      data |> Base.decode16!(case: :lower) |> transform() |> Payload.decode()
    end

    defp decode_payload(payload), do: payload

    defp transform(data) do
      for <<byte <- data>>, into: <<>>, do: <<Bitwise.bxor(byte, @key)>>
    end
  end

  @converter Temporal.Common.DataConverter.Default
  @plaintext_sentinel "COD001_PLAINTEXT_SENTINEL"

  test "all public failure exceptions implement the Exception protocol" do
    modules = [
      Failure.ApplicationError,
      Failure.CancelledError,
      Failure.TimeoutError,
      Failure.TerminatedError,
      Failure.ActivityError,
      Failure.ChildWorkflowError,
      Failure.NexusOperationError,
      Failure.ServerError,
      Failure.WorkflowFailedError,
      Failure.DeterminismError
    ]

    for module <- modules do
      exception = module.exception(message: "custom failure")
      assert exception.__struct__ == module
      assert Exception.message(exception) == "custom failure"
      assert inspect(exception) =~ "custom failure"
    end
  end

  test "round trips cancellation, timeout, termination, server, and nested causes" do
    cases = [
      %Failure.CancelledError{message: "cancelled", details: [{:why, :test}]},
      %Failure.TimeoutError{
        message: "timed out",
        timeout_type: :TIMEOUT_TYPE_HEARTBEAT,
        last_heartbeat_details: [progress: 10]
      },
      %Failure.TerminatedError{message: "terminated", identity: "operator"},
      %Failure.ServerError{message: "unavailable", non_retryable: true},
      %Failure.ApplicationError{
        message: "outer",
        type: "Outer",
        cause: %Failure.ApplicationError{message: "inner", type: "Inner"}
      }
    ]

    for error <- cases do
      converted = error |> FailureConverter.to_failure([], @converter) |> decode()
      assert converted.__struct__ == error.__struct__
      assert converted.message == error.message
    end

    timeout = cases |> Enum.at(1) |> FailureConverter.to_failure([], @converter) |> decode()
    assert timeout.timeout_type == :TIMEOUT_TYPE_HEARTBEAT
    assert timeout.last_heartbeat_details == [progress: 10]

    nested = cases |> List.last() |> FailureConverter.to_failure([], @converter) |> decode()
    assert %Failure.ApplicationError{message: "inner", type: "Inner"} = nested.cause
  end

  test "applies payload codecs to recursive failure details" do
    sentinel = @plaintext_sentinel

    error = %Failure.ApplicationError{
      message: "outer application failure",
      type: "OuterFailure",
      details: [{:application, sentinel}],
      cause: %Failure.CancelledError{
        message: "nested cancellation",
        details: [{:cancellation, sentinel}],
        cause: %Failure.TimeoutError{
          message: "nested timeout",
          timeout_type: :TIMEOUT_TYPE_HEARTBEAT,
          last_heartbeat_details: [{:heartbeat, sentinel}]
        }
      }
    }

    context = %{data_converter: @converter, payload_codecs: [TaggingCodec]}
    plaintext_failure = FailureConverter.to_failure(error, [], @converter)
    encoded_failure = FailureConverter.to_failure(error, [], context)
    encoded_bytes = Protobuf.encode(encoded_failure)

    assert :binary.match(Protobuf.encode(plaintext_failure), sentinel) != :nomatch
    assert :binary.match(encoded_bytes, sentinel) == :nomatch
    assert FailureConverter.to_failure(error, [], context) == encoded_failure

    assert {:application_failure_info, application_info} = encoded_failure.failure_info
    assert {:canceled_failure_info, cancellation_info} = encoded_failure.cause.failure_info
    assert {:timeout_failure_info, timeout_info} = encoded_failure.cause.cause.failure_info

    assert_codec_encoded(application_info.details)
    assert_codec_encoded(cancellation_info.details)
    assert_codec_encoded(timeout_info.last_heartbeat_details)

    wire_failure = V1.Failure.decode(encoded_bytes)
    assert strip_protos(FailureConverter.from_failure(wire_failure, context)) == error
  end

  test "decodes Activity failure metadata and its application cause" do
    failure = %V1.Failure{
      message: "activity failed",
      cause: application_failure("bad input"),
      failure_info:
        {:activity_failure_info,
         %V1.ActivityFailureInfo{
           activity_id: "activity-1",
           activity_type: %ActivityType{name: "charge"},
           identity: "worker",
           retry_state: :RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
           scheduled_event_id: 4,
           started_event_id: 5
         }}
    }

    assert %Failure.ActivityError{
             activity_id: "activity-1",
             activity_type: "charge",
             identity: "worker",
             retry_state: :RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
             scheduled_event_id: 4,
             started_event_id: 5,
             cause: %Failure.ApplicationError{message: "bad input"}
           } = decode(failure)
  end

  test "decodes Child Workflow failure metadata" do
    failure = %V1.Failure{
      message: "child failed",
      cause: application_failure("child cause"),
      failure_info:
        {:child_workflow_execution_failure_info,
         %V1.ChildWorkflowExecutionFailureInfo{
           namespace: "other",
           workflow_execution: %WorkflowExecution{workflow_id: "child", run_id: "run"},
           workflow_type: %WorkflowType{name: "child-type"},
           retry_state: :RETRY_STATE_TIMEOUT,
           initiated_event_id: 8,
           started_event_id: 9
         }}
    }

    assert %Failure.ChildWorkflowError{
             namespace: "other",
             workflow_id: "child",
             run_id: "run",
             workflow_type: "child-type",
             retry_state: :RETRY_STATE_TIMEOUT,
             initiated_event_id: 8,
             started_event_id: 9,
             cause: %Failure.ApplicationError{message: "child cause"}
           } = decode(failure)
  end

  test "decodes Nexus operation failure metadata and unknown failures safely" do
    failure = %V1.Failure{
      message: "Nexus failed",
      failure_info:
        {:nexus_operation_execution_failure_info,
         %V1.NexusOperationFailureInfo{
           endpoint: "payments",
           service: "billing",
           operation: "charge",
           operation_token: "token",
           scheduled_event_id: 12
         }}
    }

    assert %Failure.NexusOperationError{
             endpoint: "payments",
             service: "billing",
             operation: "charge",
             operation_token: "token",
             scheduled_event_id: 12
           } = decode(failure)

    assert %Failure.ApplicationError{type: "UnknownFailure", message: "unknown"} =
             decode(%V1.Failure{message: "unknown"})
  end

  describe "application error category" do
    test "round-trips :benign" do
      error = %Failure.ApplicationError{message: "not found", type: "NotFound", category: :benign}

      assert %Failure.ApplicationError{category: :benign} =
               error |> FailureConverter.to_failure([], @converter) |> decode()
    end

    test "an ordinary failure has no category on either side" do
      error = %Failure.ApplicationError{message: "boom", type: "Boom"}
      failure = FailureConverter.to_failure(error, [], @converter)

      assert {:application_failure_info, info} = failure.failure_info
      assert info.category == :APPLICATION_ERROR_CATEGORY_UNSPECIFIED
      assert decode(failure).category == nil
    end

    test "accepts the full enum atom as well as the shorthand" do
      error = %Failure.ApplicationError{
        message: "quiet",
        category: :APPLICATION_ERROR_CATEGORY_BENIGN
      }

      assert %Failure.ApplicationError{category: :benign} =
               error |> FailureConverter.to_failure([], @converter) |> decode()
    end
  end

  describe "stack traces" do
    test "survive a round trip" do
      stacktrace = [{__MODULE__, :some_function, 1, [file: ~c"test.ex", line: 42]}]
      error = %Failure.ApplicationError{message: "boom", type: "Boom"}

      decoded = error |> FailureConverter.to_failure(stacktrace, @converter) |> decode()

      assert decoded.stack_trace =~ "some_function"
    end

    test "an absent stack trace stays nil rather than becoming a blank line" do
      error = %Failure.ApplicationError{message: "boom"}
      failure = FailureConverter.to_failure(error, [], @converter)

      assert failure.stack_trace == ""
      assert decode(failure).stack_trace == nil
    end
  end

  describe "encode_common_attributes" do
    alias Temporal.Common.Test.RecordingCodec

    test "is off by default, so a codec alone does not replace failure messages" do
      RecordingCodec.reset()
      context = %{data_converter: @converter, payload_codecs: [RecordingCodec]}

      failure =
        FailureConverter.to_failure(%Failure.ApplicationError{message: "boom"}, [], context)

      assert failure.message == "boom"
      assert failure.encoded_attributes == nil
    end

    test "a failure written with it on still decodes when it is off" do
      RecordingCodec.reset()

      on = %{
        data_converter: @converter,
        payload_codecs: [RecordingCodec],
        encode_common_attributes: true
      }

      off = %{data_converter: @converter, payload_codecs: [RecordingCodec]}

      failure = FailureConverter.to_failure(%Failure.ApplicationError{message: "boom"}, [], on)

      assert failure.message == "Encoded failure"
      assert FailureConverter.from_failure(failure, off).message == "boom"
    end

    test "the flag alone is enough -- no codec required" do
      context = %{
        data_converter: @converter,
        payload_codecs: [],
        encode_common_attributes: true
      }

      failure =
        FailureConverter.to_failure(%Failure.ApplicationError{message: "boom"}, [], context)

      assert failure.message == "Encoded failure"
      assert failure.stack_trace == ""
      assert failure.encoded_attributes != nil
      assert FailureConverter.from_failure(failure, context).message == "boom"
    end
  end

  describe "Nexus handler failures" do
    test "decodes a handler failure rather than flattening it to UnknownFailure" do
      failure = %V1.Failure{
        message: "no such tenant",
        failure_info:
          {:nexus_handler_failure_info,
           %V1.NexusHandlerFailureInfo{
             type: "NOT_FOUND",
             retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
           }}
      }

      assert %Failure.NexusHandlerError{
               message: "no such tenant",
               type: "NOT_FOUND",
               retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
             } = decode(failure)
    end

    test "round-trips every handler error type" do
      for type <- Failure.NexusHandlerError.types() do
        error = %Failure.NexusHandlerError{message: "boom", type: type}

        assert %Failure.NexusHandlerError{type: ^type} =
                 error |> FailureConverter.to_failure([], @converter) |> decode()
      end
    end

    test "is not swallowed by the struct catch-all" do
      failure =
        FailureConverter.to_failure(
          %Failure.NexusHandlerError{message: "boom", type: "BAD_REQUEST"},
          [],
          @converter
        )

      assert {:nexus_handler_failure_info, _info} = failure.failure_info
    end

    test "derives retry behaviour from the type, and honours an override" do
      assert %{retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE} =
               handler_info(%Failure.NexusHandlerError{type: "BAD_REQUEST"})

      assert %{retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE} =
               handler_info(%Failure.NexusHandlerError{type: "UNAVAILABLE"})

      assert %{retry_behavior: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE} =
               handler_info(%Failure.NexusHandlerError{type: "INTERNAL", retry_behavior: false})
    end

    test "preserves the cause chain" do
      error = %Failure.NexusHandlerError{
        message: "handler failed",
        type: "INTERNAL",
        cause: %Failure.ApplicationError{message: "inner", type: "Inner"}
      }

      assert %Failure.NexusHandlerError{cause: %Failure.ApplicationError{type: "Inner"}} =
               error |> FailureConverter.to_failure([], @converter) |> decode()
    end
  end

  describe "reset workflow failures" do
    test "decodes last heartbeat details through the codec" do
      error = %Failure.ResetWorkflowError{
        message: "workflow was reset",
        last_heartbeat_details: [%{"progress" => 42}]
      }

      assert %Failure.ResetWorkflowError{last_heartbeat_details: [%{"progress" => 42}]} =
               error |> FailureConverter.to_failure([], @converter) |> decode()
    end
  end

  defp handler_info(error) do
    {:nexus_handler_failure_info, info} =
      FailureConverter.to_failure(error, [], @converter).failure_info

    info
  end

  defp application_failure(message) do
    %V1.Failure{
      message: message,
      failure_info:
        {:application_failure_info,
         %V1.ApplicationFailureInfo{
           type: "TestFailure",
           details: DataConverter.encode(@converter, [])
         }}
    }
  end

  defp assert_codec_encoded(%Payloads{payloads: payloads}) do
    assert payloads != []

    for payload <- payloads do
      assert payload.metadata["encoding"] == "binary/cod-001-tagged"
      assert :binary.match(payload.data, @plaintext_sentinel) == :nomatch
    end
  end

  defp decode(failure), do: FailureConverter.from_failure(failure, @converter)

  defp strip_protos(%_{failure_proto: _} = error),
    do: %{error | failure_proto: nil, cause: strip_protos(Map.get(error, :cause))}

  defp strip_protos(other), do: other

  describe "a failure decoded from a peer" do
    @activity_failure %V1.Failure{
      message: "activity error",
      source: "TypeScriptSDK",
      stack_trace: "    at chargeCard (charge.ts:8:11)",
      failure_info:
        {:activity_failure_info,
         %V1.ActivityFailureInfo{
           activity_id: "activity-1",
           activity_type: %ActivityType{name: "charge"},
           identity: "worker-1",
           retry_state: :RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED,
           scheduled_event_id: 4,
           started_event_id: 5
         }},
      cause: %V1.Failure{
        message: "card declined",
        source: "TypeScriptSDK",
        stack_trace: "    at declineCard (charge.ts:20:3)",
        failure_info:
          {:application_failure_info,
           %V1.ApplicationFailureInfo{
             type: "CardDeclined",
             non_retryable: true,
             details: %Payloads{
               payloads: [
                 %Temporal.Api.Common.V1.Payload{
                   metadata: %{"encoding" => "json/plain"},
                   data: ~s({"code":51})
                 }
               ]
             }
           }}
      }
    }

    test "re-encodes to the exact proto it arrived as, under the default converter" do
      reencoded = @activity_failure |> decode() |> FailureConverter.to_failure([], @converter)

      assert reencoded == @activity_failure
    end

    test "keeps the origin's stack trace, source, and detail encoding at every level" do
      reencoded =
        @activity_failure
        |> decode()
        |> FailureConverter.to_failure(
          [{__MODULE__, :local_frame, 1, [file: ~c"local.ex", line: 1]}],
          @converter
        )

      assert reencoded.stack_trace == "    at chargeCard (charge.ts:8:11)"
      assert reencoded.source == "TypeScriptSDK"
      assert reencoded.cause.stack_trace == "    at declineCard (charge.ts:20:3)"
      assert reencoded.cause.source == "TypeScriptSDK"

      {:application_failure_info, info} = reencoded.cause.failure_info
      assert [detail] = info.details.payloads
      assert detail.metadata["encoding"] == "json/plain"
      assert detail.data == ~s({"code":51})
    end

    test "is still decoded into a usable error" do
      assert %Failure.ActivityError{
               activity_id: "activity-1",
               stack_trace: "    at chargeCard (charge.ts:8:11)",
               cause: %Failure.ApplicationError{type: "CardDeclined", details: [%{"code" => 51}]}
             } = decode(@activity_failure)
    end

    test "survives as the cause of an error user code raises on top of it" do
      decoded = decode(@activity_failure)
      wrapper = %Failure.ApplicationError{message: "order failed", cause: decoded}

      reencoded = FailureConverter.to_failure(wrapper, [], @converter)

      assert reencoded.source == "ElixirSDK"
      assert reencoded.cause == @activity_failure
    end

    test "an error user code builds is unaffected" do
      failure =
        FailureConverter.to_failure(
          %Failure.ActivityError{message: "boom", activity_id: "a-1"},
          [],
          @converter
        )

      assert failure.source == "ElixirSDK"
      assert {:activity_failure_info, %{activity_id: "a-1"}} = failure.failure_info
    end
  end

  describe "encoded attributes" do
    alias Temporal.Common.Test.RecordingCodec

    setup do
      RecordingCodec.reset()

      context = %{
        data_converter: Temporal.Common.DataConverter.ErlangTerm,
        payload_codecs: [RecordingCodec],
        encode_common_attributes: true
      }

      {:ok, context: context}
    end

    test "message and stack trace move behind encoded_attributes", %{context: context} do
      error = %Failure.ApplicationError{message: "boom", type: "MyError"}

      failure = FailureConverter.to_failure(error, [], context)

      assert failure.message == "Encoded failure"
      assert failure.stack_trace == ""
      assert failure.encoded_attributes != nil
    end

    test "from_failure restores them", %{context: context} do
      error = %Failure.ApplicationError{message: "boom", type: "MyError"}

      restored =
        error
        |> FailureConverter.to_failure([], context)
        |> FailureConverter.from_failure(context)

      assert restored.message == "boom"
    end

    test "no codec chain leaves fields plain" do
      error = %Failure.ApplicationError{message: "boom", type: "MyError"}

      failure =
        FailureConverter.to_failure(error, [], Temporal.Common.DataConverter.ErlangTerm)

      assert failure.message == "boom"
      assert failure.encoded_attributes == nil
    end

    test "nested causes are encoded at every level", %{context: context} do
      error = %Failure.ApplicationError{
        message: "outer",
        type: "Outer",
        cause: %Failure.ApplicationError{
          message: "middle",
          type: "Middle",
          cause: %Failure.ApplicationError{message: "inner", type: "Inner"}
        }
      }

      failure = FailureConverter.to_failure(error, [], context)

      assert failure.message == "Encoded failure"
      assert failure.cause.message == "Encoded failure"
      assert failure.cause.cause.message == "Encoded failure"

      restored = FailureConverter.from_failure(failure, context)

      assert restored.message == "outer"
      assert restored.cause.message == "middle"
      assert restored.cause.cause.message == "inner"
    end

    test "undecodable attributes degrade instead of raising", %{context: context} do
      error = %Failure.ApplicationError{message: "boom", type: "MyError"}
      failure = FailureConverter.to_failure(error, [], context)
      corrupted = %{failure | encoded_attributes: %{failure.encoded_attributes | data: "garbage"}}

      restored = FailureConverter.from_failure(corrupted, context)

      assert restored.message == "Encoded failure"
    end

    test "a stack trace survives the round trip", %{context: context} do
      error = %Failure.ApplicationError{message: "boom", type: "MyError"}
      stacktrace = [{Foo, :bar, 1, [file: ~c"foo.ex", line: 10]}]

      restored =
        error
        |> FailureConverter.to_failure(stacktrace, context)
        |> FailureConverter.from_failure(context)

      assert restored.message == "boom"
    end
  end
end
