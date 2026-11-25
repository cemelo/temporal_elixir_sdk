defmodule Temporal.Interceptors.OpenTelemetryTest do
  use ExUnit.Case, async: false

  alias Temporal.Common.TraceContext
  alias Temporal.Interceptors.OpenTelemetry

  defmodule TestTracer do
    def set_status(code, message) do
      send(Process.get(:open_telemetry_test_owner), {:tracer_call, :set_status, [code, message]})
      :ok
    end

    def add_event(name, attributes) do
      send(
        Process.get(:open_telemetry_test_owner),
        {:tracer_call, :add_event, [name, attributes]}
      )

      :ok
    end
  end

  setup do
    previous = Application.get_env(:temporal_interceptors_opentelemetry, :tracer)
    Application.put_env(:temporal_interceptors_opentelemetry, :tracer, TestTracer)
    Process.put(:open_telemetry_test_owner, self())

    on_exit(fn ->
      Process.delete(:open_telemetry_test_owner)

      if previous do
        Application.put_env(:temporal_interceptors_opentelemetry, :tracer, previous)
      else
        Application.delete_env(:temporal_interceptors_opentelemetry, :tracer)
      end
    end)

    :ok
  end

  test "preserves successful client interceptor results" do
    input = %{
      rpc: :start_workflow_execution,
      service: :workflow,
      connection: %{namespace: "default"},
      options: []
    }

    assert {:ok, :result} =
             OpenTelemetry.intercept(:client_rpc, input, fn received ->
               assert received == input
               {:ok, :result}
             end)

    assert_receive {:tracer_call, :set_status, [:ok, ""]}
  end

  test "marks returned error tuples without requiring an exception reason" do
    reason = {:transport_failure, String.duplicate("é", 300)}
    result = {:error, reason}

    assert result ==
             OpenTelemetry.intercept(:client_rpc, %{rpc: :poll}, fn _input -> result end)

    assert_receive {:tracer_call, :set_status, [:error, description]}
    assert String.starts_with?(description, "interceptor returned error: ")
    assert byte_size(description) <= 256
    assert String.valid?(description)

    assert_receive {:tracer_call, :add_event, ["error", attributes]}
    assert attributes["error.type"] == "transport_failure"
    assert String.starts_with?(attributes["error.message"], "{:transport_failure, ")
    assert byte_size(attributes["error.message"]) <= 256
    assert String.valid?(attributes["error.message"])
  end

  test "records and reraises interceptor exceptions" do
    assert_raise ArgumentError, "broken operation", fn ->
      OpenTelemetry.intercept(:workflow_execute, %{}, fn _input ->
        raise ArgumentError, "broken operation"
      end)
    end

    assert_receive {:tracer_call, :set_status, [:error, "broken operation"]}
    assert_receive {:tracer_call, :add_event, ["exception", attributes]}

    assert attributes == %{
             "exception.type" => "ArgumentError",
             "exception.message" => "broken operation"
           }
  end

  test "records and reraises throws and exits" do
    Enum.each([throw: {:halt, :now}, exit: :shutdown], fn {kind, reason} ->
      caught =
        case kind do
          :throw ->
            catch_throw(
              OpenTelemetry.intercept(:activity_execute, %{}, fn _input -> throw(reason) end)
            )

          :exit ->
            catch_exit(
              OpenTelemetry.intercept(:activity_execute, %{}, fn _input -> exit(reason) end)
            )
        end

      assert caught == reason

      assert_receive {:tracer_call, :set_status, [:error, failure_description]}
      assert failure_description == "#{kind}: #{inspect(reason)}"

      assert_receive {:tracer_call, :add_event, ["exception", exception_attributes]}

      assert exception_attributes == %{
               "exception.type" => Atom.to_string(kind),
               "exception.message" => inspect(reason)
             }
    end)
  end

  describe "trace context propagation" do
    @traceparent "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

    setup do
      Application.put_env(:temporal_interceptors_opentelemetry, :propagator, fn carrier ->
        [{"traceparent", @traceparent} | carrier]
      end)

      on_exit(fn ->
        Application.delete_env(:temporal_interceptors_opentelemetry, :propagator)
      end)
    end

    test "a Workflow stage writes the payload-valued carrier peers expect" do
      input = %{workflow_type: "wf", args: [], options: [id: "w1"]}

      OpenTelemetry.intercept(:start_workflow, input, fn received ->
        send(self(), {:outbound_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end)

      assert_receive {:outbound_headers, headers}

      assert %{"traceparent" => @traceparent} = headers[TraceContext.header_key()]
    end

    test "the trace header is marked for the client's codecs only when asked" do
      input = %{workflow_type: "wf", args: [], options: [id: "w1", headers: %{"mine" => "kept"}]}

      capture = fn received ->
        send(self(), {:outbound_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end

      OpenTelemetry.intercept(:start_workflow, input, capture)
      assert_receive {:outbound_headers, plain}
      assert is_map(plain[TraceContext.header_key()])
      refute is_struct(plain[TraceContext.header_key()])

      Application.put_env(:temporal_interceptors_opentelemetry, :encode_client_headers, true)

      on_exit(fn ->
        Application.delete_env(:temporal_interceptors_opentelemetry, :encode_client_headers)
      end)

      OpenTelemetry.intercept(:start_workflow, input, capture)
      assert_receive {:outbound_headers, marked}

      # Only this interceptor's header is marked; the application's own is left as written.
      assert %Temporal.Common.Payloads.CodecEncoded{value: %{"traceparent" => @traceparent}} =
               marked[TraceContext.header_key()]

      assert marked["mine"] == "kept"

      # A Workflow-side stage is governed by the Worker's codec_headers option instead.
      OpenTelemetry.intercept(
        :start_activity,
        %{activity_type: "a", args: [], options: []},
        fn received ->
          send(self(), {:workflow_headers, Keyword.fetch!(received.options, :headers)})
          {:ok, :scheduled}
        end
      )

      assert_receive {:workflow_headers, from_workflow}
      refute is_struct(from_workflow[TraceContext.header_key()])
    end

    test "a Nexus stage writes flat string keys, because that header is map<string,string>" do
      input = %{endpoint: "e", service: "s", operation: "o", args: [], options: []}

      OpenTelemetry.intercept(:start_nexus_operation, input, fn received ->
        send(self(), {:nexus_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end)

      assert_receive {:nexus_headers, headers}

      assert headers["traceparent"] == @traceparent
      refute Map.has_key?(headers, TraceContext.header_key())

      for {key, value} <- headers do
        assert is_binary(key) and is_binary(value),
               "a Nexus header must be string->string on the wire, got #{inspect({key, value})}"
      end
    end

    test "a Nexus header survives protobuf encoding" do
      input = %{endpoint: "e", service: "s", operation: "o", args: [], options: []}

      OpenTelemetry.intercept(:start_nexus_operation, input, fn received ->
        send(self(), {:nexus_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end)

      assert_receive {:nexus_headers, headers}

      request = %Temporal.Api.Workflowservice.V1.StartNexusOperationExecutionRequest{
        nexus_header: headers
      }

      assert is_binary(Protobuf.encode(request))
    end

    test "a handler continues the caller's trace rather than starting a detached one" do
      input = %{endpoint: "e", service: "s", operation: "o", args: [], options: []}

      OpenTelemetry.intercept(:start_nexus_operation, input, fn received ->
        send(self(), {:nexus_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end)

      assert_receive {:nexus_headers, headers}

      assert {"traceparent", @traceparent} =
               headers |> TraceContext.fetch_flat() |> List.keyfind("traceparent", 0)
    end

    test "an outbound stage preserves headers the caller already set" do
      input = %{workflow_type: "wf", args: [], options: [headers: %{"user" => "value"}]}

      OpenTelemetry.intercept(:start_workflow, input, fn received ->
        send(self(), {:outbound_headers, Keyword.fetch!(received.options, :headers)})
        {:ok, :started}
      end)

      assert_receive {:outbound_headers, %{"user" => "value"}}
    end

    test "an inbound stage tolerates absent and foreign trace headers" do
      for headers <- [%{}, %{"other" => "value"}, %{TraceContext.header_key() => "not-a-map"}] do
        input = %{args: [], info: %{replaying?: false, headers: headers}}

        assert :ran =
                 OpenTelemetry.intercept(:execute_workflow, input, fn _received -> :ran end)
      end
    end
  end

  describe "replay safety" do
    test "a replaying Workflow stage emits no span" do
      input = %{args: [], replaying?: true, info: %{replaying?: true}}

      assert :ran = OpenTelemetry.intercept(:execute_workflow, input, fn _ -> :ran end)

      refute_receive {:tracer_call, :set_status, _}
    end

    test "a replaying Workflow stage still runs the handler and propagates failures" do
      input = %{args: [], replaying?: true}

      assert_raise RuntimeError, "boom", fn ->
        OpenTelemetry.intercept(:handle_signal, input, fn _ -> raise "boom" end)
      end

      refute_receive {:tracer_call, :add_event, ["exception", _]}
    end

    test "a non-replaying Workflow stage emits a span" do
      input = %{args: [], replaying?: false}

      assert :ran = OpenTelemetry.intercept(:handle_signal, input, fn _ -> :ran end)
      assert_receive {:tracer_call, :set_status, [:ok, ""]}
    end

    test "client and Activity stages emit even when a replay flag leaks in" do
      input = %{rpc: :start_workflow_execution, service: :workflow, replaying?: true}

      assert :ran = OpenTelemetry.intercept(:client_rpc, input, fn _ -> :ran end)
      assert_receive {:tracer_call, :set_status, [:ok, ""]}
    end
  end
end
