defmodule Temporal.Interceptors.OpenTelemetry do
  @moduledoc """
  OpenTelemetry spans for client, Workflow, and Activity operations.

  Nexus operations are instrumented on both sides: `:start_nexus_operation` on the caller and
  `:execute_nexus_operation` / `:cancel_nexus_operation` on the handler, with context carried in
  the request headers so the callee continues the caller's trace instead of starting a detached
  one.

  ## Attributes

  Spans carry the cross-SDK attribute names — `temporal.workflow.id`, `temporal.workflow.run_id`,
  `temporal.activity.id`, `temporal.update.id`, `temporal.nexus.*` — so traces are comparable with
  other Temporal SDKs. Payload contents are never attached: arguments and results are exactly what
  the payload codec exists to protect, and putting them on a span would route them around it to the
  tracing backend in plaintext.

  ## Continue-as-new

  A Workflow that continues as new hourly would otherwise produce a disconnected trace per run.
  The `:continue_as_new` stage injects context into the successor, linked as a sibling rather than
  nested — nesting would grow span depth without bound for a long-lived continued Workflow.

  ## Trace context propagation

  Outbound stages inject the current trace context into the operation's Temporal headers, and
  inbound stages extract it so the Workflow or Activity span continues the caller's trace rather
  than starting a detached one. Context travels in the private `_tracer-data` header — see
  `Temporal.Common.TraceContext`.

  ## Encoding the trace header

  By default the trace header is written in clear text, so it can be read without codec keys.
  Setting

      config :temporal_interceptors_opentelemetry, encode_client_headers: true

  makes client-side stages run this interceptor's own header — and only that header — through
  the client's payload codecs. Workers that should continue the trace then need
  `codec_headers: true`; a Worker without it sees an undecoded header and starts a new trace.
  Headers a Workflow emits are governed by the Worker's `:codec_headers` option, not by this.

  ## Replay safety

  A Workflow Task is executed again for every replay, and each replay would otherwise emit a fresh
  span for work that already happened — inflating traces and, worse, producing a different span ID
  for the same logical operation. Workflow-side stages therefore emit no span while
  `Temporal.Workflow.replaying_history_events?/0` is true.

  That predicate is positional, not per-task: a Workflow Task re-runs the Workflow from the top, so
  only the part reproducing already-recorded commands is replay. Work the task does past that point
  is new and does get a span. Query handlers and update validators are live operations and are
  traced, even though they suppress other side effects. Client and Activity stages always emit,
  because they run exactly once.
  """
  @behaviour Temporal.Common.Interceptor

  require OpenTelemetry.Tracer

  alias Temporal.Common.TraceContext

  @description_limit 256

  @outbound [
    :start_workflow,
    :signal_workflow,
    :start_update,
    :start_activity,
    :start_child_workflow,
    :signal_external_workflow,
    :start_nexus_operation,
    :signal_with_start,
    :start_update_with_start,
    :continue_as_new
  ]

  @inbound [
    :execute_workflow,
    :execute_activity,
    :execute_nexus_operation,
    :cancel_nexus_operation
  ]

  # Nexus headers carry flat strings rather than payload-valued `_tracer-data`.
  @nexus_stages [
    :start_nexus_operation,
    :execute_nexus_operation,
    :cancel_nexus_operation
  ]

  @workflow_stages [
    :execute_workflow,
    :handle_signal,
    :handle_query,
    :handle_update,
    :validate_update,
    :start_activity,
    :start_child_workflow,
    :signal_external_workflow,
    :start_nexus_operation,
    :continue_as_new
  ]

  @impl true
  def operations, do: :all

  @impl true
  def intercept(operation, input, next) do
    if replaying?(operation, input) do
      next.(input)
    else
      traced(operation, input, next)
    end
  end

  defp traced(operation, input, next) do
    parent = attach_parent(operation, input)
    name = span_name(operation, input)
    options = %{kind: span_kind(operation), attributes: attributes(operation, input)}

    tracer =
      Application.get_env(:temporal_interceptors_opentelemetry, :tracer, OpenTelemetry.Tracer)

    OpenTelemetry.Tracer.with_span name, options do
      link_predecessor(operation, tracer)
      input = inject_context(operation, input)

      try do
        case next.(input) do
          {:error, reason} = result ->
            record_returned_error(reason, tracer)
            result

          result ->
            tracer.set_status(:ok, "")
            result
        end
      catch
        kind, reason ->
          stacktrace = __STACKTRACE__
          record_exception(kind, reason, tracer)
          :erlang.raise(kind, reason, stacktrace)
      after
        detach_parent(parent)
      end
    end
  end

  # Queries and validators are live even though their read-only context reports `replaying?`.
  defp replaying?(operation, input) when operation in @workflow_stages do
    Map.get(input, :replaying_history_events?, Map.get(input, :replaying?, false)) == true
  end

  defp replaying?(_operation, _input), do: false

  # Linking continued runs avoids unbounded parent-child nesting.
  defp link_predecessor(:continue_as_new, tracer) do
    if function_exported?(tracer, :add_link, 1) do
      case OpenTelemetry.Tracer.current_span_ctx() do
        :undefined -> :ok
        span_ctx -> tracer.add_link(OpenTelemetry.link(span_ctx))
      end
    end

    :ok
  rescue
    # Link failures must not fail the continuing Workflow Task.
    _error -> :ok
  end

  defp link_predecessor(_operation, _tracer), do: :ok

  defp inject_context(operation, input) when operation in @nexus_stages do
    inject = &injector/1
    update_headers(input, &TraceContext.put_flat(&1, inject))
  end

  defp inject_context(operation, input) when operation in @outbound do
    inject = &injector/1
    input = update_headers(input, &TraceContext.put(&1, inject))

    if operation not in @workflow_stages and encode_client_headers?(),
      do: update_headers(input, &encode_trace_header/1),
      else: input
  end

  defp inject_context(_operation, input), do: input

  defp encode_client_headers?,
    do: Application.get_env(:temporal_interceptors_opentelemetry, :encode_client_headers, false)

  # Only this interceptor's own header is marked; headers the application supplied are left as
  # the application wrote them.
  defp encode_trace_header(headers) do
    key = TraceContext.header_key()

    case Map.fetch(headers, key) do
      {:ok, value} -> Map.put(headers, key, Temporal.Common.Payloads.codec_encoded(value))
      :error -> headers
    end
  end

  # Configurable so injection wiring can be tested without an OpenTelemetry SDK.
  defp injector(carrier) do
    case Application.get_env(:temporal_interceptors_opentelemetry, :propagator) do
      nil -> :otel_propagator_text_map.inject(carrier)
      fun when is_function(fun, 1) -> fun.(carrier)
      module when is_atom(module) -> module.inject(carrier)
    end
  end

  defp update_headers(%{options: options} = input, fun) when is_list(options) do
    headers =
      case Keyword.get(options, :headers) do
        nil -> %{}
        headers when is_map(headers) -> headers
        headers when is_list(headers) -> Map.new(headers)
      end
      |> fun.()

    %{input | options: Keyword.put(options, :headers, headers)}
  end

  defp update_headers(input, _fun), do: input

  defp attach_parent(operation, input) when operation in @inbound do
    input
    |> inbound_headers()
    |> inbound_carrier(operation)
    |> extract_carrier()
  end

  defp attach_parent(_operation, _input), do: nil

  defp inbound_carrier(headers, operation) when operation in @nexus_stages,
    do: TraceContext.fetch_flat(headers)

  defp inbound_carrier(headers, _operation), do: TraceContext.fetch(headers)

  defp extract_carrier([]), do: nil

  defp extract_carrier(carrier) do
    token = OpenTelemetry.Ctx.get_current()
    :otel_propagator_text_map.extract(carrier)
    token
  end

  defp detach_parent(nil), do: :ok
  defp detach_parent(token), do: OpenTelemetry.Ctx.attach(token)

  defp inbound_headers(%{info: %{headers: headers}}) when is_map(headers), do: headers
  defp inbound_headers(%{headers: headers}) when is_map(headers), do: headers
  defp inbound_headers(_input), do: nil

  defp record_returned_error(reason, tracer) do
    message = format_reason(reason)
    description = bounded("interceptor returned error: #{message}")

    tracer.set_status(:error, description)

    tracer.add_event("error", %{
      "error.type" => error_type(reason),
      "error.message" => message
    })
  end

  defp record_exception(kind, reason, tracer) do
    message = exception_message(kind, reason)
    description = if kind == :error, do: message, else: "#{kind}: #{message}"

    tracer.set_status(:error, bounded(description))

    tracer.add_event("exception", %{
      "exception.type" => exception_type(kind, reason),
      "exception.message" => message
    })
  end

  defp exception_message(:error, reason) do
    if is_exception(reason),
      do: bounded(Exception.message(reason)),
      else: format_reason(reason)
  end

  defp exception_message(_kind, reason), do: format_reason(reason)

  defp exception_type(:error, %{__struct__: module} = reason) when is_atom(module) do
    if is_exception(reason), do: inspect(module), else: "error"
  end

  defp exception_type(kind, _reason), do: Atom.to_string(kind)

  defp error_type(%{__struct__: module}) when is_atom(module), do: inspect(module)
  defp error_type(reason) when is_atom(reason), do: Atom.to_string(reason)

  defp error_type(reason) when is_tuple(reason) and tuple_size(reason) > 0 do
    case elem(reason, 0) do
      tag when is_atom(tag) -> Atom.to_string(tag)
      _tag -> "tuple"
    end
  end

  defp error_type(reason) when is_binary(reason), do: "string"
  defp error_type(reason) when is_list(reason), do: "list"
  defp error_type(reason) when is_map(reason), do: "map"
  defp error_type(_reason), do: "term"

  defp format_reason(reason) do
    reason
    |> inspect(limit: 10, printable_limit: @description_limit)
    |> bounded()
  end

  defp bounded(value) when byte_size(value) <= @description_limit, do: value

  defp bounded(value) do
    prefix_size = @description_limit - byte_size("...")
    prefix = binary_part(value, 0, prefix_size)
    trim_invalid_suffix(prefix) <> "..."
  end

  defp trim_invalid_suffix(value) do
    if String.valid?(value) do
      value
    else
      trim_invalid_suffix(binary_part(value, 0, byte_size(value) - 1))
    end
  end

  defp span_name(:client_rpc, %{rpc: rpc}), do: "temporal.client.#{rpc}"
  defp span_name(operation, _), do: "temporal.#{operation}"

  defp span_kind(:client_rpc), do: :client
  defp span_kind(operation) when operation in @outbound, do: :producer
  defp span_kind(operation) when operation in @inbound, do: :server
  defp span_kind(_), do: :internal

  # Payload contents may be codec-protected and must never be copied into spans.
  defp attributes(operation, input) do
    info =
      case input do
        %{info: info} when is_map(info) -> info
        _input -> %{}
      end

    namespace =
      case input do
        %{connection: connection, options: options} ->
          Keyword.get(options, :namespace, connection.namespace)

        _input ->
          ""
      end

    workflow_type =
      case Map.get(input, :workflow_type) || Map.get(info, :workflow_type) do
        nil -> nil
        module when is_atom(module) -> inspect(module)
        name -> to_string(name)
      end

    %{}
    |> put_attribute("temporal.namespace", namespace)
    |> put_attribute("temporal.rpc", stringify(Map.get(input, :rpc)))
    |> put_attribute("temporal.service", stringify(Map.get(input, :service)))
    |> put_attribute(
      "temporal.workflow.id",
      Map.get(input, :workflow_id) || Map.get(info, :workflow_id)
    )
    |> put_attribute(
      "temporal.workflow.run_id",
      Map.get(input, :run_id) || Map.get(info, :run_id)
    )
    |> put_attribute("temporal.workflow.type", workflow_type)
    |> put_attribute("temporal.activity.id", Map.get(info, :activity_id))
    |> put_attribute("temporal.activity.type", Map.get(info, :activity_type))
    |> put_attribute("temporal.update.id", Map.get(input, :update_id))
    |> put_attribute(
      "temporal.task_queue",
      Map.get(input, :task_queue) || Map.get(info, :task_queue)
    )
    |> put_attribute("temporal.attempt", Map.get(info, :attempt))
    |> put_nexus_attributes(operation, input)
  end

  defp stringify(nil), do: nil
  defp stringify(value), do: to_string(value)

  defp put_attribute(attributes, _key, nil), do: attributes
  defp put_attribute(attributes, _key, ""), do: attributes
  defp put_attribute(attributes, key, value), do: Map.put(attributes, key, value)

  defp put_nexus_attributes(attributes, operation, input)
       when operation in [
              :start_nexus_operation,
              :execute_nexus_operation,
              :cancel_nexus_operation
            ] do
    attributes
    |> put_attribute("temporal.nexus.endpoint", Map.get(input, :endpoint))
    |> put_attribute("temporal.nexus.service", Map.get(input, :service))
    |> put_attribute("temporal.nexus.operation", Map.get(input, :operation))
  end

  defp put_nexus_attributes(attributes, _operation, _input), do: attributes
end
