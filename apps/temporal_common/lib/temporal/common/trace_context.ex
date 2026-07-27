defmodule Temporal.Common.TraceContext do
  @moduledoc """
  Carries distributed-tracing context through Temporal headers.

  There are two header shapes in Temporal, and trace context travels differently in each. Getting
  this wrong does not merely lose a trace — it produces a header no peer can read, or a value the
  protobuf encoder rejects outright.

  ## Workflow and Activity headers — `put/2` and `fetch/1`

  These are `map(String.t() => payload)`. Text-map propagators work on flat string pairs, so the
  propagator's pairs are packed into a single `_tracer-data` entry whose value is one converted
  payload. Every SDK does this; the TypeScript equivalent is `headersWithContext`.

  `_tracer-data` is private: replay comparison strips it before comparing user headers. That
  matters, because every attempt to replay a Workflow produces a *different* span ID — if trace
  context were compared like a user header, simply enabling tracing would make every Workflow
  nondeterministic.

  ## Nexus headers — `put_flat/2` and `fetch_flat/1`

  Nexus headers are `map(String.t() => String.t())` on the wire. There is nowhere to put a payload,
  so the propagator's pairs are spread directly into the header map as `traceparent`, `tracestate`,
  and friends — no `_tracer-data` wrapper. TypeScript's `nexusHeadersWithContext` does the same
  (`{...headers, ...carrier}`), and its extractor treats the whole header map as the carrier.

  Using the payload-valued form on a Nexus header is not a degraded trace, it is a crash: the value
  is a map where the proto demands a string.
  """

  @header "_tracer-data"

  @doc "The private header key trace context travels in for Workflow and Activity headers."
  @spec header_key() :: String.t()
  def header_key, do: @header

  @doc """
  Returns `headers` with the current trace context added, or unchanged when there is none.

  `inject` receives an empty carrier and returns the propagator's key/value pairs.
  """
  @spec put(map(), (list() -> list())) :: map()
  def put(headers, inject) when is_map(headers) and is_function(inject, 1) do
    case normalize(inject.([])) do
      context when map_size(context) == 0 -> headers
      context -> Map.put(headers, @header, context)
    end
  end

  @doc """
  Reads trace context out of `headers`, returning propagator key/value pairs.

  Returns `[]` when the header is absent or malformed, so a missing or foreign header simply means
  "no parent" rather than an error.
  """
  @spec fetch(nil | map()) :: [{String.t(), String.t()}]
  def fetch(nil), do: []

  def fetch(headers) when is_map(headers) do
    case Map.get(headers, @header) do
      context when is_map(context) ->
        for {key, value} <- context,
            is_binary(key) or is_atom(key),
            is_binary(value),
            do: {to_string(key), value}

      _ ->
        []
    end
  end

  def fetch(_headers), do: []

  @doc """
  Returns Nexus `headers` with the current trace context spread in as flat string pairs.

  Unlike `put/2`, the propagator's keys land at the top level rather than nested under
  `_tracer-data`, because Nexus headers carry strings rather than payloads. See the module
  documentation.
  """
  @spec put_flat(map(), (list() -> list())) :: map()
  def put_flat(headers, inject) when is_map(headers) and is_function(inject, 1) do
    Map.merge(headers, normalize(inject.([])))
  end

  @doc """
  Reads trace context out of flat Nexus `headers`.

  The whole header map is the carrier, so every string-valued entry is returned and the propagator
  picks out the keys it understands. Returns `[]` when there is nothing usable, which reads as
  "no parent" rather than an error.
  """
  @spec fetch_flat(nil | map()) :: [{String.t(), String.t()}]
  def fetch_flat(nil), do: []

  def fetch_flat(headers) when is_map(headers) do
    for {key, value} <- headers,
        is_binary(key) or is_atom(key),
        is_binary(value),
        do: {String.downcase(to_string(key)), value}
  end

  def fetch_flat(_headers), do: []

  defp normalize(pairs) when is_list(pairs) do
    Map.new(pairs, fn {key, value} -> {to_string(key), to_string(value)} end)
  end

  defp normalize(_pairs), do: %{}
end
