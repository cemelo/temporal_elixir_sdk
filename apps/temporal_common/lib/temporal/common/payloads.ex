defmodule Temporal.Common.Payloads do
  @moduledoc """
  Builders for payload-backed Temporal common types.

  The three payload-bearing common types are deliberately *not* interchangeable, and each function
  here documents which contract it implements:

    * `memo/2` runs the data converter and the payload codec chain — Memo is user data;
    * `header/2` runs neither by default, using `Temporal.Common.DataConverter.Header` instead —
      Header is infrastructure metadata that a peer or a codec-less reader must be able to read
      (a Worker can opt in to the codec chain with `:codec_headers`); and
    * `Temporal.Common.SearchAttributes` is always JSON and never the codec — the server indexes it.

  Getting one of these wrong is silent rather than loud, which is why they live together with the
  reasoning attached.
  """

  defmodule CodecEncoded do
    @moduledoc false
    defstruct [:value]
  end

  alias Temporal.Common.{ConversionContext, DataConverter}
  alias Temporal.Api.Common.V1.{Header, Memo, Payloads}

  @header_converter DataConverter.Header

  def encode(values, converter \\ DataConverter.default()),
    do: DataConverter.encode(converter, List.wrap(values))

  def decode(payloads, converter \\ DataConverter.default()),
    do: DataConverter.decode(converter, payloads)

  @doc """
  Builds a `Memo`, routing every value through the data converter *and* the payload codec chain.

  Memo is codec-encoded; `header/2` deliberately is not. See the note there.

  This is the SDK's single Memo encode implementation, and `decode_memo/2` its single inverse.
  Call sites should converge here rather than assembling `%Memo{fields: ...}` by hand: a Memo built
  without the codec chain is unreadable to the `describe` path, which has always decoded through
  it, and the resulting asymmetry is invisible until someone configures an encryption codec.

  Accepts a map or keyword list of values, keyed by string or atom — keys are stringified, because
  the proto field is `map<string, Payload>`. Also accepts:

    * `nil`, returning `nil`, so a caller with an optional memo needs no clause of its own; and
    * an already-built `%Memo{}`, returned untouched, so a caller who assembled the proto by hand
      (or is forwarding one it read) is never double-encoded.

  """
  @spec memo(nil | Memo.t() | map() | keyword(), ConversionContext.t()) :: nil | Memo.t()
  def memo(values, context \\ DataConverter.default())
  def memo(nil, _context), do: nil
  def memo(%Memo{} = memo, _context), do: memo

  def memo(values, context) do
    fields =
      Map.new(values, fn {key, value} ->
        %Payloads{payloads: [payload]} = ConversionContext.encode(context, [value])
        {to_string(key), payload}
      end)

    %Memo{fields: fields}
  end

  @doc """
  Reverses `memo/2`, returning a map keyed by the memo's string keys.

  `nil` and a Memo with no fields both read as `%{}`, so a caller can pattern-match a map
  unconditionally.

  Unlike `decode_header/2` this *does* raise on a payload the converter cannot read. A memo is user
  data: quietly handing back bytes would let a Workflow act on a value it never actually decoded.
  A header, by contrast, is metadata that a Workflow Task must never be failed over.
  """
  @spec decode_memo(nil | Memo.t() | %{fields: map()}, ConversionContext.t()) :: map()
  def decode_memo(memo, context \\ DataConverter.default())
  def decode_memo(nil, _context), do: %{}
  def decode_memo(%{fields: nil}, _context), do: %{}

  def decode_memo(%{fields: fields}, context) when is_map(fields) do
    Map.new(fields, fn {key, payload} ->
      [value] = ConversionContext.decode(context, %Payloads{payloads: [payload]})
      {key, value}
    end)
  end

  @doc """
  Builds a `Header`, by default applying neither the payload codec chain nor the configured data
  converter.

  A context carrying `codec_headers: true` — set by a Worker's `:codec_headers` option — opts in
  to the codec chain, for deployments that must not leave header values in clear text in Event
  History. Every Worker reading those histories then needs a compatible chain, and
  `decode_header/2` under the same option reverses it. Headers supplied through client APIs are
  never encoded, so a codec used this way must pass through payloads it did not encode.

  Header carries trace context (`_tracer-data`) and interceptor metadata that infrastructure must
  be able to read without codec keys — encoding it would break OpenTelemetry propagation. The
  TypeScript SDK makes the same distinction. Do not "fix" this to match `memo/2`.

  For the same reason it does not use the *converter* the connection is configured with either.
  `Temporal.Common.DataConverter.Header` writes JSON wherever JSON is lossless and falls back to
  the native encoding only for values JSON cannot represent — see its moduledoc. Under the SDK
  default converter every header field used to go on the wire as `binary/erlang-term`, so no
  TypeScript, Go, or Java peer could read `_tracer-data` and trace propagation ended silently at
  the language boundary. A reader that cannot be assumed to hold codec keys equally cannot be
  assumed to hold an Erlang term decoder.

  This is the SDK's **only** Header encode implementation, and `decode_header/2` is its only
  inverse. Both are used by `Temporal.Client.Workflow`, `Temporal.Client.WorkflowHandle`,
  `Temporal.Client.Activity`, `Temporal.Client.Schedule.Spec`, `Temporal.Workflow.Command`,
  `Temporal.Workflow.Runtime`, and `Temporal.Activity.Executor`. There were once six separate
  implementations and three of them ran the codec, which is exactly the divergence this prevents.
  Do not add a seventh.

  Accepts the same argument as `memo/2` for call-site symmetry. The context selects only whether
  the codec chain runs, as described above, and supplies its serialization context.
  """
  @spec header(nil | Header.t() | map() | keyword(), ConversionContext.t()) :: nil | Header.t()
  def header(values, context \\ DataConverter.default())
  def header(nil, _context), do: nil
  def header(%Header{} = header, _context), do: header

  def header(values, context) do
    values = Map.new(values)

    marked =
      for {key, %__MODULE__.CodecEncoded{}} <- values, into: MapSet.new(), do: to_string(key)

    fields =
      values
      |> Map.new(fn
        {key, %__MODULE__.CodecEncoded{value: value}} -> {key, value}
        entry -> entry
      end)
      |> then(&DataConverter.encode_map(@header_converter, &1))

    all? = ConversionContext.codec_headers?(context)

    %Header{
      fields:
        Map.new(fields, fn {key, payload} ->
          if all? or MapSet.member?(marked, key),
            do: {key, encode_field!(context, key, payload)},
            else: {key, payload}
        end)
    }
  end

  @doc """
  Marks one header value to be encoded with the payload codecs, whatever the context says.

  For an interceptor that owns a header and wants it protected — tracing context, say — without
  opting every other header in. The receiving Worker needs `codec_headers: true` to read it.
  """
  @spec codec_encoded(term()) :: struct()
  def codec_encoded(value), do: %__MODULE__.CodecEncoded{value: value}

  # A header field is one payload, so a codec that splits or merges payloads cannot be applied
  # to it; say so rather than silently dropping part of the value.
  defp encode_field!(context, key, payload) do
    case ConversionContext.codec(context, :encode, [payload]) do
      {:ok, [encoded]} ->
        encoded

      {:ok, other} ->
        raise ArgumentError,
              "a payload codec must return exactly one payload for header #{inspect(key)}, " <>
                "got #{length(other)}"

      {:error, reason} ->
        raise ArgumentError,
              "payload codec failed to encode header #{inspect(key)}: #{inspect(reason)}"
    end
  end

  @doc """
  Runs the codec chain's decode over a `Header`'s fields, returning a `Header`.

  A no-op unless the context opted in with `codec_headers: true`. Never raises: a field the chain
  cannot decode is left as it arrived, because clients do not encode the headers they supply and a
  Worker that turned the option on still has to read them.
  """
  @spec codec_decode_header(nil | Header.t() | %{fields: map()}, ConversionContext.t()) ::
          nil | Header.t() | %{fields: map()}
  def codec_decode_header(%{fields: fields} = header, context) when is_map(fields) do
    if ConversionContext.codec_headers?(context) do
      %{
        header
        | fields: Map.new(fields, fn {key, payload} -> {key, decode_field(context, payload)} end)
      }
    else
      header
    end
  end

  def codec_decode_header(header, _context), do: header

  defp decode_field(context, payload) do
    case ConversionContext.codec(context, :decode, [payload]) do
      {:ok, [decoded]} -> decoded
      _undecodable -> payload
    end
  rescue
    _error -> payload
  end

  @doc """
  Reverses `header/2`.

  Never raises. A field carrying an encoding this converter does not own comes back as a
  `Temporal.Common.RawValue` holding the original bytes, so an interceptor that *does* understand
  it can still act, and a header written under a different contract cannot fail a Workflow Task.
  That matters for Workflows already in flight: their headers were written through the codec before
  headers stopped being codec-encoded, and raising on them would make those executions permanently
  unreplayable.

  Reads with `Temporal.Common.DataConverter.Header` for the same reason `header/2` writes with it,
  and that converter accepts every encoding either side has ever written — `binary/erlang-term`
  from before headers became JSON, and the standard JSON-family encodings from every peer.
  """
  @spec decode_header(nil | Header.t() | %{fields: map()} | term(), ConversionContext.t()) ::
          map()
  def decode_header(header, context \\ DataConverter.default())
  def decode_header(nil, _context), do: %{}

  def decode_header(%{fields: fields} = header, context) when is_map(fields) do
    %{fields: fields} = codec_decode_header(header, context)

    Map.new(fields, fn {key, payload} ->
      value =
        case @header_converter.from_payload(payload) do
          {:ok, decoded} ->
            decoded

          {:error, _reason} ->
            %Temporal.Common.RawValue{data: payload.data, metadata: payload.metadata}
        end

      {key, value}
    end)
  end

  def decode_header(_header, _context), do: %{}

  @doc """
  Builds a `map<string, Payloads>` proto field — each value becoming a one-element `Payloads`.

  That shape appears on Nexus and Update request messages, where a single field carries several
  independently-converted values. It applies the data converter only, never the codec chain, so do
  not reach for it to build a Memo: `memo/2` is the codec-aware builder.

  No production call site uses it today.
  """
  @spec map_payloads(map() | keyword(), module()) :: %{String.t() => Payloads.t()}
  def map_payloads(values, converter \\ DataConverter.default()) do
    Map.new(values, fn {key, value} ->
      {to_string(key), %Payloads{payloads: [DataConverter.encode_one!(converter, value)]}}
    end)
  end
end
