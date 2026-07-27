defmodule Temporal.Common.DataConverter do
  @moduledoc """
  Converts Elixir values to Temporal payloads and failures.

  Implementations must be deterministic. The default `ErlangTerm` converter preserves native
  Elixir values. Configure the `JSON` converter explicitly for payloads that must interoperate
  with SDKs in other languages, or one of the composite chains — `Standard` and
  `StandardWithProtobufs` — when a single converter slot has to serve several encodings.

  ## Optional `c:encodings/0`

  A converter that lists the `"encoding"` metadata values it owns can be a member of a
  `Temporal.Common.DataConverter.Composite` chain. Encoding needs no such declaration: a converter
  already declines a value it cannot represent by answering `{:error, reason}` from
  `c:to_payload/1`. Decoding cannot work the same way, because "try each converter and take the
  first that succeeds" would hand `ErlangTerm` bytes it does not own and run
  `:erlang.binary_to_term/2` over them. So decode dispatches on the declared encoding instead.
  """

  alias Temporal.Api.Common.V1.{Payload, Payloads}

  @callback to_payload(term()) :: {:ok, Payload.t()} | {:error, term()}
  @callback from_payload(Payload.t()) :: {:ok, term()} | {:error, term()}
  @callback encodings() :: [String.t()]

  @optional_callbacks encodings: 0

  @shorthands %{
    standard: __MODULE__.Standard,
    standard_with_protobufs: __MODULE__.StandardWithProtobufs,
    erlang_term: __MODULE__.ErlangTerm,
    json: __MODULE__.JSON,
    protobuf: __MODULE__.Protobuf
  }

  @doc """
  Resolves a converter option to a converter module.

  Accepts either a module — returned unchanged — or one of the shorthand atoms
  #{@shorthands |> Map.keys() |> Enum.sort() |> Enum.map_join(", ", &"`#{inspect(&1)}`")}.
  The two cases never collide: an Elixir module is the atom `:"Elixir.Something"`, and no
  shorthand starts with `Elixir.`.
  """
  @spec resolve(atom()) :: module()
  def resolve(converter) when is_atom(converter) do
    case Atom.to_string(converter) do
      "Elixir." <> _rest ->
        converter

      _shorthand ->
        Map.get_lazy(@shorthands, converter, fn ->
          known = @shorthands |> Map.keys() |> Enum.sort() |> Enum.map_join(", ", &inspect/1)

          raise ArgumentError,
                "unknown data converter #{inspect(converter)}; expected a module or one of: #{known}"
        end)
    end
  end

  @doc """
  The converter used when a call site is given no `:data_converter`.

  `ErlangTerm` unless the host application overrides it:

      config :temporal_common, data_converter: :standard

  Flipping this default in the SDK itself would silently change the wire format of every existing
  deployment, so it stays native and the composite chains stay opt-in.
  """
  @spec default() :: module()
  def default do
    :temporal_common
    |> Application.get_env(:data_converter, __MODULE__.ErlangTerm)
    |> resolve()
  end

  @spec encode(module(), [term()]) :: Payloads.t()
  def encode(converter, values) when is_list(values) do
    %Payloads{payloads: Enum.map(values, &encode_one!(converter, &1))}
  end

  @spec decode(module(), nil | Payloads.t()) :: [term()]
  def decode(_converter, nil), do: []

  def decode(converter, %Payloads{payloads: payloads}) do
    Enum.map(payloads, &decode_one!(converter, &1))
  end

  @spec encode_one!(module(), term()) :: Payload.t()
  def encode_one!(converter, value) do
    case converter.to_payload(value) do
      {:ok, payload} ->
        payload

      {:error, reason} ->
        raise ArgumentError, "cannot encode Temporal payload: #{inspect(reason)}"
    end
  end

  @spec decode_one!(module(), Payload.t()) :: term()
  def decode_one!(converter, payload) do
    case converter.from_payload(payload) do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise ArgumentError, "cannot decode Temporal payload: #{inspect(reason)}"
    end
  end

  @spec encode_map(module(), map()) :: map()
  def encode_map(converter, values) do
    Map.new(values, fn {key, value} -> {to_string(key), encode_one!(converter, value)} end)
  end

  @spec decode_map(module(), map()) :: map()
  def decode_map(converter, values) do
    Map.new(values, fn {key, value} -> {key, decode_one!(converter, value)} end)
  end
end
