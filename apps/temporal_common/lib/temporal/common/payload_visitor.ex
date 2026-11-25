defmodule Temporal.Common.PayloadVisitor do
  @moduledoc """
  Walks a protobuf message and rewrites the payloads inside it.

  A Workflow Task completion carries payloads in dozens of places — one per command type, plus
  query results and Update messages. This visits them generically, by walking the generated
  structs, so a new command type or field needs no change here.

  Two kinds of payload are left alone:

    * Search Attributes, whose values the server has to be able to index; and
    * Headers, which this SDK treats as infrastructure metadata with their own encoding rules.

  `Google.Protobuf.Any` bodies that name a `temporal.api.*` message — Update acceptances,
  rejections and outcomes travel that way — are decoded, visited, and re-encoded.
  """

  alias Temporal.Api.Common.V1.{Header, Payload, SearchAttributes}

  @typedoc "Where a payload was found: the field names leading to it, outermost first."
  @type path :: [atom() | String.t()]

  @doc """
  Returns `message` with every visited payload replaced by `fun.(payload)`.
  """
  @spec map(term(), (Payload.t() -> Payload.t())) :: term()
  def map(message, fun) when is_function(fun, 1) do
    {mapped, _acc} = map_reduce(message, nil, fn payload, acc -> {fun.(payload), acc} end)
    mapped
  end

  @doc """
  Folds `fun` over every visited payload, in a stable order.
  """
  @spec reduce(term(), acc, (Payload.t(), acc -> acc)) :: acc when acc: term()
  def reduce(message, acc, fun) when is_function(fun, 2) do
    {_message, acc} =
      map_reduce(message, acc, fn payload, acc -> {payload, fun.(payload, acc)} end)

    acc
  end

  @doc """
  Maps and folds in one pass: `fun.(payload, acc)` returns `{replacement, acc}`.
  """
  @spec map_reduce(term(), acc, (Payload.t(), acc -> {Payload.t(), acc})) :: {term(), acc}
        when acc: term()
  def map_reduce(message, acc, fun) when is_function(fun, 2), do: walk(message, acc, fun)

  defp walk(%Payload{} = payload, acc, fun), do: fun.(payload, acc)
  defp walk(%SearchAttributes{} = attributes, acc, _fun), do: {attributes, acc}
  defp walk(%Header{} = header, acc, _fun), do: {header, acc}

  defp walk(%Google.Protobuf.Any{type_url: type_url, value: value} = any, acc, fun) do
    with module when not is_nil(module) <- any_module(type_url),
         {:ok, decoded} <- safe_decode(module, value) do
      {walked, acc} = walk(decoded, acc, fun)
      if walked == decoded, do: {any, acc}, else: {%{any | value: module.encode(walked)}, acc}
    else
      _opaque -> {any, acc}
    end
  end

  defp walk(%module{} = struct, acc, fun) do
    if protobuf?(module) do
      {fields, acc} =
        struct
        |> Map.from_struct()
        |> Enum.sort_by(&elem(&1, 0))
        |> Enum.map_reduce(acc, fn {key, value}, acc ->
          {walked, acc} = walk(value, acc, fun)
          {{key, walked}, acc}
        end)

      {struct(module, fields), acc}
    else
      {struct, acc}
    end
  end

  defp walk(list, acc, fun) when is_list(list), do: Enum.map_reduce(list, acc, &walk(&1, &2, fun))

  defp walk(map, acc, fun) when is_map(map) do
    {entries, acc} =
      map
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map_reduce(acc, fn {key, value}, acc ->
        {walked, acc} = walk(value, acc, fun)
        {{key, walked}, acc}
      end)

    {Map.new(entries), acc}
  end

  # A oneof is carried as `{field, value}`.
  defp walk({tag, value}, acc, fun) when is_atom(tag) do
    {walked, acc} = walk(value, acc, fun)
    {{tag, walked}, acc}
  end

  defp walk(other, acc, _fun), do: {other, acc}

  defp protobuf?(module) do
    case Atom.to_string(module) do
      "Elixir.Temporal.Api." <> _rest -> true
      _other -> false
    end
  end

  defp any_module("type.googleapis.com/temporal.api." <> name) do
    module =
      name
      |> String.split(".")
      |> Enum.map(&Macro.camelize/1)
      |> then(&Module.concat([Temporal, Api | &1]))

    if Code.ensure_loaded?(module) and function_exported?(module, :decode, 1), do: module
  end

  defp any_module(_type_url), do: nil

  defp safe_decode(module, value) do
    {:ok, module.decode(value)}
  rescue
    _error -> :error
  end
end
