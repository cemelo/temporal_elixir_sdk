defmodule Temporal.Common.NexusHeader do
  @moduledoc """
  Builds the `string => string` header map a Nexus request carries.

  Nexus headers are not Temporal headers. A Temporal Workflow or Activity header maps a name to a
  converted *payload*; a Nexus header maps a name to a plain string, because Nexus is an HTTP-shaped
  protocol whose headers must be readable by handlers that know nothing about Temporal's payload
  encoding. Converting them would produce a header no Nexus handler can read.

  This is the SDK's only Nexus header construction path. Both the client-side
  (`Temporal.Client.Nexus`) and Workflow-side (`Temporal.Workflow.Command`) callers use it, so the
  two cannot drift apart — which is exactly what happened to the Temporal header paths before they
  were consolidated.

  Names are sent as given. Nexus treats header names case-insensitively and handlers normalise on
  receipt — `Temporal.Common.TraceContext.fetch_flat/1` does, as does the TypeScript handler — so
  normalising again on the way out would only risk surprising a handler that matches exactly.
  """

  @doc """
  Normalises `values` into a `string => string` map.

  Raises `ArgumentError` on a value that has no string form. Silently dropping it would be worse:
  the common case is a trace-context header carrying the wrong shape, and a dropped trace header
  fails invisibly at the far end of a distributed call rather than here, where the cause is
  obvious.
  """
  @spec normalize(nil | Enumerable.t()) :: %{optional(String.t()) => String.t()}
  def normalize(nil), do: %{}

  def normalize(values) do
    Map.new(values, fn {key, value} ->
      unless is_binary(key) or is_atom(key) do
        raise ArgumentError,
              "Nexus header names must be strings or atoms, got: #{inspect(key)}"
      end

      name = to_string(key)

      unless is_binary(value) or (is_atom(value) and not is_nil(value)) or is_number(value) do
        raise ArgumentError,
              "Nexus header #{inspect(key)} must be a string, got: #{inspect(value)}. " <>
                "Nexus headers are plain strings on the wire; a map or struct cannot be sent. " <>
                "If this is trace context, inject it with Temporal.Common.TraceContext.put_flat/2 " <>
                "rather than put/2 -- the latter builds the payload-valued form Workflow headers use."
      end

      {name, to_string(value)}
    end)
  end
end
