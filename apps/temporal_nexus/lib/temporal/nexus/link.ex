defmodule Temporal.Nexus.Link do
  @moduledoc """
  Cross-links between a Nexus caller's history and the callee's.

  Without links a cross-namespace Nexus call is a dead end in the UI: you can see that an operation
  was invoked but cannot navigate to the Workflow that served it, or back. Links are what make the
  two histories navigable in both directions.

  ## Two link types, and why the conversion exists

  Nexus and Temporal represent the same link differently, and they are *different protobuf
  messages*:

    * `Temporal.Api.Nexus.V1.Link` is what travels on a Nexus request — a `temporal://` URL plus a
      `type` string naming the Temporal message the URL encodes. Nexus is a generic protocol, so a
      link has to survive as text.
    * `Temporal.Api.Common.V1.Link` is what Temporal history stores — a structured oneof.

  Anything that reads links off a Nexus request and attaches them to a Workflow start must convert
  between the two. Passing the Nexus form straight into a `repeated common.v1.Link` field is not a
  degraded link, it is a protobuf encode failure.

  The `temporal://` URL form and the `type` strings below are what every other SDK parses, so links
  survive an SDK boundary.
  """

  alias Temporal.Api.Common.V1.Link, as: TemporalLink
  alias Temporal.Api.Nexus.V1.Link, as: NexusLink

  @scheme "temporal"

  # protobuf-elixir does not expose nested messages' full names.
  @workflow_event_type "temporal.api.common.v1.Link.WorkflowEvent"
  @nexus_operation_type "temporal.api.common.v1.Link.NexusOperation"

  @event_reference "EventReference"
  @request_id_reference "RequestIdReference"

  @doc "The `type` string identifying a Workflow-event link."
  @spec workflow_event_type() :: String.t()
  def workflow_event_type, do: @workflow_event_type

  @doc "The `type` string identifying a Nexus-operation link."
  @spec nexus_operation_type() :: String.t()
  def nexus_operation_type, do: @nexus_operation_type

  @doc "Builds a link URL referencing a Workflow event."
  @spec to_link(%{
          required(:namespace) => String.t(),
          required(:workflow_id) => String.t(),
          required(:run_id) => String.t(),
          optional(:event_id) => integer() | nil,
          optional(:event_type) => String.t() | nil
        }) :: String.t()
  def to_link(%{namespace: namespace, workflow_id: workflow_id, run_id: run_id} = reference) do
    query =
      [
        {"referenceType", @event_reference},
        {"eventID", reference[:event_id]},
        {"eventType", reference[:event_type]}
      ]
      |> Enum.reject(fn {_key, value} -> is_nil(value) end)
      |> URI.encode_query()

    path =
      "/namespaces/#{encode(namespace)}/workflows/#{encode(workflow_id)}/#{encode(run_id)}/history"

    to_string(%URI{scheme: @scheme, host: "", path: path, query: query})
  end

  @doc """
  Parses a link URL.

  Returns `nil` for anything it does not recognise rather than raising — a future link type must
  not break an existing handler.
  """
  @spec from_link(String.t()) :: map() | nil
  def from_link(url) when is_binary(url) do
    uri = URI.parse(url)

    with @scheme <- uri.scheme,
         ["namespaces", namespace, "workflows", workflow_id, run_id, "history"] <-
           uri.path |> to_string() |> String.split("/", trim: true) do
      params = URI.decode_query(uri.query || "")

      %{
        namespace: URI.decode(namespace),
        workflow_id: URI.decode(workflow_id),
        run_id: URI.decode(run_id),
        event_id: parse_integer(params["eventID"]),
        event_type: params["eventType"]
      }
    else
      _other -> nil
    end
  end

  def from_link(_other), do: nil

  @doc """
  Converts a Nexus link into the Temporal link Workflow history stores.

  Returns `nil` for a link this SDK does not understand — an unknown link type from a newer peer
  must not fail the operation carrying it, since links are navigational metadata.
  """
  @spec to_temporal_link(NexusLink.t()) :: TemporalLink.t() | nil
  def to_temporal_link(%NexusLink{url: url, type: @workflow_event_type}) do
    case workflow_event(url) do
      nil -> nil
      event -> %TemporalLink{variant: {:workflow_event, event}}
    end
  end

  def to_temporal_link(%NexusLink{url: url, type: @nexus_operation_type}) do
    case nexus_operation(url) do
      nil -> nil
      operation -> %TemporalLink{variant: {:nexus_operation, operation}}
    end
  end

  def to_temporal_link(_link), do: nil

  @doc """
  Converts a Temporal link into the Nexus link form that travels on a Nexus request.

  Returns `nil` for a variant with no Nexus representation.
  """
  @spec from_temporal_link(TemporalLink.t()) :: NexusLink.t() | nil
  def from_temporal_link(%TemporalLink{variant: {:workflow_event, event}}) do
    with url when is_binary(url) <- workflow_event_url(event) do
      %NexusLink{url: url, type: @workflow_event_type}
    end
  end

  def from_temporal_link(%TemporalLink{variant: {:nexus_operation, operation}}) do
    with url when is_binary(url) <- nexus_operation_url(operation) do
      %NexusLink{url: url, type: @nexus_operation_type}
    end
  end

  def from_temporal_link(_link), do: nil

  @doc """
  Converts a list of Nexus links, dropping any that cannot be represented.

  Used where links are attached in bulk, such as a Nexus-backed Workflow start.
  """
  @spec to_temporal_links([NexusLink.t()]) :: [TemporalLink.t()]
  def to_temporal_links(links) when is_list(links),
    do: links |> Enum.map(&to_temporal_link/1) |> Enum.reject(&is_nil/1)

  def to_temporal_links(_links), do: []

  @doc "Converts a list of Temporal links, dropping any that cannot be represented."
  @spec from_temporal_links([TemporalLink.t()]) :: [NexusLink.t()]
  def from_temporal_links(links) when is_list(links),
    do: links |> Enum.map(&from_temporal_link/1) |> Enum.reject(&is_nil/1)

  def from_temporal_links(_links), do: []

  defp workflow_event(url) when is_binary(url) do
    uri = URI.parse(url)

    with @scheme <- uri.scheme,
         ["namespaces", namespace, "workflows", workflow_id, run_id, "history"] <-
           uri.path |> to_string() |> String.split("/", trim: true) do
      params = URI.decode_query(uri.query || "")

      %TemporalLink.WorkflowEvent{
        namespace: URI.decode(namespace),
        workflow_id: URI.decode(workflow_id),
        run_id: URI.decode(run_id),
        reference: reference(params)
      }
    else
      _other -> nil
    end
  end

  defp workflow_event(_url), do: nil

  defp reference(%{"referenceType" => @request_id_reference} = params) do
    {:request_id_ref,
     %TemporalLink.WorkflowEvent.RequestIdReference{
       request_id: params["requestID"] || "",
       event_type: event_type(params["eventType"])
     }}
  end

  defp reference(params) do
    {:event_ref,
     %TemporalLink.WorkflowEvent.EventReference{
       event_id: parse_integer(params["eventID"]) || 0,
       event_type: event_type(params["eventType"])
     }}
  end

  defp nexus_operation(url) when is_binary(url) do
    uri = URI.parse(url)

    with @scheme <- uri.scheme,
         ["namespaces", namespace, "nexus-operations", operation_id, run_id, "details"] <-
           uri.path |> to_string() |> String.split("/", trim: true) do
      %TemporalLink.NexusOperation{
        namespace: URI.decode(namespace),
        operation_id: URI.decode(operation_id),
        run_id: URI.decode(run_id)
      }
    else
      _other -> nil
    end
  end

  defp nexus_operation(_url), do: nil

  defp workflow_event_url(%TemporalLink.WorkflowEvent{} = event) do
    if Enum.all?(
         [event.namespace, event.workflow_id, event.run_id],
         &(is_binary(&1) and &1 != "")
       ) do
      path =
        "/namespaces/#{encode(event.namespace)}/workflows/#{encode(event.workflow_id)}" <>
          "/#{encode(event.run_id)}/history"

      to_string(%URI{
        scheme: @scheme,
        host: "",
        path: path,
        query: reference_query(event.reference)
      })
    else
      nil
    end
  end

  defp workflow_event_url(_event), do: nil

  defp nexus_operation_url(%TemporalLink.NexusOperation{} = operation) do
    if Enum.all?(
         [operation.namespace, operation.operation_id, operation.run_id],
         &(is_binary(&1) and &1 != "")
       ) do
      path =
        "/namespaces/#{encode(operation.namespace)}/nexus-operations" <>
          "/#{encode(operation.operation_id)}/#{encode(operation.run_id)}/details"

      to_string(%URI{scheme: @scheme, host: "", path: path, query: nil})
    else
      nil
    end
  end

  defp nexus_operation_url(_operation), do: nil

  defp reference_query({:event_ref, %TemporalLink.WorkflowEvent.EventReference{} = ref}) do
    # Event ID zero is the wire representation of unset.
    [
      {"referenceType", @event_reference},
      {"eventID", if(ref.event_id && ref.event_id > 0, do: ref.event_id)},
      {"eventType", event_type_name(ref.event_type)}
    ]
    |> encode_query()
  end

  defp reference_query({:request_id_ref, %TemporalLink.WorkflowEvent.RequestIdReference{} = ref}) do
    [
      {"referenceType", @request_id_reference},
      {"requestID", if(ref.request_id in [nil, ""], do: nil, else: ref.request_id)},
      {"eventType", event_type_name(ref.event_type)}
    ]
    |> encode_query()
  end

  defp reference_query(_reference), do: nil

  defp encode_query(pairs) do
    pairs
    |> Enum.reject(fn {_key, value} -> is_nil(value) end)
    |> URI.encode_query()
  end

  defp event_type_name(nil), do: nil
  defp event_type_name(:EVENT_TYPE_UNSPECIFIED), do: nil

  defp event_type_name(event_type) when is_atom(event_type) do
    event_type
    |> Atom.to_string()
    |> String.replace_prefix("EVENT_TYPE_", "")
    |> String.split("_")
    |> Enum.map_join(&String.capitalize/1)
  end

  defp event_type_name(_event_type), do: nil

  defp event_type(nil), do: :EVENT_TYPE_UNSPECIFIED

  defp event_type(name) when is_binary(name) do
    atom =
      name
      |> String.replace(~r/([a-z0-9])([A-Z])/, "\\1_\\2")
      |> String.upcase()
      |> then(&("EVENT_TYPE_" <> &1))

    String.to_existing_atom(atom)
  rescue
    ArgumentError -> :EVENT_TYPE_UNSPECIFIED
  end

  defp event_type(_name), do: :EVENT_TYPE_UNSPECIFIED

  defp encode(value), do: URI.encode(to_string(value), &URI.char_unreserved?/1)

  defp parse_integer(nil), do: nil

  defp parse_integer(value) do
    case Integer.parse(value) do
      {integer, ""} -> integer
      _other -> nil
    end
  end
end
