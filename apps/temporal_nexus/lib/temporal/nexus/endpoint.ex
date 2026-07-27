defmodule Temporal.Nexus.Endpoint do
  @moduledoc """
  Administration of Nexus Endpoints.

  An Endpoint names a routing target — either a Worker serving a Task Queue in some namespace, or
  an external URL — and is what a caller addresses when it starts a Nexus operation. Endpoints are
  namespace-independent and live on the OperatorService.

      Endpoint.create(client, "payments", worker: [namespace: "default", task_queue: "payments"])

  Updates are optimistic: the server rejects a write whose `version` is not the one that was read.
  `update/3` accepts a function so the current version is carried for you.

  ## Starting operations

  This module administers Endpoints; it does not start operations. Use
  `Temporal.Client.Nexus.start/6` to start one from a client, or
  `Temporal.Workflow.start_nexus/5` from Workflow code.
  """

  alias Temporal.Api.Nexus.V1.{Endpoint, EndpointSpec, EndpointTarget}
  alias Temporal.Api.Operatorservice.V1, as: OS
  alias Temporal.Client.{Connection, Operator}

  @doc """
  Creates an Endpoint.

  `spec` accepts `:name`, `:description`, and exactly one target: `:worker` (with `:namespace` and
  `:task_queue`) or `:external` (with `:url`). A generated `EndpointSpec` is accepted verbatim.
  """
  @spec create(Operator.t(), String.t(), keyword(), keyword()) ::
          {:ok, Endpoint.t()} | {:error, term()}
  def create(client, name, spec \\ [], options \\ []) do
    request = %OS.CreateNexusEndpointRequest{spec: to_spec(client, name, spec)}

    with {:ok, response} <- Operator.create_nexus_endpoint(client, request, options) do
      {:ok, response.endpoint}
    end
  end

  @doc "Fetches an Endpoint by its server-assigned ID."
  @spec get(Operator.t(), String.t(), keyword()) :: {:ok, Endpoint.t()} | {:error, term()}
  def get(client, id, options \\ []) do
    with {:ok, response} <-
           Operator.rpc(client, :get_nexus_endpoint, %OS.GetNexusEndpointRequest{id: id}, options) do
      {:ok, response.endpoint}
    end
  end

  @doc """
  Updates an Endpoint.

  Pass a replacement spec, or a function receiving the current `Endpoint` and returning one.
  Returning `:no_update` skips the RPC. Either way the read version is sent, so a concurrent
  change is rejected rather than silently overwritten.
  """
  @spec update(Operator.t(), String.t(), keyword() | (Endpoint.t() -> term()), keyword()) ::
          {:ok, Endpoint.t()} | {:ok, :no_update} | {:error, term()}
  def update(client, id, spec, options \\ [])

  def update(client, id, updater, options) when is_function(updater, 1) do
    with {:ok, endpoint} <- get(client, id, options) do
      case updater.(endpoint) do
        :no_update -> {:ok, :no_update}
        updated -> write(client, id, endpoint.version, updated, endpoint, options)
      end
    end
  end

  def update(client, id, spec, options) do
    with {:ok, endpoint} <- get(client, id, options) do
      write(client, id, endpoint.version, spec, endpoint, options)
    end
  end

  @doc """
  Deletes an Endpoint.

  The current version is read first so the delete is conditional, unless `:version` is given.
  """
  @spec delete(Operator.t(), String.t(), keyword()) :: {:ok, term()} | {:error, term()}
  def delete(client, id, options \\ []) do
    with {:ok, version} <- resolve_version(client, id, options) do
      Operator.delete_nexus_endpoint(
        client,
        %OS.DeleteNexusEndpointRequest{id: id, version: version},
        options
      )
    end
  end

  @doc """
  Streams Endpoints, following pagination tokens lazily.

  `:name` filters to a single Endpoint by name; `:page_size` bounds each RPC.
  """
  @spec stream(Operator.t(), keyword()) :: Enumerable.t()
  def stream(client, options \\ []) do
    Stream.resource(
      fn -> {:start, <<>>} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          request = %OS.ListNexusEndpointsRequest{
            page_size: Keyword.get(options, :page_size, 100),
            next_page_token: token,
            name: Keyword.get(options, :name, "")
          }

          case Operator.list_nexus_endpoints(client, request, options) do
            {:ok, %{endpoints: endpoints, next_page_token: next}} ->
              {endpoints, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Nexus Endpoints failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc "Finds an Endpoint by name, or `nil`."
  @spec find_by_name(Operator.t(), String.t(), keyword()) :: Endpoint.t() | nil
  def find_by_name(client, name, options \\ []) do
    client
    |> stream(Keyword.put(options, :name, name))
    |> Enum.find(&(&1.spec && &1.spec.name == name))
  end

  defp write(client, id, version, spec, current, options) do
    request = %OS.UpdateNexusEndpointRequest{
      id: id,
      version: version,
      spec: to_spec(client, endpoint_name(spec, current), spec)
    }

    with {:ok, response} <- Operator.update_nexus_endpoint(client, request, options) do
      {:ok, response.endpoint}
    end
  end

  defp endpoint_name(%EndpointSpec{name: name}, _current), do: name
  defp endpoint_name(%Endpoint{spec: %EndpointSpec{name: name}}, _current), do: name

  defp endpoint_name(spec, current) when is_list(spec) or is_map(spec) do
    Keyword.get(normalize(spec) |> Map.to_list(), :name) || current.spec.name
  end

  defp resolve_version(client, id, options) do
    case Keyword.fetch(options, :version) do
      {:ok, version} -> {:ok, version}
      :error -> with({:ok, endpoint} <- get(client, id, options), do: {:ok, endpoint.version})
    end
  end

  defp to_spec(_client, _name, %EndpointSpec{} = spec), do: spec
  defp to_spec(_client, _name, %Endpoint{spec: %EndpointSpec{} = spec}), do: spec

  defp to_spec(client, name, spec) do
    spec = normalize(spec)

    %EndpointSpec{
      name: to_string(Map.get(spec, :name) || name),
      description: description(client, Map.get(spec, :description)),
      target: target(spec)
    }
  end

  defp target(%{target: %EndpointTarget{} = target}), do: target

  defp target(spec) do
    case {Map.get(spec, :worker), Map.get(spec, :external)} do
      {nil, nil} ->
        raise ArgumentError,
              "a Nexus Endpoint needs a :worker or :external target, got: #{inspect(Map.keys(spec))}"

      {worker, nil} ->
        worker = normalize(worker)

        %EndpointTarget{
          variant:
            {:worker,
             %EndpointTarget.Worker{
               namespace: to_string(Map.fetch!(worker, :namespace)),
               task_queue: to_string(Map.fetch!(worker, :task_queue))
             }}
        }

      {nil, external} ->
        external = normalize(external)
        url = if is_binary(external), do: external, else: Map.fetch!(external, :url)
        %EndpointTarget{variant: {:external, %EndpointTarget.External{url: to_string(url)}}}

      {_worker, _external} ->
        raise ArgumentError, "a Nexus Endpoint takes either :worker or :external, not both"
    end
  end

  defp description(_client, nil), do: nil
  defp description(_client, %Temporal.Api.Common.V1.Payload{} = payload), do: payload
  defp description(client, value), do: Connection.encode_one(client.connection, value)

  defp normalize(value) when is_map(value) and not is_struct(value), do: value
  defp normalize(value) when is_list(value), do: Map.new(value)
  defp normalize(value), do: value
end
