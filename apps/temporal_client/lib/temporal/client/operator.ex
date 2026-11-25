defmodule Temporal.Client.Operator do
  @moduledoc "OperatorService client, including search attributes, clusters, namespaces, and Nexus endpoints."

  alias Temporal.Client.{Connection, Error, Service}

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  def rpc(%__MODULE__{connection: connection}, name, request, options \\ []) do
    connection
    |> Service.rpc(:operator, name, request, options)
    |> Error.map(kind: :operator)
  end

  def add_search_attributes(client, request, options \\ []),
    do: rpc(client, :add_search_attributes, request, options)

  def remove_search_attributes(client, request, options \\ []),
    do: rpc(client, :remove_search_attributes, request, options)

  def list_search_attributes(client, request, options \\ []),
    do: rpc(client, :list_search_attributes, request, options)

  def create_nexus_endpoint(client, request, options \\ []),
    do: rpc(client, :create_nexus_endpoint, request, options)

  def update_nexus_endpoint(client, request, options \\ []),
    do: rpc(client, :update_nexus_endpoint, request, options)

  def delete_nexus_endpoint(client, request, options \\ []),
    do: rpc(client, :delete_nexus_endpoint, request, options)

  def list_nexus_endpoints(client, request, options \\ []),
    do: rpc(client, :list_nexus_endpoints, request, options)

  @doc """
  Soft-deletes a Namespace: it stops serving traffic but its data is kept, so it can be brought
  back with `restore_namespace/3`. Takes a `SoftDeleteNamespaceRequest`.
  """
  def soft_delete_namespace(client, request, options \\ []),
    do: rpc(client, :soft_delete_namespace, request, options)

  @doc "Starts restoring a soft-deleted Namespace. Takes a `RestoreNamespaceRequest`."
  def restore_namespace(client, request, options \\ []),
    do: rpc(client, :restore_namespace, request, options)

  @doc """
  Reports the progress of a Namespace restore started by `restore_namespace/3`. Takes a
  `DescribeNamespaceRestoreRequest`.
  """
  def describe_namespace_restore(client, request, options \\ []),
    do: rpc(client, :describe_namespace_restore, request, options)

  @doc "Permanently deletes a Namespace. Takes a `DeleteNamespaceRequest`."
  def delete_namespace(client, request, options \\ []),
    do: rpc(client, :delete_namespace, request, options)
end
