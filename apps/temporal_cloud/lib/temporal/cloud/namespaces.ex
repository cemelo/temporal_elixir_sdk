defmodule Temporal.Cloud.Namespaces do
  @moduledoc """
  Cloud Namespace administration: creation, configuration, regions, and failover.

  Mutations return an `AsyncOperation`; the Namespace is not usable until it is fulfilled. Pipe the
  response through `Temporal.Cloud.Service.await/3` to wait.

      {:ok, response} = Namespaces.create(client, namespace_spec)
      {:ok, _operation} = Service.await(client, response)
  """

  use Temporal.Cloud.Service

  defcall(:create, :create_namespace)
  defcall(:get, :get_namespace)
  defcall(:update, :update_namespace)
  defcall(:delete, :delete_namespace)
  defcall(:list_page, :get_namespaces)
  defcall(:rename_custom_search_attribute, :rename_custom_search_attribute)
  defcall(:failover_region, :failover_namespace_region)
  defcall(:add_region, :add_namespace_region)
  defcall(:delete_region, :delete_namespace_region)
  defcall(:update_tags, :update_namespace_tags)
  defcall(:move_to_project, :move_namespace_to_project)
  defcall(:capacity_info, :get_namespace_capacity_info)

  defcall(:create_export_sink, :create_namespace_export_sink)
  defcall(:get_export_sink, :get_namespace_export_sink)
  defcall(:update_export_sink, :update_namespace_export_sink)
  defcall(:delete_export_sink, :delete_namespace_export_sink)
  defcall(:validate_export_sink, :validate_namespace_export_sink)
  defcall(:list_export_sinks_page, :get_namespace_export_sinks)

  defstream(:stream, :get_namespaces, :namespaces)
  defstream(:stream_export_sinks, :get_namespace_export_sinks, :sinks)
end
