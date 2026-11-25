defmodule Temporal.Cloud.NexusEndpoints do
  @moduledoc """
  Cloud Nexus Endpoint administration.

  Distinct from `Temporal.Nexus.Endpoint`, which administers Endpoints on a self-hosted cluster
  through the OperatorService. This module talks to the Cloud Operations API.
  """

  use Temporal.Cloud.Service

  defcall(:create, :create_nexus_endpoint)
  defcall(:get, :get_nexus_endpoint)
  defcall(:update, :update_nexus_endpoint)
  defcall(:delete, :delete_nexus_endpoint)
  defcall(:move_to_project, :move_nexus_endpoint_to_project)
  defcall(:list_page, :get_nexus_endpoints)

  defstream(:stream, :get_nexus_endpoints, :endpoints)
end
