defmodule Temporal.Cloud.Projects do
  @moduledoc """
  Cloud Project administration and project-scoped access.

  A Project groups Namespaces and Nexus Endpoints. Move a resource into one with
  `Temporal.Cloud.Namespaces.move_to_project/3` or
  `Temporal.Cloud.NexusEndpoints.move_to_project/3`.
  """

  use Temporal.Cloud.Service

  defcall(:create, :create_project)
  defcall(:get, :get_project)
  defcall(:update, :update_project)
  defcall(:delete, :delete_project)
  defcall(:list_page, :get_projects)

  defcall(:set_user_access, :set_user_project_access)
  defcall(:set_user_group_access, :set_user_group_project_access)
  defcall(:set_service_account_access, :set_service_account_project_access)

  defcall(:user_assignments_page, :get_user_project_assignments)
  defcall(:user_group_assignments_page, :get_user_group_project_assignments)
  defcall(:service_account_assignments_page, :get_service_account_project_assignments)
  defcall(:scoped_service_accounts_page, :get_project_scoped_service_accounts)

  defstream(:stream, :get_projects, :projects)
  defstream(:stream_user_assignments, :get_user_project_assignments, :users)
  defstream(:stream_user_group_assignments, :get_user_group_project_assignments, :groups)

  defstream(
    :stream_service_account_assignments,
    :get_service_account_project_assignments,
    :service_accounts
  )

  defstream(
    :stream_scoped_service_accounts,
    :get_project_scoped_service_accounts,
    :service_accounts
  )
end
