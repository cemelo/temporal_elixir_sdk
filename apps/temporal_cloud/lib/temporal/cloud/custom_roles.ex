defmodule Temporal.Cloud.CustomRoles do
  @moduledoc "Cloud custom-role administration."

  use Temporal.Cloud.Service

  defcall(:create, :create_custom_role)
  defcall(:get, :get_custom_role)
  defcall(:update, :update_custom_role)
  defcall(:delete, :delete_custom_role)
  defcall(:list_page, :get_custom_roles)

  defstream(:stream, :get_custom_roles, :custom_roles)
end
