defmodule Temporal.Cloud.ServiceAccounts do
  @moduledoc "Cloud service-account administration and namespace access."

  use Temporal.Cloud.Service

  defcall(:create, :create_service_account)
  defcall(:get, :get_service_account)
  defcall(:update, :update_service_account)
  defcall(:delete, :delete_service_account)
  defcall(:list_page, :get_service_accounts)
  defcall(:set_namespace_access, :set_service_account_namespace_access)
  defcall(:namespace_assignments, :get_service_account_namespace_assignments)

  defstream(:stream, :get_service_accounts, :service_account)
end
