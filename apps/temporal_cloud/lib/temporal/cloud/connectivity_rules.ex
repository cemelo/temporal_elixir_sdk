defmodule Temporal.Cloud.ConnectivityRules do
  @moduledoc "Cloud connectivity-rule administration."

  use Temporal.Cloud.Service

  defcall(:create, :create_connectivity_rule)
  defcall(:get, :get_connectivity_rule)
  defcall(:delete, :delete_connectivity_rule)
  defcall(:list_page, :get_connectivity_rules)

  defstream(:stream, :get_connectivity_rules, :connectivity_rules)
end
