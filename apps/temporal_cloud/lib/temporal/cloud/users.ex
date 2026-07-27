defmodule Temporal.Cloud.Users do
  @moduledoc "Cloud user, user-group, and namespace-access administration."

  use Temporal.Cloud.Service

  defcall(:current_identity, :get_current_identity)

  defcall(:create, :create_user)
  defcall(:get, :get_user)
  defcall(:update, :update_user)
  defcall(:delete, :delete_user)
  defcall(:list_page, :get_users)
  defcall(:set_namespace_access, :set_user_namespace_access)
  defcall(:namespace_assignments, :get_user_namespace_assignments)

  defcall(:create_group, :create_user_group)
  defcall(:get_group, :get_user_group)
  defcall(:update_group, :update_user_group)
  defcall(:delete_group, :delete_user_group)
  defcall(:list_groups_page, :get_user_groups)
  defcall(:set_group_namespace_access, :set_user_group_namespace_access)
  defcall(:add_group_member, :add_user_group_member)
  defcall(:remove_group_member, :remove_user_group_member)
  defcall(:list_group_members_page, :get_user_group_members)
  defcall(:group_namespace_assignments, :get_user_group_namespace_assignments)

  defstream(:stream, :get_users, :users)
  defstream(:stream_groups, :get_user_groups, :groups)
  defstream(:stream_group_members, :get_user_group_members, :members)
end
