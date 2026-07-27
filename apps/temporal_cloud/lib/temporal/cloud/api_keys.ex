defmodule Temporal.Cloud.ApiKeys do
  @moduledoc "Cloud API key administration."

  use Temporal.Cloud.Service

  defcall(:create, :create_api_key)
  defcall(:get, :get_api_key)
  defcall(:update, :update_api_key)
  defcall(:delete, :delete_api_key)
  defcall(:list_page, :get_api_keys)

  defstream(:stream, :get_api_keys, :api_keys)
end
