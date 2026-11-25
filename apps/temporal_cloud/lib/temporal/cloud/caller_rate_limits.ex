defmodule Temporal.Cloud.CallerRateLimits do
  @moduledoc "Cloud caller rate limit administration."

  use Temporal.Cloud.Service

  defcall(:create, :create_caller_rate_limit)
  defcall(:get, :get_caller_rate_limit)
  defcall(:update, :update_caller_rate_limit)
  defcall(:delete, :delete_caller_rate_limit)
  defcall(:list_page, :get_caller_rate_limits)

  defstream(:stream, :get_caller_rate_limits, :caller_rate_limits)
end
