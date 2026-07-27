defmodule Temporal.Cloud.Account do
  @moduledoc "Cloud account settings, usage, billing, regions, and audit-log sinks."

  use Temporal.Cloud.Service

  defcall(:get, :get_account)
  defcall(:update, :update_account)
  defcall(:usage, :get_usage)

  defcall(:create_billing_report, :create_billing_report)
  defcall(:get_billing_report, :get_billing_report)

  # `get_regions` returns every region in one response; it has no page token.
  defcall(:list_regions, :get_regions)
  defcall(:get_region, :get_region)

  defcall(:audit_logs_page, :get_audit_logs)
  defcall(:validate_audit_log_sink, :validate_account_audit_log_sink)
  defcall(:create_audit_log_sink, :create_account_audit_log_sink)
  defcall(:get_audit_log_sink, :get_account_audit_log_sink)
  defcall(:list_audit_log_sinks_page, :get_account_audit_log_sinks)
  defcall(:update_audit_log_sink, :update_account_audit_log_sink)
  defcall(:delete_audit_log_sink, :delete_account_audit_log_sink)

  defstream(:stream_audit_logs, :get_audit_logs, :logs)
end
