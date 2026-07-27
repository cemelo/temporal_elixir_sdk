defmodule Temporal.Client.Interception do
  @moduledoc """
  Operation-specific interception stages for client calls.

  A `:client_rpc` interceptor sees the generated request struct after conversion, which is the
  wrong level for most cross-cutting concerns: headers, arguments, and options have already been
  encoded into protobuf by then. These stages run *before* conversion, so an interceptor can read
  and rewrite what the caller actually passed.

  Each stage receives a map with `:connection` plus the operation's own fields, and returns the
  operation's result. Rewriting `:args`, `:options`, or an operation-specific field changes what
  the SDK sends; returning a different result short-circuits the call entirely.

  | Stage | Fields besides `:connection` |
  | --- | --- |
  | `:start_workflow` | `:workflow_type`, `:args`, `:options` |
  | `:signal_workflow` | `:workflow_id`, `:run_id`, `:signal_name`, `:args`, `:options` |
  | `:query_workflow` | `:workflow_id`, `:run_id`, `:query_type`, `:args`, `:options` |
  | `:start_update` | `:workflow_id`, `:run_id`, `:update_name`, `:args`, `:options` |
  | `:cancel_workflow` | `:workflow_id`, `:run_id`, `:options` |
  | `:terminate_workflow` | `:workflow_id`, `:run_id`, `:reason`, `:details`, `:options` |
  | `:signal_with_start` | `:workflow_type`, `:args`, `:signal_name`, `:signal_args`, `:options` |
  | `:start_update_with_start` | `:workflow_type`, `:args`, `:update_name`, `:update_args`, `:options` |
  | `:describe_workflow` | `:workflow_id`, `:run_id`, `:options` |
  | `:create_schedule` | `:schedule_id`, `:schedule`, `:options` |
  | `:start_activity` | `:activity_type`, `:args`, `:options` |
  | `:activity_result` | `:activity_id`, `:run_id`, `:options` |
  | `:describe_activity` | `:activity_id`, `:run_id`, `:options` |
  | `:cancel_activity` | `:activity_id`, `:run_id`, `:reason`, `:options` |
  | `:terminate_activity` | `:activity_id`, `:run_id`, `:reason`, `:options` |
  | `:list_activities` | `:query`, `:options` |
  | `:count_activities` | `:query`, `:options` |
  | `:start_nexus_operation` | `:endpoint`, `:service`, `:operation`, `:input`, `:options` |
  | `:nexus_operation_result` | `:operation_id`, `:run_id`, `:options` |
  | `:describe_nexus_operation` | `:operation_id`, `:run_id`, `:options` |
  | `:cancel_nexus_operation` | `:operation_id`, `:run_id`, `:reason`, `:options` |
  | `:terminate_nexus_operation` | `:operation_id`, `:run_id`, `:reason`, `:options` |
  | `:list_nexus_operations` | `:query`, `:options` |
  | `:count_nexus_operations` | `:query`, `:options` |

  Interceptors are configured on the `Temporal.Client.Connection` and share their list with
  `:client_rpc`; an interceptor that does not handle a stage simply calls `next`.
  """

  alias Temporal.Common.Interceptor

  @doc """
  Runs `fun` as the terminal stage of `operation`, giving interceptors the semantic input first.
  """
  @spec call(struct(), atom(), map(), (map() -> result)) :: result when result: term()
  def call(connection, operation, input, fun) do
    Interceptor.call(
      connection.interceptors,
      operation,
      Map.put(input, :connection, connection),
      fun
    )
  end
end
