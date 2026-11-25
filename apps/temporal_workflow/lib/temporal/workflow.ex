defmodule Temporal.Workflow do
  @moduledoc """
  Defines deterministic Temporal Workflows and exposes Workflow-only APIs.

  Workflow code is replayed from persisted Event History on every Workflow Task. Do not call
  side-effecting or nondeterministic functions directly; use this module's timer, Activity,
  child, marker, time, random, and UUID APIs.
  """

  alias Temporal.Workflow.Runtime

  defmacro __using__(options \\ []) do
    quote bind_quoted: [options: options] do
      @behaviour Temporal.Workflow.Definition
      @temporal_workflow_type Keyword.get(options, :name, inspect(__MODULE__))
      @temporal_versioning_behavior Keyword.get(options, :versioning_behavior)

      def __temporal_workflow_type__, do: @temporal_workflow_type

      @doc """
      This Workflow's Worker Versioning behaviour, or `nil` to use the Worker's default.

      Set with `use Temporal.Workflow, versioning_behavior: :pinned`. Under Worker Versioning a
      Workflow that declares nothing and has no Worker default is a configuration error — see
      `Temporal.Worker.DeploymentOptions`.
      """
      def __temporal_versioning_behavior__, do: @temporal_versioning_behavior

      defoverridable __temporal_workflow_type__: 0, __temporal_versioning_behavior__: 0
    end
  end

  defdelegate info(), to: Runtime
  defdelegate replaying?(), to: Runtime
  defdelegate replaying_history_events?(), to: Runtime
  defdelegate cancellation_requested?(), to: Runtime
  defdelegate cancel_scope(scope), to: Runtime
  defdelegate get_state(), to: Runtime
  defdelegate put_state(value), to: Runtime
  defdelegate update_state(fun), to: Runtime
  defdelegate now(), to: Runtime
  defdelegate uuid4(), to: Runtime
  defdelegate uuid4(options), to: Runtime
  defdelegate random(), to: Runtime
  defdelegate random(range_or_options), to: Runtime
  defdelegate random(range_or_max, options), to: Runtime
  defdelegate side_effect(fun), to: Runtime
  defdelegate sink(fun), to: Runtime
  defdelegate patched?(patch_id), to: Runtime
  defdelegate deprecate_patch(patch_id), to: Runtime

  defdelegate start_activity(activity, args, options \\ []), to: Runtime
  defdelegate execute_activity(activity, args, options \\ []), to: Runtime

  @doc """
  Runs a local Activity and returns a resolved Future.

  The Activity executes inside the current Workflow Task, in a process of its own, and its outcome
  is recorded as a marker so replay never re-runs it. Requires `:start_to_close_timeout` or
  `:schedule_to_close_timeout`. See `Temporal.Workflow.LocalActivity.Context`.
  """
  defdelegate start_local_activity(activity, args, options \\ []), to: Runtime

  @doc """
  Runs a local Activity and awaits its result.

  Equivalent to `start_local_activity/3` followed by `await/1`.
  """
  defdelegate execute_local_activity(activity, args, options \\ []), to: Runtime

  defdelegate cancel(future), to: Runtime

  defdelegate start_timer(duration, options \\ []), to: Runtime
  defdelegate sleep(duration, options \\ []), to: Runtime
  defdelegate start_child(workflow, args, options), to: Runtime
  defdelegate execute_child(workflow, args, options), to: Runtime
  defdelegate external_handle(workflow_id, run_id \\ "", options \\ []), to: Runtime
  defdelegate signal_external(handle, signal, args \\ [], options \\ []), to: Runtime
  defdelegate cancel_external(handle, options \\ []), to: Runtime
  defdelegate start_nexus(endpoint, service, operation, input, options \\ []), to: Runtime

  defdelegate signal_with_start(workflow, workflow_args, signal, signal_args, options),
    to: Runtime

  defdelegate await(future), to: Runtime
  defdelegate await_all(futures), to: Runtime
  defdelegate await_any(futures), to: Runtime
  defdelegate condition(predicate), to: Runtime
  defdelegate condition(predicate, timeout), to: Runtime

  defdelegate set_signal_handler(name, handler, options \\ []), to: Runtime
  defdelegate set_query_handler(name, handler, options \\ []), to: Runtime
  defdelegate set_update_handler(name, handler, options \\ []), to: Runtime
  defdelegate set_default_signal_handler(handler), to: Runtime
  defdelegate set_default_query_handler(handler), to: Runtime
  defdelegate set_default_update_handler(handler, options \\ []), to: Runtime

  defdelegate upsert_search_attributes(attributes), to: Runtime
  defdelegate upsert_memo(memo), to: Runtime
  defdelegate continue_as_new(args \\ [], options \\ []), to: Runtime
  defdelegate all_handlers_finished?(), to: Runtime
  defdelegate current_update_info(), to: Runtime
  defdelegate set_current_details(details), to: Runtime
  defdelegate current_details(), to: Runtime
  defdelegate unfinished_handlers(), to: Runtime
  defdelegate cancel_workflow(details \\ []), to: Runtime
  defdelegate fail_workflow(error), to: Runtime

  @doc """
  Runs `fun` in a cancellation scope.

  Operations started inside belong to the scope, so cancelling it requests cancellation of all of
  them. With `timeout:`, returns `{:ok, result}` or `{:error, :timeout}`:

      case Workflow.cancellation_scope([timeout: {30, :second}], fn ->
             Workflow.execute_activity(SlowThing, [arg])
           end) do
        {:ok, result} -> result
        {:error, :timeout} -> fallback()
      end
  """
  def cancellation_scope(options \\ [], fun),
    do: Temporal.Workflow.CancellationScope.run(options, fun)

  @doc "Runs `fun` where no outer cancellation can reach it."
  def non_cancellable(fun), do: Temporal.Workflow.CancellationScope.non_cancellable(fun)
end
