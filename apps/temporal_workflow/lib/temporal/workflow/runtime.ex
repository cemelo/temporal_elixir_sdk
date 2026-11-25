defmodule Temporal.Workflow.Runtime do
  @moduledoc false

  alias Temporal.Common.{FailureConverter, Interceptor}
  alias Temporal.Failure.{ApplicationError, CancelledError, DeterminismError}

  alias Temporal.Workflow.{
    Codec,
    Command,
    CommandSignature,
    Context,
    ExternalHandle,
    Future,
    LocalActivity,
    UpdateProtocol
  }

  alias Temporal.Workflow.History.Index
  alias Temporal.Workflow.SystemNexus
  alias Temporal.Api.Query.V1.WorkflowQueryResult

  @process_key {__MODULE__, :state}
  @local_activity_marker "LocalActivity"
  @patch_marker "Version"

  defmodule State do
    @moduledoc false
    defstruct [
      :codec,
      :index,
      :context,
      :module,
      :task_queue,
      :legacy_query,
      :local_activity_hooks,
      :random_state,
      :execution_monitor,
      workflow_task_deadline: :infinity,
      interceptors: [],
      random_streams: %{},
      queries: %{},
      incoming_updates: [],
      external_delivery_order: [],
      commands: [],
      messages: [],
      command_cursor: 0,
      persisted_commands: [],
      counters: %{},
      user_state: nil,
      signal_handlers: %{},
      query_handlers: %{},
      update_handlers: %{},
      default_signal_handler: nil,
      default_query_handler: nil,
      default_update_handler: nil,
      handler_descriptions: %{},
      current_details: nil,
      blocked_at: nil,
      read_only_context: nil,
      replay_only?: false,
      delivered_signals: MapSet.new(),
      delivered_updates: MapSet.new(),
      issued_cancellations: MapSet.new(),
      cancellation_scope_stack: [],
      cancelled_scopes: MapSet.new(),
      scope_members: %{},
      scope_parents: %{},
      scope_cancellable: %{},
      semaphores: %{},
      current_update: nil,
      pending_local_activities: %{},
      resolved_local_activities: %{},
      backoff_local_activities: %{},
      local_activity_requests: %{},
      local_activity_scheduled_at: %{},
      local_activity_order: [],
      in_flight_handlers: %{},
      handler_policies: %{}
    ]
  end

  defmodule Result do
    @moduledoc false
    defstruct commands: [],
              query_results: %{},
              legacy_query_result: nil,
              messages: [],
              blocked?: false

    @type t :: %__MODULE__{}
  end

  @spec run(module(), struct(), [struct()] | struct(), keyword()) ::
          {:ok, Result.t()} | {:error, term(), list()}
  def run(module, task, history, options) do
    codec = Codec.from_options(options)

    index = if match?(%Index{}, history), do: history, else: Index.build(history, codec)

    incoming_updates = incoming_updates(task, index)
    external_delivery_order = external_delivery_order(index, incoming_updates)
    context = context(task, index, codec, options)

    state = %State{
      codec: codec,
      index: index,
      context: context,
      execution_monitor: Keyword.get(options, :execution_monitor),
      workflow_task_deadline: initial_workflow_task_deadline(context),
      module: module,
      task_queue: Keyword.fetch!(options, :task_queue),
      queries: Map.get(task, :queries, %{}) || %{},
      legacy_query: Map.get(task, :query),
      local_activity_hooks: Keyword.get(options, :local_activity_hooks, %{}),
      interceptors: Keyword.get(options, :interceptors, []),
      incoming_updates: incoming_updates,
      external_delivery_order: external_delivery_order,
      persisted_commands: Enum.reverse(index.command_signatures),
      replay_only?: Keyword.get(options, :replay_only, false)
    }

    put_state_struct(state)

    # Libraries that call :rand directly must remain deterministic on replay.
    seed = :erlang.phash2(Map.get(state.context, :run_id), 1_000_000_007)
    :rand.seed(:exsss, {seed, seed + 1, seed + 2})

    outcome =
      try do
        args = start_args(index, codec)
        result = execute_module(module, args)
        validate_replay!()

        resolve_pending_local_activities(:terminal)

        unless Keyword.get(options, :query_only, false) do
          warn_unfinished_handlers("completed")
          append_command(Command.complete(outcome_codec(codec, index), result))
        end

        {:completed, result}
      catch
        {:temporal_blocked, _reason} ->
          resolve_pending_local_activities()
          validate_replay!()
          :blocked

        {:temporal_continue_as_new, args, continue_options} ->
          resolve_pending_local_activities(:terminal)
          validate_replay!()
          warn_unfinished_handlers("continued as new")

          {[args], continue_options} =
            outbound(:continue_as_new, %{args: [args], options: continue_options})

          append_command(
            Command.continue_as_new(
              codec,
              state.context.workflow_type,
              state.task_queue,
              args,
              continue_options
            )
          )

          :continued_as_new

        {:temporal_cancel_workflow, details} ->
          resolve_pending_local_activities(:terminal)
          validate_replay!()
          warn_unfinished_handlers("cancelled")
          append_command(Command.cancel_workflow(codec, details))
          :cancelled

        {:temporal_fail_workflow, error} ->
          resolve_pending_local_activities(:terminal)
          validate_replay!()
          warn_unfinished_handlers("failed")
          append_command(Command.fail(outcome_codec(codec, index), error, []))
          :failed

        :error, %CancelledError{details: details} ->
          resolve_pending_local_activities(:terminal)
          validate_replay!()
          warn_unfinished_handlers("cancelled")
          append_command(Command.cancel_workflow(codec, details))
          :cancelled

        kind, reason ->
          {:execution_error, kind, reason, __STACKTRACE__}
      end

    case outcome do
      {:execution_error, kind, reason, stacktrace} ->
        {:error, {kind, reason}, stacktrace}

      status ->
        state = state_struct!()
        {query_results, legacy_result} = execute_queries(state)

        {:ok,
         %Result{
           commands: Enum.reverse(state.commands),
           query_results: query_results,
           legacy_query_result: legacy_result,
           messages: Enum.reverse(state.messages),
           blocked?: status == :blocked
         }}
    end
  after
    Process.delete(@process_key)
  end

  defp incoming_updates(task, index) do
    task
    |> Map.get(:messages, [])
    |> Kernel.||([])
    |> UpdateProtocol.incoming()
    |> Enum.uniq_by(& &1.protocol_instance_id)
    |> Enum.reject(&Map.has_key?(index.updates, &1.protocol_instance_id))
    |> Enum.with_index()
    |> Enum.map(fn {update, ordinal} ->
      sequencing_event_id = Map.get(update, :sequencing_event_id, 0)

      update
      |> Map.put(:after_command_count, Index.command_count_at(index, sequencing_event_id))
      |> Map.put(:delivery_ordinal, ordinal)
    end)
  end

  defp external_delivery_order(index, incoming_updates) do
    historical =
      Enum.map(index.external_delivery_order, fn delivery ->
        Map.put(delivery, :order_key, {0, delivery.event_id, 0, 0})
      end)

    incoming =
      Enum.map(incoming_updates, fn update ->
        event_id = Map.get(update, :sequencing_event_id, 0)
        ordinal = Map.fetch!(update, :delivery_ordinal)

        order_key =
          if is_integer(event_id) and event_id > 0,
            do: {0, event_id, 1, ordinal},
            else: {1, 0, 1, ordinal}

        %{
          event_id: event_id,
          kind: :update,
          id: update.protocol_instance_id,
          after_command_count: update.after_command_count,
          order_key: order_key
        }
      end)

    Enum.sort_by(historical ++ incoming, & &1.order_key)
  end

  @doc """
  Whether every Signal and Update handler has finished.

  A Workflow that completes or continues-as-new mid-handler silently discards that handler's work,
  and for an Update leaves the caller waiting until it times out. Gate completion on this:

      Workflow.condition(&Workflow.all_handlers_finished?/0)
  """
  @spec all_handlers_finished?() :: boolean()
  def all_handlers_finished?, do: unfinished_handlers() == []

  @doc "Names of handlers still running, for diagnostics."
  @spec unfinished_handlers() :: [String.t()]
  def unfinished_handlers do
    state_struct!().in_flight_handlers
    |> Enum.filter(fn {_name, count} -> count > 0 end)
    |> Enum.map(fn {name, _count} -> name end)
    |> Enum.sort()
  end

  @doc false
  def handler_started(name) do
    update_state_struct(fn state ->
      %{state | in_flight_handlers: Map.update(state.in_flight_handlers, name, 1, &(&1 + 1))}
    end)
  end

  @doc false
  def handler_finished(name) do
    update_state_struct(fn state ->
      %{
        state
        | in_flight_handlers: Map.update(state.in_flight_handlers, name, 0, &max(&1 - 1, 0))
      }
    end)
  end

  @doc false
  def warn_unfinished_handlers(reason) do
    case unfinished_handlers() do
      [] ->
        :ok

      names ->
        abandoned =
          Enum.reject(names, &(Map.get(state_struct!().handler_policies, &1) == :abandon))

        unless abandoned == [] do
          Temporal.Workflow.Logger.warning(
            "Workflow #{reason} with unfinished handlers: #{Enum.join(abandoned, ", ")}. " <>
              "Their work is discarded, and Update callers will wait until they time out. " <>
              "Gate completion on `Temporal.Workflow.all_handlers_finished?/0`, or set " <>
              "`unfinished_policy: :abandon` on the handler to silence this."
          )
        end

        :ok
    end
  end

  @doc false
  def next_semaphore_id, do: next_id(:semaphore, "semaphore")

  @doc false
  def semaphore_available(%{id: id, permits: permits}) do
    permits - Map.get(state_struct!().semaphores, id, 0)
  end

  @doc false
  def try_acquire_semaphore(semaphore) do
    if semaphore_available(semaphore) > 0 do
      take(semaphore)
      true
    else
      false
    end
  end

  @doc false
  def acquire_semaphore(semaphore) do
    condition(fn -> semaphore_available(semaphore) > 0 end)
    take(semaphore)
    :ok
  end

  @doc false
  def release_semaphore(%{id: id}) do
    update_state_struct(fn state ->
      %{state | semaphores: Map.update(state.semaphores, id, 0, &max(&1 - 1, 0))}
    end)

    :ok
  end

  defp take(%{id: id}) do
    update_state_struct(fn state ->
      %{state | semaphores: Map.update(state.semaphores, id, 1, &(&1 + 1))}
    end)

    :ok
  end

  @doc """
  Information about the Update currently being handled, or `nil` outside an Update handler.

  Lets a handler log or branch on which Update it is serving without threading the id through
  every call.
  """
  @spec current_update_info() :: %{id: String.t(), name: String.t()} | nil
  def current_update_info, do: state_struct!().current_update

  @doc """
  Workflow execution metadata.

  `replaying?` is overlaid with the live value rather than the raw per-task flag on the struct, so
  it agrees with `replaying?/0`.
  """
  def info do
    state = state_struct!()
    %{state.context | replaying?: replaying?(state)}
  end

  @doc """
  Whether the code running right now is re-executing work already recorded in history.

  This is *positional*, not per-task. A Workflow Task re-runs the Workflow from the top: the early
  part reproduces commands history already holds, and everything after the last recorded command is
  new. Only the first part is replay. Reporting the whole task as replay -- which is what
  `previous_started_event_id > 0` says -- suppresses every side effect in the new part too, so
  `Temporal.Workflow.Logger`, `Temporal.Workflow.Metrics`, and `sink/1` fell permanently silent
  after the first Workflow Task, including for code that had never run before.

  True inside a query handler or update validator even on a live task: those are read-only
  operations that must not produce side effects. Use `replaying_history_events?/0` when the
  question is "is history being applied" rather than "should I suppress this".
  """
  @spec replaying?() :: boolean()
  def replaying?, do: replaying?(state_struct!())

  @doc """
  Whether history events are being applied right now.

  Differs from `replaying?/0` only inside query handlers and update validators, which are live
  operations even though side effects must be suppressed in them.
  """
  @spec replaying_history_events?() :: boolean()
  def replaying_history_events?, do: replaying_history_events?(state_struct!())

  defp replaying?(%State{read_only_context: :query}), do: true
  defp replaying?(%State{} = state), do: applying_history?(state)

  defp replaying_history_events?(%State{read_only_context: context}) when not is_nil(context),
    do: false

  defp replaying_history_events?(%State{} = state), do: applying_history?(state)

  defp applying_history?(%State{replay_only?: true}), do: true

  # Commandless Workflow Tasks still replay side effects.
  defp applying_history?(%State{} = state),
    do:
      state.context.replaying? and
        (replaying_commands?(state) or match?(%Index{command_signatures: []}, state.index))

  @doc """
  Runs the SDK's own log attributes or metric tags through the matching interception stage.

  `Temporal.Workflow.Logger` and `Temporal.Workflow.Metrics` tag every entry with the execution it
  came from. An interceptor gets to add to — or drop from — that set here, which is the only way
  to attach an attribute to *every* line a Workflow logs without editing the Workflow.

  The stage receives `%{attributes: keyword()}` and returns the keyword list to use. Returning
  something that is not a keyword list is rejected, because a bad interceptor must not be able to
  break logging itself.
  """
  @spec attributes(:log_attributes | :metric_tags, keyword()) :: keyword()
  def attributes(operation, attributes) when operation in [:log_attributes, :metric_tags] do
    result = intercept(operation, %{attributes: attributes}, & &1.attributes)
    if Keyword.keyword?(result), do: result, else: attributes
  end

  def cancellation_requested? do
    state = state_struct!()

    case List.first(state.cancellation_scope_stack) do
      %{id: id, cancellable?: true} ->
        MapSet.member?(state.cancelled_scopes, id) or root_cancellation_requested?(state)

      %{cancellable?: false} ->
        false

      nil ->
        root_cancellation_requested?(state)
    end
  end

  defp root_cancellation_requested?(state) do
    not is_nil(state.index.cancellation) and
      state.command_cursor >= (state.index.cancellation_after_command_count || 0)
  end

  def run_cancellation_scope(scope, fun) do
    ensure_mutable!()

    update_state_struct(fn state ->
      parent = current_scope_id(state)
      scope = %{scope | parent_id: parent}

      %{
        state
        | cancellation_scope_stack: [scope | state.cancellation_scope_stack],
          scope_parents: Map.put(state.scope_parents, scope.id, parent),
          scope_cancellable: Map.put(state.scope_cancellable, scope.id, scope.cancellable?)
      }
    end)

    try do
      fun.()
    after
      update_state_struct(fn state ->
        %{state | cancellation_scope_stack: tl(state.cancellation_scope_stack)}
      end)
    end
  end

  @doc """
  Runs `fun` in `scope`, cancelling it if `timeout` elapses first.

  The timer belongs to the *enclosing* scope, not to `scope` itself: a timer inside the scope it is
  meant to cancel would cancel itself along with the work.
  """
  def run_scope_with_timeout(scope, timeout, fun) do
    ensure_mutable!()
    timer = start_timer(timeout)

    expired? = ready?(timer)

    result =
      run_cancellation_scope(scope, fn ->
        if expired?, do: cancel_scope(scope)
        fun.()
      end)

    cancel(timer)
    {:ok, result}
  catch
    :error, %CancelledError{} ->
      {:error, :timeout}
  end

  defp current_scope_id(state) do
    case state.cancellation_scope_stack do
      [%{id: id} | _] -> id
      [] -> nil
    end
  end

  defp register_in_scope(key) do
    update_state_struct(fn state ->
      case current_scope_id(state) do
        nil ->
          state

        scope_id ->
          %{state | scope_members: Map.update(state.scope_members, scope_id, [key], &[key | &1])}
      end
    end)

    key
  end

  @doc false
  def scope_cancelled?(%{id: id}) do
    state = state_struct!()
    effectively_cancelled?(state, id)
  end

  defp effectively_cancelled?(_state, nil), do: false

  defp effectively_cancelled?(state, scope_id) do
    cond do
      MapSet.member?(state.cancelled_scopes, scope_id) ->
        true

      Map.get(state.scope_cancellable, scope_id, true) == false ->
        false

      true ->
        effectively_cancelled?(state, Map.get(state.scope_parents, scope_id))
    end
  end

  defp descendant_scopes(state, scope_id) do
    children =
      state.scope_parents
      |> Enum.filter(fn {child, parent} ->
        parent == scope_id and Map.get(state.scope_cancellable, child, true)
      end)
      |> Enum.map(fn {child, _parent} -> child end)

    [scope_id | Enum.flat_map(children, &descendant_scopes(state, &1))]
  end

  def cancel_scope(scope) do
    ensure_mutable!()
    update_state_struct(&%{&1 | cancelled_scopes: MapSet.put(&1.cancelled_scopes, scope.id)})

    state = state_struct!()

    state
    |> descendant_scopes(scope.id)
    |> Enum.flat_map(&Map.get(state.scope_members, &1, []))
    |> Enum.reverse()
    |> Enum.each(fn %Future{} = future ->
      try do
        cancel(future)
      rescue
        # Already-settled operations make scope cancellation idempotent.
        _error -> :ok
      end
    end)

    :ok
  end

  def get_state, do: state_struct!().user_state

  def put_state(value) do
    ensure_mutable!()
    update_state_struct(&%{&1 | user_state: value})
    value
  end

  def update_state(fun) when is_function(fun, 1), do: put_state(fun.(get_state()))

  @doc """
  Workflow time in milliseconds: the start time of the Workflow Task that is executing.

  Derived from Event History rather than the system clock, so it needs no marker and costs no
  history. Every call within one Workflow Task returns the same value, and a replayed call returns
  the time of the task that originally produced it.
  """
  def now do
    state = state_struct!()

    case task_time_at(state.index.task_times, state.command_cursor) do
      nil -> fallback_now(state)
      time -> DateTime.to_unix(time, :millisecond)
    end
  end

  defp fallback_now(%State{context: %{task_started_time: %DateTime{} = time}}),
    do: DateTime.to_unix(time, :millisecond)

  defp fallback_now(%State{context: %{start_time: %DateTime{} = time}}),
    do: DateTime.to_unix(time, :millisecond)

  defp fallback_now(_state), do: 0

  # The governing task is the last one that had started by the time this command position was
  # reached.
  defp task_time_at(task_times, cursor) do
    task_times
    |> Enum.take_while(fn {command_count, _time} -> command_count <= cursor end)
    |> List.last()
    |> case do
      {_command_count, %Google.Protobuf.Timestamp{} = timestamp} -> timestamp(timestamp)
      _ -> nil
    end
  end

  @doc """
  A deterministic version 4 UUID.

  Drawn from the Workflow's seeded random stream, so it replays identically without recording a
  marker. Pass `stream: name` to draw from a named sub-stream — see `random/2`.
  """
  def uuid4(options \\ []) do
    ensure_mutable!()
    stream = stream_name!(options)

    <<a::binary-4, b::binary-2, c::binary-2, d::binary-2, e::binary-6>> =
      16 |> random_bytes(stream) |> stamp_uuid_v4()

    Enum.map_join([a, b, c, d, e], "-", &Base.encode16(&1, case: :lower))
  end

  # RFC 4122: version 4 in the high nibble of byte 6, variant `10` in the top two bits of byte 8.
  defp stamp_uuid_v4(<<head::binary-6, _version::4, rest_of_c::12, _variant::2, tail::62>>),
    do: <<head::binary, 4::4, rest_of_c::12, 2::2, tail::62>>

  @doc """
  A deterministic random float in `[0.0, 1.0)`, from the Workflow's seeded random stream.

  `random(stream: name)` draws from a named sub-stream instead — see `random/2`.
  """
  def random(options_or_range \\ [])

  def random(options) when is_list(options) do
    ensure_mutable!()
    draw(stream_name!(options), &:rand.uniform_s/1)
  end

  def random(range_or_max), do: random(range_or_max, [])

  @doc """
  A deterministic random value: an element of `range`, or an integer in `1..max`.

  ## Named sub-streams

  Every draw advances one shared stream, so a `random/1` call added to one branch shifts every
  value drawn after it anywhere in the Workflow. That is not a determinism failure — a replay of
  the same code still produces the same values — but it does make the numbers a Workflow sees
  depend on unrelated code elsewhere in it, which is a surprising coupling in anything that
  reasons about the values (sampling, jitter, shard selection).

  `stream: name` isolates a draw in its own sub-stream, seeded from the run id *and* the name:

      Workflow.random(1..100, stream: :sampling)

  Adding or removing draws from the default stream then leaves `:sampling` untouched, and two
  sub-streams with different names never produce the same sequence. Renaming a sub-stream changes
  its values, so treat the name as part of the Workflow's logic, not a label.
  """
  def random(range_or_max, options)

  def random(%Range{} = range, options) do
    ensure_mutable!()
    values = Enum.to_list(range)
    index = draw(stream_name!(options), &:rand.uniform_s(length(values), &1))
    Enum.at(values, index - 1)
  end

  def random(max, options) when is_integer(max) and max > 0 do
    ensure_mutable!()
    draw(stream_name!(options), &:rand.uniform_s(max, &1))
  end

  defp stream_name!(options) do
    case Keyword.get(options, :stream) do
      nil -> nil
      name when is_atom(name) or is_binary(name) -> name
      other -> raise ArgumentError, ":stream must be an atom or a string, got: #{inspect(other)}"
    end
  end

  defp draw(stream, fun) do
    {value, updated} = fun.(random_state(stream))
    put_random_state(stream, updated)
    value
  end

  defp random_bytes(count, stream) do
    Enum.reduce(1..count, {<<>>, random_state(stream)}, fn _index, {acc, state} ->
      {byte, state} = :rand.uniform_s(256, state)
      {acc <> <<byte - 1>>, state}
    end)
    |> then(fn {bytes, state} ->
      put_random_state(stream, state)
      bytes
    end)
  end

  defp random_state(nil) do
    case state_struct!().random_state do
      nil ->
        state = seed_stream(nil)
        put_random_state(nil, state)
        state

      state ->
        state
    end
  end

  defp random_state(stream) do
    case Map.fetch(state_struct!().random_streams, stream) do
      {:ok, state} ->
        state

      :error ->
        state = seed_stream(stream)
        put_random_state(stream, state)
        state
    end
  end

  defp seed_stream(stream) do
    key =
      if stream == nil,
        do: state_struct!().context.run_id,
        else: {state_struct!().context.run_id, stream}

    seed = :erlang.phash2(key, 1_000_000_007)
    :rand.seed_s(:exsss, {seed, seed + 1, seed + 2})
  end

  defp put_random_state(nil, state), do: update_state_struct(&%{&1 | random_state: state})

  defp put_random_state(stream, state),
    do: update_state_struct(&%{&1 | random_streams: Map.put(&1.random_streams, stream, state)})

  @doc """
  Runs `fun` at most once per position, never while replaying recorded history, and discards the
  result.

  For fire-and-forget effects that should not be repeated — emitting to an external collector,
  pinging a dashboard. Deliberately weaker than `side_effect/1`: nothing is recorded in history, so
  the result is not available to Workflow code and cannot influence its decisions. That is what
  keeps it free of history cost.

  > #### Not exactly-once {: .warning}
  >
  > Because nothing is recorded, "already ran" is inferred from position in the command stream. A
  > sink that runs *after* the last command a Workflow Task emits sits past that marker, so it runs
  > again when the next task re-executes the Workflow from the top. Placing it before any command
  > that blocks — an Activity, a timer — avoids this.
  >
  > This is inherent to re-executing the Workflow from the top on every task; there is no durable
  > trace to distinguish "re-running the tail of the last task" from "running new code". Use
  > `side_effect/1` when exactly-once matters, which pays a history record to get it.
  """
  def sink(fun) when is_function(fun, 0) do
    ensure_mutable!()

    unless replaying_history_events?() do
      spawn(fun)
    end

    :ok
  end

  def side_effect(fun) when is_function(fun, 0) do
    ensure_mutable!()
    id = next_id(:side_effect, "side-effect")
    marker_value("SideEffect", id, fun)
  end

  @doc """
  Whether the patched branch should run, following `sdk-core`'s patch truth table.

  | History | Outcome |
  | --- | --- |
  | not replaying | records a `Version` marker, returns `true` |
  | marker for this patch (deprecated or not) | returns `true` |
  | replaying with no marker for this patch | returns `false` |

  The last row is the reason this exists: an execution whose history predates the patch must keep
  taking the pre-patch branch, so its recorded commands still line up.
  """
  def patched?(patch_id) do
    ensure_mutable!()
    signature = patch_signature(patch_id)
    state = state_struct!()

    cond do
      recorded_patch?(state, signature) ->
        consume_signature(signature)
        true

      replaying_commands?(state) ->
        false

      true ->
        consume_signature(signature)
        append_command(patch_marker(state.codec, patch_id, false))
        true
    end
  end

  @doc """
  Marks a patch as fully rolled out.

  Always allowed. On a Workflow Task that is not replaying it records a `Version` marker flagged
  deprecated, which a later code version that drops the call entirely is then free to ignore.
  """
  def deprecate_patch(patch_id) do
    ensure_mutable!()
    signature = patch_signature(patch_id)
    state = state_struct!()

    cond do
      recorded_patch?(state, signature) ->
        consume_signature(signature)
        :ok

      replaying_commands?(state) ->
        :ok

      true ->
        consume_signature(signature)
        append_command(patch_marker(state.codec, patch_id, true))
        :ok
    end
  end

  defp patch_signature(patch_id), do: {:marker, @patch_marker, "patch:#{patch_id}"}

  defp patch_marker(codec, patch_id, deprecated?) do
    Command.marker(codec, @patch_marker, "patch:#{patch_id}", %{
      "patch_id" => patch_id,
      "deprecated" => deprecated?
    })
  end

  defp recorded_patch?(%State{index: index}, signature),
    do: Map.has_key?(index.markers, signature)

  # Commands still waiting to be matched means this part of the Workflow is being replayed.
  defp replaying_commands?(%State{persisted_commands: [_ | _]}), do: true
  defp replaying_commands?(%State{}), do: false

  def start_activity(activity, args, options \\ []) do
    ensure_mutable!()
    state = state_struct!()
    Command.validate_activity_options!(options, state.task_queue)
    id = to_string(Keyword.get_lazy(options, :id, fn -> next_id(:activity, "activity") end))
    type = temporal_name(activity, :activity)

    {args, options} =
      outbound(:start_activity, %{
        activity_type: type,
        activity_id: id,
        args: args,
        options: options
      })

    task_queue = Keyword.get(options, :task_queue, state.task_queue)
    command = Command.activity(state.codec, id, type, args, task_queue, options)
    signature = command |> CommandSignature.command_attributes() |> CommandSignature.activity()

    case consume_signature(signature) do
      {:replay, _} ->
        :ok

      :new ->
        append_command(command)
    end

    register_in_scope(%Future{
      kind: :activity,
      id: id,
      metadata: %{
        type: type,
        cancellation_type: Keyword.get(options, :cancellation_type, :wait_cancellation_completed)
      }
    })
  end

  def execute_activity(activity, args, options \\ []) do
    activity |> start_activity(args, options) |> await()
  end

  @doc """
  Runs a local Activity and returns a resolved Future.

  The Activity executes inside the current Workflow Task, in a process of its own, and its outcome
  is durably recorded as a `LocalActivity` marker. Replay reads the marker and never runs user code
  again. Because the marker's position in the command stream is what makes replay deterministic,
  the Activity normally runs to completion before this function returns; `await/1` then only
  unwraps the recorded outcome. Two local Activities therefore run in sequence, not in parallel.

  The exception is a retry whose backoff is longer than this Workflow Task can wait for. Rather
  than hold the Task open — which the server would time out, re-running every local Activity in it
  — the Activity records a timer in its slot and resumes on the Task after that timer fires,
  picking up at the attempt it left off at. `:local_retry_threshold` sets where that line falls.
  """
  def start_local_activity(activity, args, options \\ []) do
    ensure_mutable!()
    state = state_struct!()
    {args, options} = outbound(:start_local_activity, %{args: args, options: options})
    id = to_string(Keyword.get_lazy(options, :id, fn -> next_id(:local_activity, "local") end))
    type = temporal_name(activity, :activity)
    signature = {:marker, @local_activity_marker, id}

    request = %{activity: activity, type: type, args: args, options: options}
    remember_local_activity(id, request)

    outcome =
      case next_persisted_backoff(id) do
        {:ok, attempt} ->
          timer_id = backoff_timer_id(id, attempt)
          consume_signature({:timer, timer_id})
          await_backoff(id, attempt, timer_id)

        :none ->
          start_local_activity_round(signature, id, request, state)
      end

    register_in_scope(%Future{
      kind: :local_activity,
      id: id,
      metadata: %{type: type, outcome: outcome}
    })
  end

  defp start_local_activity_round(signature, id, request, state) do
    %{activity: activity, type: type, args: args, options: options} = request

    case consume_signature(signature) do
      {:replay, marker} ->
        replayed_local_activity(marker, state)

      :new ->
        _ = LocalActivity.options!(options)

        snapshot = state_struct!()

        task =
          Task.async(fn ->
            put_state_struct(snapshot)
            execute_local_activity_now(activity, type, id, args, options, state)
          end)

        # Reserve command order before concurrent attempts can finish out of order.
        append_command({:pending_local_activity, id})
        update_state_struct(&put_in(&1.pending_local_activities[id], task))
        :pending
    end
  end

  defp backoff_timer_id(id, attempt), do: "#{id}/backoff/#{attempt}"

  defp next_persisted_backoff(id) do
    prefix = backoff_timer_id(id, "")

    case skip_ignorable_patch_markers(state_struct!(), :__no_signature__).persisted_commands do
      [{:timer, timer_id} | _rest] ->
        with true <- String.starts_with?(timer_id, prefix),
             {attempt, ""} <- Integer.parse(String.replace_prefix(timer_id, prefix, "")) do
          {:ok, attempt}
        else
          _other -> :none
        end

      _other ->
        :none
    end
  end

  defp remember_local_activity(id, request) do
    update_state_struct(fn state ->
      %{
        state
        | local_activity_requests: Map.put_new(state.local_activity_requests, id, request),
          local_activity_order:
            if(id in state.local_activity_order,
              do: state.local_activity_order,
              else: state.local_activity_order ++ [id]
            )
      }
    end)
  end

  defp await_backoff(id, attempt, timer_id) do
    update_state_struct(
      &put_in(&1.backoff_local_activities[id], %{attempt: attempt, timer_id: timer_id})
    )

    :pending
  end

  @doc false
  def resolve_local_activity(id), do: resolve_local_activity(id, :slot)

  defp resolve_local_activity(id, slot) do
    state = state_struct!()

    cond do
      Map.has_key?(state.resolved_local_activities, id) ->
        Map.fetch!(state.resolved_local_activities, id)

      Map.has_key?(state.backoff_local_activities, id) ->
        resume_after_backoff(id, Map.fetch!(state.backoff_local_activities, id))

      Map.has_key?(state.pending_local_activities, id) ->
        state.pending_local_activities
        |> Map.fetch!(id)
        |> await_local_activity()
        |> record_local_activity_outcome(id, slot)

      true ->
        raise ArgumentError, "unknown Local Activity: #{inspect(id)}"
    end
  end

  defp record_local_activity_outcome({:backoff, attempt, milliseconds}, id, slot) do
    timer_id = backoff_timer_id(id, attempt)
    emit_backoff_timer(id, timer_id, milliseconds, slot)

    update_state_struct(
      &%{&1 | pending_local_activities: Map.delete(&1.pending_local_activities, id)}
    )

    await_backoff(id, attempt, timer_id)
    block({:local_activity, id})
  end

  defp record_local_activity_outcome(outcome, id, slot) do
    marker = local_activity_marker(state_struct!().codec, id, outcome)
    place_local_activity_command(id, marker, slot, {:marker, @local_activity_marker, id})

    update_state_struct(fn state ->
      %{
        state
        | pending_local_activities: Map.delete(state.pending_local_activities, id),
          resolved_local_activities: Map.put(state.resolved_local_activities, id, outcome)
      }
    end)

    outcome
  end

  defp place_local_activity_command(id, command, :slot, _signature) do
    update_state_struct(&%{&1 | commands: replace_placeholder(&1.commands, id, command)})
    :ok
  end

  defp place_local_activity_command(_id, command, :append, signature) do
    # Event delivery here could block midway through draining pending commands.
    case consume_signature(signature, false) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end
  end

  defp emit_backoff_timer(id, timer_id, milliseconds, slot) do
    command = Command.timer(timer_id, milliseconds)
    place_local_activity_command(id, command, slot, {:timer, timer_id})
    register_in_scope(%Future{kind: :timer, id: timer_id})
  end

  defp resume_after_backoff(id, %{attempt: attempt, timer_id: timer_id}) do
    state = state_struct!()

    cond do
      timer_cancelled?(state, timer_id) ->
        clear_backoff(id)
        outcome = {:cancelled, [], attempt}
        update_state_struct(&put_in(&1.resolved_local_activities[id], outcome))
        outcome

      not timer_fired?(state, timer_id) ->
        block({:local_activity, id})

      next_persisted?({:timer, backoff_timer_id(id, attempt + 1)}) ->
        next_timer_id = backoff_timer_id(id, attempt + 1)
        consume_signature({:timer, next_timer_id})
        clear_backoff(id)
        await_backoff(id, attempt + 1, next_timer_id)
        resume_after_backoff(id, %{attempt: attempt + 1, timer_id: next_timer_id})

      next_persisted?({:marker, @local_activity_marker, id}) ->
        {:replay, marker} = consume_signature({:marker, @local_activity_marker, id})
        outcome = replayed_local_activity(marker, state)
        clear_backoff(id)
        update_state_struct(&put_in(&1.resolved_local_activities[id], outcome))
        outcome

      true ->
        clear_backoff(id)
        run_local_activity_round(id, attempt + 1)
    end
  end

  defp clear_backoff(id),
    do:
      update_state_struct(
        &%{&1 | backoff_local_activities: Map.delete(&1.backoff_local_activities, id)}
      )

  defp run_local_activity_round(id, attempt) do
    state = state_struct!()

    %{activity: activity, type: type, args: args, options: options} =
      Map.fetch!(state.local_activity_requests, id)

    snapshot = state_struct!()

    task =
      Task.async(fn ->
        put_state_struct(snapshot)
        execute_local_activity_now(activity, type, id, args, options, state, attempt)
      end)

    update_state_struct(&put_in(&1.pending_local_activities[id], task))
    resolve_local_activity(id, :append)
  end

  defp timer_fired?(state, timer_id),
    do: match?(%{state: :fired}, Map.get(state.index.timers, timer_id))

  defp timer_cancelled?(state, timer_id),
    do: match?(%{state: :cancelled}, Map.get(state.index.timers, timer_id))

  @doc false
  def resolve_pending_local_activities(mode \\ :resume) do
    state = state_struct!()

    state.local_activity_order
    |> Enum.filter(&Map.has_key?(state.pending_local_activities, &1))
    |> Enum.each(&drain_local_activity(&1, mode))
  end

  defp drain_local_activity(id, :resume) do
    resolve_local_activity(id, :slot)
  catch
    {:temporal_blocked, _reason} -> :ok
  end

  defp drain_local_activity(id, :terminal) do
    case await_local_activity(Map.fetch!(state_struct!().pending_local_activities, id)) do
      {:backoff, _attempt, _milliseconds} ->
        # The server rejects a timer emitted alongside a terminal command.
        update_state_struct(fn state ->
          %{
            state
            | commands: drop_placeholder(state.commands, id),
              pending_local_activities: Map.delete(state.pending_local_activities, id)
          }
        end)

      outcome ->
        record_local_activity_outcome(outcome, id, :slot)
    end
  end

  defp drop_placeholder(commands, id),
    do: Enum.reject(commands, &match?({:pending_local_activity, ^id}, &1))

  defp replace_placeholder(commands, id, marker) do
    Enum.map(commands, fn
      {:pending_local_activity, ^id} -> marker
      command -> command
    end)
  end

  defp await_local_activity(task) do
    monitor = state_struct!().execution_monitor
    started = System.monotonic_time(:millisecond)
    report(monitor, :temporal_local_activity_await_started)

    try do
      Task.await(task, :infinity)
    after
      elapsed = System.monotonic_time(:millisecond) - started
      report(monitor, {:temporal_local_activity_await_finished, elapsed})
    end
  end

  defp report(nil, _message), do: :ok
  defp report(pid, message), do: send(pid, message)

  def execute_local_activity(activity, args, options \\ []),
    do: activity |> start_local_activity(args, options) |> await()

  defp execute_local_activity_now(activity, type, id, args, options, state, attempt \\ 1) do
    resolved = LocalActivity.options!(options)
    context = state.context

    schedule_to_close_deadline =
      case resolved.schedule_to_close_timeout do
        nil ->
          :infinity

        timeout ->
          # Workflow time preserves the original schedule-to-close budget across replay.
          elapsed = max(now() - local_activity_scheduled_at(id), 0)
          System.monotonic_time(:millisecond) + max(timeout - elapsed, 0)
      end

    request = %{
      module: activity,
      args: args,
      activity_type: type,
      activity_id: id,
      namespace: context.namespace,
      task_queue: state.task_queue,
      workflow_type: context.workflow_type,
      workflow_id: context.workflow_id,
      run_id: context.run_id,
      scheduled_time: DateTime.utc_now(),
      original_schedule_time: DateTime.utc_now(),
      start_to_close_timeout: resolved.start_to_close_timeout,
      schedule_to_close_deadline: schedule_to_close_deadline,
      local_retry_threshold: resolved.local_retry_threshold,
      workflow_task_deadline: state.workflow_task_deadline,
      retry_policy: resolved.retry_policy,
      cancellation_requested: &cancellation_requested?/0
    }

    LocalActivity.run(request, state.local_activity_hooks || %{}, attempt)
  end

  defp local_activity_scheduled_at(id) do
    state = state_struct!()

    case Map.fetch(state.local_activity_scheduled_at, id) do
      {:ok, at} ->
        at

      :error ->
        at = now()
        update_state_struct(&put_in(&1.local_activity_scheduled_at[id], at))
        at
    end
  end

  defp initial_workflow_task_deadline(%{workflow_task_timeout: timeout})
       when is_integer(timeout) and timeout > 0,
       do: System.monotonic_time(:millisecond) + timeout

  defp initial_workflow_task_deadline(_context), do: :infinity

  # Outbound stages let an interceptor rewrite arguments and options — most importantly headers —
  # before a command is built. They return the possibly-rewritten `{args, options}` rather than a
  # result, because the SDK, not the interceptor, owns emitting the command.
  defp outbound(operation, input) do
    result = intercept(operation, input, & &1)
    {Map.fetch!(result, :args), Map.fetch!(result, :options)}
  end

  # The marker keeps the user result and the failure in separate payload keys. A serialized Failure
  # is arbitrary bytes, and nesting those inside a term the Data Converter has to encode would
  # break any converter that requires valid UTF-8.
  defp local_activity_marker(codec, id, {:completed, result, attempts}) do
    Command.marker(codec, @local_activity_marker, id, %{
      "status" => "completed",
      "attempts" => attempts,
      "result" => result
    })
  end

  defp local_activity_marker(codec, id, {:failed, error, attempts}) do
    Command.marker(
      codec,
      @local_activity_marker,
      id,
      %{"status" => "failed", "attempts" => attempts},
      failure: FailureConverter.to_failure(error, [], codec)
    )
  end

  defp local_activity_marker(codec, id, {:cancelled, details, attempts}) do
    Command.marker(
      codec,
      @local_activity_marker,
      id,
      %{"status" => "cancelled", "attempts" => attempts, "details" => details}
    )
  end

  defp replayed_local_activity(marker, state) do
    data = marker.data || %{}
    attempts = Map.get(data, "attempts", 1)

    case Map.get(data, "status") do
      "failed" ->
        {:failed, local_activity_failure(marker, state), attempts}

      "cancelled" ->
        {:cancelled, Map.get(data, "details", []), attempts}

      _completed ->
        {:completed, Map.get(data, "result"), attempts}
    end
  end

  defp local_activity_failure(marker, state) do
    case Index.marker_failure(marker) do
      nil ->
        %ApplicationError{message: "local Activity failed"}

      failure ->
        CommandSignature.failure(state.codec, failure) ||
          %ApplicationError{message: "local Activity failed"}
    end
  end

  def start_timer(duration, options \\ []) do
    ensure_mutable!()
    {_args, options} = outbound(:start_timer, %{args: [duration], options: options})
    id = to_string(Keyword.get_lazy(options, :id, fn -> next_id(:timer, "timer") end))
    command = Command.timer(id, duration, options)
    signature = command |> CommandSignature.command_attributes() |> CommandSignature.timer()

    case consume_signature(signature) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end

    register_in_scope(%Future{kind: :timer, id: id})
  end

  def sleep(duration, options \\ []), do: duration |> start_timer(options) |> await()

  def start_child(workflow, args, options) do
    ensure_mutable!()
    state = state_struct!()
    id = to_string(Keyword.get_lazy(options, :id, fn -> next_id(:child_workflow, "child") end))
    type = temporal_name(workflow, :workflow)

    {args, options} =
      outbound(:start_child_workflow, %{
        workflow_type: type,
        workflow_id: id,
        args: args,
        options: options
      })

    task_queue = Keyword.get(options, :task_queue, state.task_queue)
    command = Command.child(state.codec, id, type, args, task_queue, options)
    signature = command |> CommandSignature.command_attributes() |> CommandSignature.child()

    case consume_signature(signature) do
      {:replay, _} ->
        :ok

      :new ->
        append_command(command)
    end

    register_in_scope(%Future{
      kind: :child_workflow,
      id: id,
      metadata: %{
        type: type,
        namespace: Keyword.get(options, :namespace),
        cancellation_type: Keyword.get(options, :cancellation_type, :wait_cancellation_completed)
      }
    })
  end

  def execute_child(workflow, args, options),
    do: workflow |> start_child(args, options) |> await()

  def external_handle(workflow_id, run_id \\ "", options \\ []) do
    %ExternalHandle{
      workflow_id: workflow_id,
      run_id: run_id,
      namespace: Keyword.get(options, :namespace)
    }
  end

  def signal_external(%ExternalHandle{} = handle, signal, args \\ [], options \\ []) do
    ensure_mutable!()
    state = state_struct!()
    id = next_id(:external_signal, "external-signal")

    {args, options} =
      outbound(:signal_external_workflow, %{
        workflow_id: handle.workflow_id,
        signal_name: to_string(signal),
        args: args,
        options: options
      })

    codec = state.codec
    command_options = Keyword.put(options, :control, id)
    command = Command.signal_external(codec, handle, signal, args, command_options)
    attrs = CommandSignature.command_attributes(command)
    signature = CommandSignature.external_signal(id, attrs)

    case consume_signature(signature) do
      {:replay, _} ->
        :ok

      :new ->
        append_command(command)
    end

    %Future{kind: :external_signal, id: id, metadata: %{signature: signature}}
  end

  def cancel_external(%ExternalHandle{} = handle, options \\ []) do
    ensure_mutable!()
    id = next_id(:external_cancel, "external-cancel")
    command_options = Keyword.put(options, :control, id)
    command = Command.cancel_external(handle, command_options)
    attrs = CommandSignature.command_attributes(command)
    signature = CommandSignature.external_cancel(id, attrs)

    case consume_signature(signature) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end

    %Future{kind: :external_cancel, id: id, metadata: %{signature: signature}}
  end

  def start_nexus(endpoint, service, operation, input, options \\ []) do
    ensure_mutable!()

    {[input], options} = outbound(:start_nexus_operation, %{args: [input], options: options})

    schedule_nexus(endpoint, service, operation, input, options)
  end

  @doc """
  Signals a Workflow, starting it first if it is not running, from inside a Workflow.

  The server performs both as one operation, so there is no window in which the Workflow exists
  without the Signal. The call blocks until the server has done it and returns an external handle
  to the Workflow, pinned to the run that received the Signal.

  `options` takes `:id` (required) and `:task_queue`, which defaults to the caller's, plus
  `:id_reuse_policy`, `:id_conflict_policy`, `:execution_timeout`, `:run_timeout`,
  `:task_timeout`, `:retry_policy`, `:cron_schedule`, `:memo`, `:search_attributes`, `:priority`,
  `:versioning_override`, `:start_delay`, `:user_metadata` and `:headers`. The Workflow is always
  started in the caller's Namespace.

  Implemented as a Nexus operation on the server's built-in endpoint — see
  `Temporal.Workflow.SystemNexus` — and experimental upstream. Temporal Server 1.32 serves it only
  with the `history.enableSignalWithStartFromWorkflow` dynamic config turned on; without it the
  server rejects the Workflow Task completion, and the task is retried until the config changes.
  Nexus outbound interceptors do not see it.
  """
  def signal_with_start(workflow, workflow_args, signal, signal_args, options) do
    ensure_mutable!()
    state = state_struct!()

    request =
      SystemNexus.signal_with_start_request(
        state.codec,
        %{namespace: state.context.namespace, task_queue: state.task_queue},
        temporal_name(workflow, :workflow),
        workflow_args,
        signal,
        signal_args,
        options
      )

    response =
      SystemNexus.endpoint()
      |> schedule_nexus(
        SystemNexus.workflow_service(),
        "SignalWithStartWorkflowExecution",
        SystemNexus.envelope(request),
        []
      )
      |> await()
      |> SystemNexus.open(
        Temporal.Api.Workflowservice.V1.SignalWithStartWorkflowExecutionResponse
      )

    external_handle(request.workflow_id, response.run_id)
  end

  defp schedule_nexus(endpoint, service, operation, input, options) do
    id = next_id(:nexus, "nexus")
    identity = {:nexus, id, endpoint, service, operation}

    codec = state_struct!().codec

    command =
      Command.nexus(
        codec,
        endpoint,
        service,
        operation,
        input,
        Keyword.put(options, :request_id, id)
      )

    attrs = CommandSignature.command_attributes(command)
    signature = CommandSignature.nexus(id, attrs)

    case consume_signature(signature) do
      {:replay, _} ->
        :ok

      :new ->
        append_command(command)
    end

    register_in_scope(%Future{
      kind: :nexus,
      id: id,
      metadata: %{
        signature: identity,
        cancellation_type: Keyword.get(options, :cancellation_type, :wait_cancellation_completed)
      }
    })
  end

  def cancel(%Future{kind: :activity, id: id}) do
    ensure_mutable!()
    state = state_struct!()
    key = {:activity, id}
    signature = {:cancel_activity, id}

    case Map.get(state.index.activities, id) do
      %{scheduled_event_id: event_id} = activity ->
        if should_issue_cancellation?(key, signature, activity) do
          issue_cancellation(key, signature, Command.cancel_activity(event_id))
        else
          :ok
        end

      nil ->
        :ok
    end
  end

  def cancel(%Future{kind: :nexus, metadata: %{signature: signature}}) do
    ensure_mutable!()
    state = state_struct!()
    key = {:nexus, signature}
    cancel_signature = {:cancel_nexus, signature}

    case Map.get(state.index.nexus, signature) do
      %{scheduled_event_id: scheduled_event_id} = nexus ->
        if should_issue_cancellation?(key, cancel_signature, nexus) do
          issue_cancellation(key, cancel_signature, Command.cancel_nexus(scheduled_event_id))
        else
          :ok
        end

      nil ->
        :ok
    end
  end

  def cancel(%Future{kind: :child_workflow, id: id} = future) do
    ensure_mutable!()
    state = state_struct!()
    key = {:child_workflow, id}
    child = Map.get(state.index.children, id)
    namespace = get_in(future, [Access.key(:metadata), Access.key(:namespace)])

    cond do
      cancellation_issued?(key) ->
        :ok

      terminal_operation?(child) and not next_child_cancellation?(id) ->
        :ok

      true ->
        mark_cancellation_issued(key)

        cancel_external(
          %ExternalHandle{workflow_id: id, namespace: namespace},
          child_workflow_only: true
        )

        :ok
    end
  end

  def cancel(%Future{kind: :timer, id: id}) do
    ensure_mutable!()
    state = state_struct!()
    key = {:timer, id}
    signature = {:cancel_timer, id}
    timer = Map.get(state.index.timers, id)

    if should_issue_cancellation?(key, signature, timer) do
      issue_cancellation(key, signature, Command.cancel_timer(id))
    else
      :ok
    end
  end

  def cancel(%Future{kind: :local_activity, id: id}) do
    ensure_mutable!()

    case Map.fetch(state_struct!().backoff_local_activities, id) do
      {:ok, %{timer_id: timer_id}} -> cancel(%Future{kind: :timer, id: timer_id})
      :error -> :ok
    end
  end

  def cancel(_future), do: :ok

  def await(%Future{kind: :local_activity, id: id, metadata: %{outcome: outcome}}) do
    outcome = if outcome == :pending, do: resolve_local_activity(id), else: outcome

    case outcome do
      {:completed, result, _attempts} -> result
      {:failed, error, _attempts} -> raise error
      {:cancelled, details, _attempts} -> raise CancelledError, details: details
    end
  end

  def await(%Future{kind: :activity, id: id} = future) do
    maybe_replay_cancellation(future)
    state = state_struct!()

    codec = activity_codec(state, id)

    case Map.get(state.index.activities, id) do
      %{state: :completed, completed: attrs} ->
        unwrap(Codec.decode(codec, attrs.result))

      %{state: :failed, failed: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :timed_out, timed_out: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :cancelled, cancelled: attrs} ->
        raise CancelledError, details: Codec.decode(codec, attrs.details)

      _ ->
        maybe_cancel_pending(future)
        block({:activity, id})
    end
  end

  def await(%Future{kind: :timer, id: id} = future) do
    maybe_replay_cancellation(future)

    case Map.get(state_struct!().index.timers, id) do
      %{state: :fired} ->
        :ok

      %{state: :cancelled} ->
        raise CancelledError, message: "timer cancelled"

      _ ->
        maybe_cancel_pending(future)
        block({:timer, id})
    end
  end

  def await(%Future{kind: :child_workflow, id: id} = future) do
    maybe_replay_cancellation(future)
    state = state_struct!()

    codec = child_codec(state, id)

    case Map.get(state.index.children, id) do
      %{state: :completed, completed: attrs} ->
        unwrap(Codec.decode(codec, attrs.result))

      %{state: :failed, failed: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :timed_out, timed_out: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :cancelled, cancelled: attrs} ->
        raise CancelledError, details: Codec.decode(codec, attrs.details)

      %{state: :terminated} ->
        raise Temporal.Failure.TerminatedError, message: "child workflow terminated"

      %{state: :start_failed, start_failed: attrs} ->
        raise ApplicationError, message: "child workflow could not start: #{inspect(attrs.cause)}"

      _ ->
        maybe_cancel_pending(future)
        block({:child_workflow, id})
    end
  end

  def await(%Future{kind: :nexus, metadata: %{signature: signature}} = future) do
    maybe_replay_cancellation(future)
    state = state_struct!()

    codec = nexus_codec(state, signature)

    case Map.get(state.index.nexus, signature) do
      %{state: :completed, completed: attrs} ->
        cond do
          Map.has_key?(attrs, :result) and attrs.result ->
            decode_nexus_result(codec, attrs.result)

          Map.has_key?(attrs, :payload) and attrs.payload ->
            decode_nexus_result(codec, attrs.payload)

          true ->
            nil
        end

      %{state: :failed, failed: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :timed_out, timed_out: attrs} ->
        raise_failure(attrs.failure, codec)

      %{state: :cancelled} ->
        raise CancelledError, message: "Nexus operation cancelled"

      _ ->
        maybe_cancel_pending(future)
        block(signature)
    end
  end

  def await(%Future{kind: kind, metadata: %{signature: signature}})
      when kind in [:external_signal, :external_cancel] do
    case Map.get(state_struct!().index.external, signature) do
      %{state: :completed} -> :ok
      %{state: :failed, failure: failure} -> raise ApplicationError, message: inspect(failure)
      _ -> block(signature)
    end
  end

  # A system operation answers with the RPC's response message in an envelope, which the caller
  # opens itself; it is not a user value and never went through the codec chain.
  defp decode_nexus_result(codec, payload) do
    if SystemNexus.system_payload?(payload) or binary_protobuf_response?(payload),
      do: payload,
      else: Codec.decode_one(codec, payload)
  end

  defp binary_protobuf_response?(%{metadata: %{"encoding" => "binary/protobuf"} = metadata}) do
    String.starts_with?(Map.get(metadata, "messageType", ""), "temporal.api.workflowservice.v1.")
  end

  defp binary_protobuf_response?(_payload), do: false

  def await_all(futures), do: Enum.map(futures, &await/1)

  def await_any(futures) do
    case Enum.find(futures, &ready?/1) do
      nil -> block({:any, futures})
      future -> {future, await(future)}
    end
  end

  def condition(predicate) when is_function(predicate, 0) do
    if predicate.(), do: :ok, else: block(:condition)
  end

  def condition(predicate, timeout) when is_function(predicate, 0) do
    if predicate.() do
      true
    else
      ensure_mutable!()
      timer = start_timer(timeout, id: next_id(:condition_timer, "condition-timer"))

      cond do
        predicate.() ->
          cancel(timer)
          true

        ready?(timer) ->
          false

        true ->
          block({:condition, timer})
      end
    end
  end

  def set_signal_handler(name, handler, options \\ []) when is_function(handler) do
    ensure_mutable!()
    name = to_string(name)
    policy = Keyword.get(options, :unfinished_policy, :warn_and_abandon)
    update_state_struct(&put_in(&1.handler_policies[name], policy))
    put_handler_description(:signal, name, Keyword.get(options, :description))
    update_state_struct(&put_in(&1.signal_handlers[name], handler))
    deliver_external_events()
    :ok
  end

  def set_default_signal_handler(handler) when is_function(handler) do
    ensure_mutable!()
    update_state_struct(&%{&1 | default_signal_handler: handler})
    deliver_external_events()
    :ok
  end

  def set_query_handler(name, handler, options \\ []) when is_function(handler) do
    ensure_mutable!()
    name = to_string(name)
    put_handler_description(:query, name, Keyword.get(options, :description))
    update_state_struct(&put_in(&1.query_handlers[name], handler))
    :ok
  end

  def set_default_query_handler(handler) when is_function(handler) do
    ensure_mutable!()
    update_state_struct(&%{&1 | default_query_handler: handler})
    :ok
  end

  @doc """
  Registers a handler for Updates with no handler of their own.

  Without one, an Update whose name was never registered is buffered indefinitely: the Workflow
  neither accepts nor rejects it, so the caller waits forever. Default signal and query handlers
  already existed; this closes the same hole for Updates.

  The handler is called with the Update's name prepended to its arguments, so one function can
  dispatch on the name. A `:validator` option works the same way.
  """
  def set_default_update_handler(handler, options \\ []) when is_function(handler) do
    ensure_mutable!()

    entry = %{
      handler: handler,
      validator: Keyword.get(options, :validator),
      policy: Keyword.get(options, :unfinished_policy, :warn_and_abandon)
    }

    update_state_struct(&%{&1 | default_update_handler: entry})
    deliver_external_events()
    :ok
  end

  def set_update_handler(name, handler, options \\ []) when is_function(handler) do
    ensure_mutable!()
    name = to_string(name)
    entry = %{handler: handler, validator: Keyword.get(options, :validator)}
    policy = Keyword.get(options, :unfinished_policy, :warn_and_abandon)

    put_handler_description(:update, name, Keyword.get(options, :description))

    update_state_struct(fn state ->
      state
      |> put_in([Access.key(:update_handlers), name], entry)
      |> put_in([Access.key(:handler_policies), name], policy)
    end)

    deliver_external_events()
    :ok
  end

  @doc """
  Sets a short, human-readable description of what this Workflow is doing right now.

  Surfaced by `tctl workflow describe` and the Web UI through the built-in
  `__temporal_workflow_metadata` query, so an operator can tell what a long-running execution is
  waiting on without reading its history. Free-form and mutable — set it as the Workflow moves
  between phases.
  """
  @spec set_current_details(String.t() | nil) :: :ok
  def set_current_details(details) when is_binary(details) or is_nil(details) do
    ensure_mutable!()
    update_state_struct(&%{&1 | current_details: details})
    :ok
  end

  @doc "The current details set by `set_current_details/1`, or `nil`."
  @spec current_details() :: String.t() | nil
  def current_details, do: state_struct!().current_details

  @builtin_query_definitions [
    %{
      "name" => "__stack_trace",
      "description" => "Returns a sensible stack trace."
    },
    %{
      "name" => "__enhanced_stack_trace",
      "description" => "Returns a stack trace annotated with source information."
    },
    %{
      "name" => "__temporal_workflow_metadata",
      "description" => "Returns metadata associated with this workflow."
    }
  ]

  @doc false
  def workflow_metadata do
    state = state_struct!()

    %{
      "definition" => %{
        "type" => state.context.workflow_type,
        "queryDefinitions" =>
          @builtin_query_definitions ++
            interaction_definitions(state, :query, state.query_handlers),
        "signalDefinitions" => interaction_definitions(state, :signal, state.signal_handlers),
        "updateDefinitions" => interaction_definitions(state, :update, state.update_handlers)
      },
      "currentDetails" => state.current_details || ""
    }
  end

  defp format_stack_trace(%State{blocked_at: nil}), do: "Workflow is not currently blocked."

  defp format_stack_trace(%State{blocked_at: {reason, stacktrace}}) do
    frames =
      stacktrace
      |> Enum.reject(&sdk_frame?/1)
      |> Enum.map_join("\n", &("    " <> Exception.format_stacktrace_entry(&1)))

    description =
      case reason do
        {kind, id} when is_atom(kind) -> "#{kind} #{inspect(id)}"
        reason -> inspect(reason)
      end

    "Workflow blocked on: #{description}\n\n" <>
      if(frames == "", do: "    (no Workflow frames)", else: frames)
  end

  defp enhanced_stack_trace(%State{blocked_at: nil}) do
    %{
      "sdk" => %{
        "name" => "temporal-elixir-sdk",
        "version" => to_string(Application.spec(:temporal_workflow, :vsn) || "")
      },
      "stacks" => [],
      "sources" => %{}
    }
  end

  defp enhanced_stack_trace(%State{blocked_at: {_reason, stacktrace}}) do
    %{
      "sdk" => %{
        "name" => "temporal-elixir-sdk",
        "version" => to_string(Application.spec(:temporal_workflow, :vsn) || "")
      },
      "stacks" => [%{"locations" => Enum.map(stacktrace, &stack_location/1)}],
      "sources" => %{}
    }
  end

  defp stack_location({module, function, arity, location} = entry) do
    %{
      "file_path" => location |> Keyword.get(:file, ~c"") |> to_string(),
      "line" => Keyword.get(location, :line, 0),
      "column" => 0,
      "function_name" => "#{inspect(module)}.#{function}/#{arity}",
      "internal_code" => sdk_frame?(entry)
    }
  end

  defp stack_location(_entry),
    do: %{
      "file_path" => "",
      "line" => 0,
      "column" => 0,
      "function_name" => "",
      "internal_code" => true
    }

  # Exact matches avoid classifying user modules under `Temporal.Workflow` as SDK frames.
  @sdk_frame_modules [
    "Elixir.Process",
    "erlang",
    "Elixir.Temporal.Workflow",
    "Elixir.Temporal.Workflow.Runtime",
    "Elixir.Temporal.Workflow.Codec",
    "Elixir.Temporal.Workflow.Future",
    "Elixir.Temporal.Workflow.CancellationScope",
    "Elixir.Temporal.Workflow.Semaphore",
    "Elixir.Temporal.Workflow.Mutex",
    "Elixir.Temporal.Workflow.UpdateProtocol",
    "Elixir.Temporal.Common.Interceptor"
  ]

  defp sdk_frame?({module, _function, _arity, _location}),
    do: Atom.to_string(module) in @sdk_frame_modules

  defp sdk_frame?(_entry), do: false

  defp interaction_definitions(state, kind, handlers) do
    handlers
    |> Map.keys()
    |> Enum.sort()
    |> Enum.map(fn name ->
      %{
        "name" => name,
        "description" => Map.get(state.handler_descriptions, {kind, name}) || ""
      }
    end)
  end

  defp put_handler_description(_kind, _name, nil), do: :ok

  defp put_handler_description(kind, name, description),
    do: update_state_struct(&put_in(&1.handler_descriptions[{kind, name}], description))

  def upsert_search_attributes(attributes) do
    ensure_mutable!()
    command = Command.upsert_search_attributes(state_struct!().codec, attributes)

    signature =
      command |> CommandSignature.command_attributes() |> CommandSignature.search_attributes()

    case consume_signature(signature) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end
  end

  def upsert_memo(memo) do
    ensure_mutable!()
    codec = state_struct!().codec
    command = Command.upsert_memo(codec, memo)
    signature = command |> CommandSignature.command_attributes() |> CommandSignature.memo()

    case consume_signature(signature) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end
  end

  def continue_as_new(args \\ [], options \\ []) do
    ensure_mutable!()
    throw({:temporal_continue_as_new, args, options})
  end

  def cancel_workflow(details \\ []) do
    ensure_mutable!()
    throw({:temporal_cancel_workflow, details})
  end

  # A Workflow or Update a Nexus handler started writes its outcome for the Nexus caller.
  defp outcome_codec(codec, index) do
    {_event, start} = index.start
    Codec.for_outcome(codec, Map.get(start, :propagated_nexus_serialization_context))
  end

  defp update_outcome_codec(codec, update) do
    Codec.for_outcome(codec, Map.get(update.request, :propagated_nexus_serialization_context))
  end

  def fail_workflow(error) do
    ensure_mutable!()
    throw({:temporal_fail_workflow, error})
  end

  defp marker_value(name, id, fun) do
    state = state_struct!()
    signature = {:marker, name, id}

    case consume_signature(signature) do
      {:replay, marker} ->
        marker.data

      :new ->
        value = fun.()
        append_command(Command.marker(state.codec, name, id, value))
        value
    end
  end

  defp consume_signature(signature, notify? \\ true) do
    state = skip_ignorable_patch_markers(state_struct!(), signature)

    case state.persisted_commands do
      [] ->
        update_state_struct(&%{&1 | command_cursor: &1.command_cursor + 1})
        if notify?, do: deliver_external_events()
        :new

      [expected | remaining] ->
        unless signature == expected do
          raise DeterminismError,
            message: "workflow command does not match persisted Event History",
            expected: expected,
            actual: signature,
            command_index: state_struct!().command_cursor,
            hint: DeterminismError.hint(expected, signature)
        end

        update_state_struct(
          &%{
            &1
            | command_cursor: &1.command_cursor + 1,
              persisted_commands: remaining
          }
        )

        if notify?, do: deliver_external_events()
        {:replay, replay_data(state.index, expected)}
    end
  end

  defp replay_data(index, {:marker, _, _} = signature), do: Map.fetch!(index.markers, signature)
  defp replay_data(_index, _signature), do: nil

  defp next_persisted?(signature) do
    case skip_ignorable_patch_markers(state_struct!(), signature).persisted_commands do
      [^signature | _rest] -> true
      _other -> false
    end
  end

  # A deprecated patch marker may sit in history that current code no longer emits, because the
  # `deprecate_patch/1` call was removed after it rolled out. `sdk-core` treats such a marker as
  # ignorable rather than nondeterministic, so step over any that stand in front of this command.
  defp skip_ignorable_patch_markers(state, signature) do
    case state.persisted_commands do
      [expected | remaining] when expected != signature ->
        if deprecated_patch_marker?(state.index, expected) do
          state
          |> advance_past(remaining)
          |> skip_ignorable_patch_markers(signature)
        else
          state
        end

      _persisted ->
        state
    end
  end

  defp deprecated_patch_marker?(index, {:marker, @patch_marker, _id} = signature) do
    match?({:ok, %{data: %{"deprecated" => true}}}, Map.fetch(index.markers, signature))
  end

  defp deprecated_patch_marker?(_index, _signature), do: false

  defp validate_replay! do
    case state_struct!() |> skip_trailing_patch_markers() |> Map.fetch!(:persisted_commands) do
      [] ->
        :ok

      [expected | _] ->
        raise DeterminismError,
          message: "workflow emitted fewer commands than persisted Event History",
          expected: expected,
          actual: :end_of_execution,
          command_index: state_struct!().command_cursor,
          hint: DeterminismError.hint(expected, :end_of_execution)
    end
  end

  # Trailing deprecated patch markers are ignorable for the same reason as leading ones.
  defp skip_trailing_patch_markers(state) do
    case state.persisted_commands do
      [expected | remaining] ->
        if deprecated_patch_marker?(state.index, expected) do
          state |> advance_past(remaining) |> skip_trailing_patch_markers()
        else
          state
        end

      [] ->
        state
    end
  end

  # `put_state_struct/1` returns the *previous* value, so the advanced state is returned explicitly.
  defp advance_past(state, remaining) do
    state = %{state | persisted_commands: remaining, command_cursor: state.command_cursor + 1}
    put_state_struct(state)
    state
  end

  defp append_command(command),
    do: update_state_struct(&%{&1 | commands: [command | &1.commands]})

  defp should_issue_cancellation?(key, signature, operation) do
    not cancellation_issued?(key) and
      (not terminal_operation?(operation) or next_persisted_command?(signature))
  end

  defp issue_cancellation(key, signature, command) do
    mark_cancellation_issued(key)

    case consume_signature(signature) do
      {:replay, _} -> :ok
      :new -> append_command(command)
    end

    :ok
  end

  defp cancellation_issued?(key),
    do: MapSet.member?(state_struct!().issued_cancellations, key)

  defp mark_cancellation_issued(key) do
    update_state_struct(&%{&1 | issued_cancellations: MapSet.put(&1.issued_cancellations, key)})

    :ok
  end

  defp terminal_operation?(%{state: state})
       when state in [
              :completed,
              :failed,
              :timed_out,
              :cancelled,
              :terminated,
              :start_failed,
              :fired
            ],
       do: true

  defp terminal_operation?(_operation), do: false

  defp next_persisted_command?(signature),
    do: match?([^signature | _], state_struct!().persisted_commands)

  defp next_child_cancellation?(id) do
    match?(
      [{:cancel_external, _control, ^id} | _],
      state_struct!().persisted_commands
    )
  end

  defp next_persisted_cancellation?(%Future{kind: :activity, id: id}) do
    next_persisted_command?({:cancel_activity, id})
  end

  defp next_persisted_cancellation?(%Future{kind: :timer, id: id}) do
    next_persisted_command?({:cancel_timer, id})
  end

  defp next_persisted_cancellation?(%Future{kind: :child_workflow, id: id}) do
    next_child_cancellation?(id)
  end

  defp next_persisted_cancellation?(%Future{
         kind: :nexus,
         metadata: %{signature: signature}
       }) do
    next_persisted_command?({:cancel_nexus, signature})
  end

  defp next_persisted_cancellation?(_future), do: false

  defp maybe_replay_cancellation(future) do
    if cancellation_requested?() and next_persisted_cancellation?(future) do
      cancel(future)

      if cancellation_type(future) != :wait_cancellation_completed do
        raise CancelledError, message: "Workflow cancellation requested"
      end
    end
  end

  defp maybe_cancel_pending(future) do
    if cancellation_requested?() do
      case cancellation_type(future) do
        :abandon -> :ok
        _ -> cancel(future)
      end

      case cancellation_type(future) do
        :wait_cancellation_completed -> :ok
        _ -> raise CancelledError, message: "Workflow cancellation requested"
      end
    end
  end

  defp cancellation_type(future) do
    get_in(future, [Access.key(:metadata), Access.key(:cancellation_type)]) || :try_cancel
  end

  defp ready?(%Future{kind: :local_activity, id: id}) do
    state = state_struct!()

    case Map.fetch(state.backoff_local_activities, id) do
      {:ok, %{timer_id: timer_id}} ->
        timer_fired?(state, timer_id) or timer_cancelled?(state, timer_id)

      :error ->
        true
    end
  end

  defp ready?(%Future{kind: :activity, id: id}) do
    match?(
      %{state: state} when state in [:completed, :failed, :timed_out, :cancelled],
      Map.get(state_struct!().index.activities, id)
    )
  end

  defp ready?(%Future{kind: :timer, id: id}),
    do:
      match?(
        %{state: state} when state in [:fired, :cancelled],
        Map.get(state_struct!().index.timers, id)
      )

  defp ready?(%Future{kind: :child_workflow, id: id}) do
    match?(
      %{state: state}
      when state in [:completed, :failed, :timed_out, :cancelled, :terminated, :start_failed],
      Map.get(state_struct!().index.children, id)
    )
  end

  defp ready?(%Future{kind: :nexus, metadata: %{signature: signature}}) do
    match?(
      %{state: state} when state in [:completed, :failed, :timed_out, :cancelled],
      Map.get(state_struct!().index.nexus, signature)
    )
  end

  defp ready?(%Future{kind: kind, metadata: %{signature: signature}})
       when kind in [:external_signal, :external_cancel] do
    match?(
      %{state: state} when state in [:completed, :failed],
      Map.get(state_struct!().index.external, signature)
    )
  end

  defp ready?(_), do: false

  defp block(reason) do
    ensure_mutable!()

    # Capture before throwing removes the Workflow frames that explain the wait.
    stacktrace =
      case Process.info(self(), :current_stacktrace) do
        {:current_stacktrace, stacktrace} -> stacktrace
        _other -> []
      end

    update_state_struct(&%{&1 | blocked_at: {reason, stacktrace}})

    throw({:temporal_blocked, reason})
  end

  defp next_id(counter, prefix) do
    state = state_struct!()
    value = Map.get(state.counters, counter, 0) + 1
    update_state_struct(&%{&1 | counters: Map.put(&1.counters, counter, value)})
    "#{prefix}-#{value}"
  end

  # Missing handlers leave only their own event buffered. Later deliverable events continue in
  # history order so an unknown Signal or Update cannot head-of-line block the Workflow forever.
  defp deliver_external_events do
    state_struct!().external_delivery_order
    |> Enum.filter(&(&1.after_command_count <= state_struct!().command_cursor))
    |> Enum.each(&deliver_external_event/1)
  end

  defp deliver_external_event(%{kind: :signal, id: event_id}) do
    state = state_struct!()

    unless MapSet.member?(state.delivered_signals, event_id) do
      signal = Enum.find(state.index.signals, &(&1.event_id == event_id))

      if signal do
        handler = Map.get(state.signal_handlers, signal.name) || state.default_signal_handler

        if handler do
          update_state_struct(
            &%{&1 | delivered_signals: MapSet.put(&1.delivered_signals, event_id)}
          )

          handler_started(signal.name)

          try do
            intercept(
              :handle_signal,
              %{name: signal.name, args: signal.args},
              &invoke_handler(handler, &1.args, &1.name)
            )

            handler_finished(signal.name)
          catch
            {:temporal_blocked, _reason} = blocked ->
              throw(blocked)

            kind, reason ->
              handler_finished(signal.name)
              :erlang.raise(kind, reason, __STACKTRACE__)
          end
        end
      end
    end
  end

  defp deliver_external_event(%{kind: :update, id: update_id}) do
    state = state_struct!()

    unless MapSet.member?(state.delivered_updates, update_id) do
      update =
        Map.get(state.index.updates, update_id) ||
          Enum.find(state.incoming_updates, &(&1.protocol_instance_id == update_id))

      request = update && Map.get(update, :request)
      input = request && request.input

      entry =
        input &&
          (Map.get(state.update_handlers, input.name) || state.default_update_handler)

      if update && input && entry do
        update_state_struct(
          &%{
            &1
            | delivered_updates: MapSet.put(&1.delivered_updates, update.protocol_instance_id)
          }
        )

        deliver_update(update)
        deliver_external_events()
      end
    end
  end

  defp deliver_external_event(_delivery), do: :ok

  defp deliver_update(update) do
    state = state_struct!()
    name = update.request.input.name
    decoded = Codec.decode(state.codec, update.request.input.args)
    {entry, args} = update_entry_and_args(state, name, decoded)

    case validate_update(entry.validator, args, name) do
      :ok ->
        emit_protocol_message(UpdateProtocol.acceptance(update))
        execute_update_handler(update, entry.handler, args, true)

      {:error, error, stacktrace} ->
        emit_protocol_message(
          UpdateProtocol.rejection(
            update,
            error,
            update_outcome_codec(state.codec, update),
            stacktrace
          )
        )
    end
  end

  defp update_entry_and_args(state, name, decoded) do
    case Map.get(state.update_handlers, name) do
      nil -> {state.default_update_handler, [name | decoded]}
      entry -> {entry, decoded}
    end
  end

  defp validate_update(nil, _args, _name), do: :ok

  defp validate_update(validator, args, name) do
    try do
      case with_read_only_context(:update_validator, fn ->
             intercept(
               :validate_update,
               %{name: name, args: args},
               &invoke_handler(validator, &1.args, &1.name)
             )
           end) do
        false ->
          {:error,
           %ApplicationError{
             message: "Workflow Update validation failed",
             type: "UpdateValidationError"
           }, []}

        {:error, reason} ->
          {:error, reason, []}

        _ ->
          :ok
      end
    catch
      _kind, reason -> {:error, reason, __STACKTRACE__}
    end
  end

  defp execute_update_handler(update, handler, args, emit_completion?) do
    name = update.request.input.name
    previous = state_struct!().current_update

    update_state_struct(&%{&1 | current_update: %{id: update.protocol_instance_id, name: name}})

    handler_started(name)

    outcome =
      try do
        {:ok,
         intercept(
           :handle_update,
           %{name: name, args: args, update_id: update.protocol_instance_id},
           &invoke_handler(handler, &1.args, &1.name)
         )}
      catch
        {:temporal_blocked, _reason} -> :blocked
        _kind, reason -> {:error, reason, __STACKTRACE__}
      after
        # Update handlers may nest, so restore the outer handler rather than clearing it.
        update_state_struct(&%{&1 | current_update: previous})
      end

    # A blocked handler resumes on a later Workflow Task and is still in flight.
    unless outcome == :blocked do
      handler_finished(name)
    end

    if emit_completion? and outcome != :blocked do
      emit_protocol_message(
        UpdateProtocol.completion(
          update,
          outcome,
          update_outcome_codec(state_struct!().codec, update)
        )
      )
    end
  end

  defp emit_protocol_message(message) do
    signature = CommandSignature.protocol_message(message)

    case consume_signature(signature, false) do
      {:replay, _} ->
        :ok

      :new ->
        append_command(Command.protocol_message(message.id))
        update_state_struct(&%{&1 | messages: [message | &1.messages]})
        :ok
    end
  end

  defp execute_queries(state) do
    results =
      Map.new(state.queries, fn {id, query} ->
        {id, execute_query(state, query)}
      end)

    legacy =
      if state.legacy_query, do: execute_query(state_struct!(), state.legacy_query), else: nil

    {results, legacy}
  end

  defp execute_query(state, %{query_type: "__stack_trace"} = _query),
    do: answer_builtin_query(state, fn -> format_stack_trace(state) end)

  defp execute_query(state, %{query_type: "__enhanced_stack_trace"} = _query),
    do: answer_builtin_query(state, fn -> enhanced_stack_trace(state) end)

  defp execute_query(state, %{query_type: "__temporal_workflow_metadata"} = _query),
    do: answer_builtin_query(state, fn -> workflow_metadata() end)

  defp execute_query(state, query) do
    handler = Map.get(state.query_handlers, query.query_type) || state.default_query_handler

    if handler do
      try do
        result =
          with_read_only_context(:query, fn ->
            intercept(
              :handle_query,
              %{
                name: query.query_type,
                args: Codec.decode(state.codec, query.query_args)
              },
              &invoke_handler(handler, &1.args, &1.name)
            )
          end)

        %WorkflowQueryResult{
          result_type: :QUERY_RESULT_TYPE_ANSWERED,
          answer: Codec.encode(state.codec, [result])
        }
      catch
        kind, reason ->
          %WorkflowQueryResult{
            result_type: :QUERY_RESULT_TYPE_FAILED,
            error_message: Exception.format(kind, reason, __STACKTRACE__),
            failure: FailureConverter.to_failure(reason, __STACKTRACE__, state.codec)
          }
      end
    else
      %WorkflowQueryResult{
        result_type: :QUERY_RESULT_TYPE_FAILED,
        error_message: "no query handler registered for #{query.query_type}"
      }
    end
  end

  defp answer_builtin_query(state, build) do
    # Tooling expects JSON, while RawValue still lets configured payload codecs apply.
    payload =
      Temporal.Common.DataConverter.encode_one!(
        Temporal.Common.DataConverter.JSON,
        build.()
      )

    value = %Temporal.Common.RawValue{data: payload.data, metadata: payload.metadata}

    %WorkflowQueryResult{
      result_type: :QUERY_RESULT_TYPE_ANSWERED,
      answer: Codec.encode(state.codec, [value])
    }
  catch
    kind, reason ->
      %WorkflowQueryResult{
        result_type: :QUERY_RESULT_TYPE_FAILED,
        error_message: Exception.format(kind, reason, __STACKTRACE__)
      }
  end

  defp invoke_handler(handler, args, name) do
    {:arity, arity} = Function.info(handler, :arity)

    cond do
      arity == 1 ->
        handler.(args)

      arity == 2 ->
        handler.(name, args)

      arity == 0 ->
        handler.()

      arity == length(args) ->
        apply(handler, args)

      true ->
        raise ArgumentError, "handler arity #{arity} does not match #{length(args)} arguments"
    end
  end

  defp execute_module(module, args) do
    intercept(:execute_workflow, %{module: module, args: args, info: info()}, fn input ->
      module = input.module

      cond do
        function_exported?(module, :execute, 2) -> module.execute(input.args, input.info)
        function_exported?(module, :execute, 1) -> module.execute(input.args)
        true -> raise UndefinedFunctionError, module: module, function: :execute, arity: 1
      end
    end)
  end

  defp intercept(operation, input, fun) do
    case state_struct!().interceptors do
      [] ->
        fun.(input)

      interceptors ->
        # Capture replay state at the command position where the stage begins.
        state = state_struct!()

        input =
          input
          |> Map.put_new(:replaying?, replaying?(state))
          |> Map.put_new(:replaying_history_events?, replaying_history_events?(state))

        Interceptor.call(interceptors, operation, input, fun)
    end
  end

  defp start_args(%Index{start: {_event, attrs}}, codec), do: Codec.decode(codec, attrs.input)
  defp start_args(_index, _codec), do: []

  defp context(task, index, codec, options) do
    {_start_event, start} = index.start
    workflow_execution = task.workflow_execution
    task_queue = task.workflow_execution_task_queue || start.task_queue

    %Context{
      namespace: Keyword.get(options, :namespace, "default"),
      task_queue: task_queue.name,
      workflow_id: workflow_execution.workflow_id,
      run_id: workflow_execution.run_id,
      workflow_type: task.workflow_type.name,
      attempt: start.attempt,
      history_length: index.history_length,
      history_size: index.latest_task_started |> history_size(),
      continued_run_id: start.continued_execution_run_id,
      first_execution_run_id: start.first_execution_run_id,
      original_execution_run_id: start.original_execution_run_id,
      parent: start.parent_workflow_execution,
      headers: Temporal.Common.Payloads.decode_header(start.header, codec),
      memo: decode_fields(start.memo, codec),
      search_attributes: Temporal.Common.SearchAttributes.from_proto(start.search_attributes),
      retry_policy: start.retry_policy,
      cron_schedule: start.cron_schedule,
      last_completion_result: Codec.decode(codec, start.last_completion_result),
      continued_failure: FailureConverter.from_failure(start.continued_failure, codec),
      start_time: timestamp(elem(index.start, 0).event_time),
      task_started_time: timestamp(task.started_time),
      suggest_continue_as_new: suggest_continue?(index.latest_task_started),
      workflow_execution_timeout: duration_ms(start.workflow_execution_timeout),
      workflow_run_timeout: duration_ms(start.workflow_run_timeout),
      workflow_task_timeout: duration_ms(start.workflow_task_timeout),
      priority: Map.get(start, :priority),
      root_execution: Map.get(start, :root_workflow_execution),
      parent_execution: start.parent_workflow_execution,
      worker_deployment_version:
        case Map.get(start, :versioning_override) do
          %{override: {:pinned, %{version: version}}} when not is_nil(version) -> version
          %{pinned_version: version} when version not in [nil, ""] -> version
          _other -> Map.get(start, :worker_deployment_version) || Map.get(start, :build_id)
        end,
      replaying?: task.previous_started_event_id > 0
    }
  end

  defp duration_ms(nil), do: nil
  defp duration_ms(duration), do: Temporal.Common.Duration.to_milliseconds(duration)

  defp decode_fields(nil, _codec), do: %{}

  defp decode_fields(%{fields: fields}, codec),
    do: Map.new(fields, fn {key, payload} -> {key, Codec.decode_one(codec, payload)} end)

  defp history_size(nil), do: 0
  defp history_size({_event, attrs}), do: attrs.history_size_bytes
  defp suggest_continue?(nil), do: false
  defp suggest_continue?({_event, attrs}), do: attrs.suggest_continue_as_new
  defp timestamp(nil), do: nil

  defp timestamp(%Google.Protobuf.Timestamp{seconds: seconds, nanos: nanos}),
    do: DateTime.from_unix!(seconds * 1_000_000_000 + nanos, :nanosecond)

  defp temporal_name(module, :activity) when is_atom(module) do
    if function_exported?(module, :__temporal_activity_type__, 0),
      do: module.__temporal_activity_type__(),
      else: inspect(module)
  end

  defp temporal_name(module, :workflow) when is_atom(module) do
    if function_exported?(module, :__temporal_workflow_type__, 0),
      do: module.__temporal_workflow_type__(),
      else: inspect(module)
  end

  defp temporal_name(name, _kind), do: to_string(name)

  defp raise_failure(failure, %State{} = state), do: raise_failure(failure, state.codec)

  defp raise_failure(failure, codec) do
    case FailureConverter.from_failure(failure, codec) do
      nil -> raise ApplicationError, message: "Temporal operation failed"
      error -> raise error
    end
  end

  defp activity_codec(state, id) do
    case get_in(state.index.activities, [id, :scheduled]) do
      %{} = attrs ->
        Codec.for_activity(
          state.codec,
          attrs.activity_id,
          attrs.activity_type && attrs.activity_type.name,
          attrs.task_queue && attrs.task_queue.name
        )

      _other ->
        state.codec
    end
  end

  defp child_codec(state, id) do
    case get_in(state.index.children, [id, :initiated]) do
      %{} = attrs ->
        Codec.for_child(state.codec,
          workflow_id: attrs.workflow_id,
          workflow_type: attrs.workflow_type && attrs.workflow_type.name,
          task_queue: attrs.task_queue && attrs.task_queue.name,
          namespace: if(attrs.namespace in [nil, ""], do: nil, else: attrs.namespace)
        )

      _other ->
        state.codec
    end
  end

  defp nexus_codec(state, signature) do
    case get_in(state.index.nexus, [signature, :scheduled]) do
      %{} = attrs -> Codec.for_nexus(state.codec, attrs.endpoint, attrs.service, attrs.operation)
      _other -> state.codec
    end
  end

  defp unwrap([]), do: nil
  defp unwrap([value]), do: value
  defp unwrap(values), do: values

  defp ensure_mutable! do
    case state_struct!().read_only_context do
      nil ->
        :ok

      context ->
        label = if context == :query, do: "Query", else: "Workflow Update validator"

        raise ApplicationError,
          message: "Workflow state mutations and commands are not allowed in #{label} handlers",
          type: "ReadOnlyContextError",
          non_retryable: true
    end
  end

  defp with_read_only_context(context, fun) do
    previous = state_struct!().read_only_context
    update_state_struct(&%{&1 | read_only_context: context})

    try do
      fun.()
    after
      update_state_struct(&%{&1 | read_only_context: previous})
    end
  end

  defp state_struct! do
    Process.get(@process_key) || raise "Temporal Workflow API called outside a Workflow execution"
  end

  defp put_state_struct(state), do: Process.put(@process_key, state)
  defp update_state_struct(fun), do: put_state_struct(fun.(state_struct!()))
end
