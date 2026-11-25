defmodule Temporal.Worker do
  @moduledoc """
  OTP-native Temporal Worker for Workflow, Activity, and Nexus tasks.

  A Worker is a supervision tree with independent long-pollers, execution task supervisors,
  concurrency slot suppliers, and rate limiters. Workflow stickiness uses a bounded LRU cache of
  compact history indexes and falls back to durable full Event History on every cache miss or
  discontinuity, so cache contents are never required for correctness.

  Sticky execution is enabled by default with `max_cached_workflows: 1_000`. Use
  `max_cached_workflows: 0` or `sticky_execution: false` to disable it.
  `sticky_workflow_pollers` controls Worker-specific queue pollers, and
  `sticky_queue_schedule_to_start_timeout` defaults to five seconds.

  `shutdown/2` stops normal and sticky pollers before draining in-flight execution tasks. Its
  timeout is one shared graceful-shutdown budget. After expiry, timed-out tasks are killed before
  the Worker receives a bounded orderly cleanup attempt.

  ## Activity rate limits

  Two options limit how fast Activities are dispatched, and they are enforced in different places.

    * `:max_activities_per_second` — applied by *this* Worker to itself, before each Activity poll.
      Each Worker has its own budget, so `n` Workers at 10/s dispatch up to `10 * n` per second.

    * `:max_task_queue_activities_per_second` — applied by the *server*, across every Worker
      polling that Task Queue. A Worker only requests it: the value rides each Activity poll, and
      the server keeps whichever value the most recent poll carried. Two Workers on one queue
      declaring different values is therefore a misconfiguration, not a blend — the effective limit
      flips to whichever of them polled last. Set it to the same value on every Worker on the
      queue, or on none of them.

  Neither is limited when unset.

  ## Encoding headers with the payload codecs

  Headers are written in clear text by default, so tracing and other infrastructure can read them
  without codec keys. `codec_headers: true` runs the connection's payload codec chain over headers
  at this Worker's boundaries instead: headers a Workflow emits on Activities, Child Workflows,
  external Signals and continue-as-new are encoded, and headers arriving at a Workflow or an
  Activity are decoded before interceptors and user code see them.

  Headers supplied through client APIs are never encoded, so the codecs must pass through payloads
  they did not encode. Every Worker that reads the resulting histories — including a replayer —
  needs the option and a compatible codec chain. Nexus headers and gRPC metadata are strings and
  are not affected. Off by default.

  ## What the Worker learns from, and reports to, the server

  As it starts, before its first poll, a Worker describes its Namespace once and adapts to the
  answer; see `Temporal.Worker.NamespaceInfo`. Nothing below is required for a Worker to run:
  against a server that does not answer within a few seconds, the Worker starts anyway and
  behaves as if none of it existed.

    * **Heartbeats.** If the Namespace accepts them, the Worker reports its slots, pollers and
      sticky cache every `:worker_heartbeat_interval` (1 to 60 seconds, default 60; `false` to
      turn off), and tells the server when it shuts down. See `Temporal.Worker.Heartbeat`.
    * **Payload size limits.** A Workflow Task completion or Activity result carrying a field
      larger than the Namespace's limit is not sent. The task is failed instead, retryably, with a
      `PAYLOADS_TOO_LARGE` cause and a `PayloadsTooLarge` application failure, so the reason is
      visible in Event History. `disable_payload_error_limit: true` turns the check off, leaving
      the server to reject the request. A field over 512 KiB is logged as a warning either way.
    * **Poller autoscaling.** A Worker that sets neither `:poller_autoscaling` nor a poller count
      enrols in autoscaling when the Namespace asks Workers to by default. See
      `Temporal.Worker.PollerScaler`.

  `worker_heartbeat: false` removes the process that does all three.

  ## Failing the Workflow Execution instead of the Workflow Task

  A Workflow Task that fails is retried by the server indefinitely. That is the right answer for a
  transient fault and the wrong one for a permanent fault: a nondeterminism error reproduces on
  every replay, so the Workflow Execution is stuck — burning a retry loop and making no progress —
  until a human notices and deploys a fix or terminates it.

  `:workflow_failure_error_types` names the failures for which this Worker would rather end the
  Workflow Execution. When a Workflow Task fails with a matching error, the Worker answers with a
  terminal `FailWorkflowExecution` command instead of failing the task, and the Workflow finishes
  as failed.

      Temporal.Worker.start_link(
        workflow_failure_error_types: [:nondeterminism],
        ...
      )

  Accepts `:nondeterminism` (equivalently `Temporal.Failure.DeterminismError`) and any exception
  module; a failure matches when it is a struct of that module.

  This is destructive and off by default. Ending the execution is *irreversible* — a Workflow that
  would have recovered once a corrected Worker was deployed no longer can, because there is nothing
  left to retry. Turn it on when a stuck-forever Workflow is worse for you than a failed one:
  typically because failure is visible to something that reacts to it (an alert, a parent Workflow,
  a saga compensation) and a wedged execution is not.
  """

  alias Temporal.Client.Connection
  alias Temporal.Common.UUID
  alias Temporal.Worker.{ConnectionOwner, Plugin, Poller, SlotSupplier, WorkflowCache}

  @dynamic_supervisor Temporal.Worker.DynamicSupervisor
  @forced_cleanup_timeout 1_000

  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(options) do
    id = Keyword.get_lazy(options, :id, &UUID.v4/0)

    with {:ok, connection, owns_connection?} <- connection(options) do
      connection_owner =
        if owns_connection?, do: ConnectionOwner.new(connection), else: nil

      options =
        options
        |> Keyword.put(:id, id)
        |> Keyword.put(:connection, connection)
        |> Keyword.put(:owns_connection?, owns_connection?)
        |> Keyword.put(:connection_owner, connection_owner)

      start_worker(options, connection_owner)
    end
  end

  defp start_worker(options, connection_owner) do
    options = apply_plugins!(options, connection_owner)

    case start_supervisor(options, connection_owner) do
      {:ok, worker} = started ->
        notify_start(options, worker)
        started

      not_started ->
        not_started
    end
  end

  defp apply_plugins!(options, connection_owner) do
    case Plugin.apply(options) do
      {:ok, options} ->
        options

      {:error, reason} ->
        close_connection(connection_owner)
        raise ArgumentError, "Worker plugin failed: #{inspect(reason)}"
    end
  end

  defp notify_start(options, worker) do
    Plugin.notify(options, :on_start, worker)
  catch
    kind, reason ->
      Process.unlink(worker)
      Supervisor.stop(worker, :shutdown)
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  defp close_connection(nil), do: :ok
  defp close_connection(connection_owner), do: ConnectionOwner.close(connection_owner)

  @spec start_child(keyword()) :: DynamicSupervisor.on_start_child()
  def start_child(options) do
    spec = %{
      id: {__MODULE__, Keyword.get(options, :id, make_ref())},
      start: {__MODULE__, :start_link, [options]},
      restart: :transient,
      type: :supervisor
    }

    DynamicSupervisor.start_child(Temporal.Worker.DynamicSupervisor, spec)
  end

  @doc """
  Shuts a Worker down in two phases: graceful drain, then force.

  Normal and sticky pollers stop first so no new tasks are accepted, and in-flight Activities are
  told the Worker is draining -- they observe it as a `:worker_shutdown`
  `Temporal.Activity.CancellationDetails`, so an Activity can checkpoint instead of being killed
  mid-write.

  The two budgets are separate on purpose. Sharing one means an expired graceful budget leaves zero
  time to force anything, making the force phase a no-op exactly when it is needed.

      Temporal.Worker.shutdown(worker, graceful_timeout: 30_000, force_timeout: 10_000)
      Temporal.Worker.shutdown(worker, 30_000)   # graceful budget, default force budget

  If the force phase expires with the Worker still alive, this raises
  `Temporal.Worker.ForcedShutdownError` naming what survived. Calling this for an already-dead
  Worker is safe.
  """
  @default_force_timeout 10_000
  @force_timeout_key {__MODULE__, :force_timeout}

  @spec shutdown(pid(), timeout() | keyword()) :: :ok
  def shutdown(worker, timeout \\ 30_000)

  def shutdown(worker, options) when is_list(options) do
    graceful = Keyword.get(options, :graceful_timeout, 30_000)
    force = Keyword.get(options, :force_timeout, @default_force_timeout)

    do_shutdown(worker, graceful, force)
  end

  def shutdown(worker, timeout), do: do_shutdown(worker, timeout, @default_force_timeout)

  defp do_shutdown(worker, timeout, force_timeout) do
    mark_shutting_down(worker)
    notify_shutdown(worker)
    notify_server_of_shutdown(worker)
    deadline = shutdown_deadline(timeout)
    Process.put(@force_timeout_key, force_timeout)
    Process.unlink(worker)
    worker_ref = Process.monitor(worker)

    try do
      case drain(worker, worker_ref, deadline) do
        :ok ->
          case stop_worker(worker, deadline) do
            :ok -> await_down(worker, worker_ref)
            :timeout -> force_shutdown(worker, worker_ref, [])
          end

        {:timeout, tasks} ->
          force_shutdown(worker, worker_ref, tasks)

        :worker_down ->
          :ok

        :force ->
          force_shutdown(worker, worker_ref, [])
      end
    after
      Process.demonitor(worker_ref, [:flush])
      unmark_shutting_down(worker)
    end
  end

  defp mark_shutting_down(worker) do
    Registry.register(Temporal.Worker.Registry, {worker, :shutdown}, nil)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp unmark_shutting_down(worker) do
    Registry.unregister(Temporal.Worker.Registry, {worker, :shutdown})
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp notify_shutdown(worker) do
    if Process.alive?(worker) do
      case Registry.lookup(Temporal.Worker.Registry, {worker, :plugin_states}) do
        [{_owner, states}] -> Plugin.notify([__plugin_states__: states], :on_shutdown, worker)
        [] -> :ok
      end
    else
      :ok
    end
  rescue
    ArgumentError -> :ok
  end

  # Tells the server this Worker is going away, before the pollers stop, so it stops routing
  # sticky Workflow Tasks here. Best-effort and bounded: shutdown never waits on the server.
  defp notify_server_of_shutdown(worker) do
    heartbeat =
      Enum.find_value(children(worker), fn
        {:heartbeat, pid, _type, _modules} when is_pid(pid) -> pid
        _other -> nil
      end)

    Temporal.Worker.Heartbeat.shutting_down(heartbeat, 2_000)
  end

  defp drain(worker, worker_ref, deadline) do
    try do
      terminate_pollers(worker)
      request_task_cancellation(worker)
      await_in_flight_tasks(worker, worker_ref, deadline)
    catch
      :exit, _reason -> :force
    end
  end

  # Tell in-flight Activities to stop as soon as the drain begins. An Activity that observes
  # cancellation can report back, letting the server reschedule immediately rather than waiting out
  # its start-to-close timeout. Delivery is best-effort: work that ignores it is still killed when
  # the budget expires.
  defp request_task_cancellation(worker) do
    case task_supervisor(worker) do
      nil ->
        :ok

      task_supervisor ->
        for task <- Task.Supervisor.children(task_supervisor) do
          send(task, {:temporal_activity_cancel, :worker_shutdown})
        end

        :ok
    end
  catch
    :exit, _reason -> :ok
  end

  defp task_supervisor(worker) do
    Supervisor.which_children(worker)
    |> Enum.find_value(fn
      {:task_supervisor, pid, _type, _modules} when is_pid(pid) -> pid
      _child -> nil
    end)
  end

  @intake_children [:poller_scaler, :eager_dispatch]

  defp terminate_pollers(worker) do
    terminate_intake(worker)

    worker
    |> Supervisor.which_children()
    |> Enum.each(fn
      {{Poller, _, _} = child_id, _pid, _type, _modules} ->
        terminate_poller(worker, child_id)

      _child ->
        :ok
    end)
  end

  defp terminate_intake(worker) do
    children = Supervisor.which_children(worker)

    Enum.each(@intake_children, fn id ->
      if List.keymember?(children, id, 0), do: terminate_poller(worker, id)
    end)
  end

  defp terminate_poller(worker, child_id) do
    case Supervisor.terminate_child(worker, child_id) do
      :ok ->
        case Supervisor.delete_child(worker, child_id) do
          :ok -> :ok
          {:error, :not_found} -> :ok
          {:error, :running} -> :ok
        end

      {:error, :not_found} ->
        :ok
    end
  catch
    :exit, _reason -> :ok
  end

  defp await_in_flight_tasks(worker, worker_ref, deadline) do
    case task_supervisor(worker) do
      task_supervisor when is_pid(task_supervisor) ->
        tasks = Task.Supervisor.children(task_supervisor)

        case await_tasks(tasks, worker, worker_ref, deadline) do
          :timeout -> {:timeout, tasks}
          outcome -> outcome
        end

      _missing_or_restarting ->
        :ok
    end
  end

  defp await_tasks(tasks, worker, worker_ref, deadline) do
    monitors = Enum.map(tasks, &{&1, Process.monitor(&1)})

    try do
      await_task_monitors(monitors, worker, worker_ref, deadline)
    after
      Enum.each(monitors, fn {_task, ref} -> Process.demonitor(ref, [:flush]) end)
    end
  end

  defp await_task_monitors([], _worker, _worker_ref, _deadline), do: :ok

  defp await_task_monitors([{task, task_ref} | monitors], worker, worker_ref, deadline) do
    receive do
      {:DOWN, ^task_ref, :process, ^task, _reason} ->
        await_task_monitors(monitors, worker, worker_ref, deadline)

      {:DOWN, ^worker_ref, :process, ^worker, _reason} ->
        :worker_down
    after
      shutdown_remaining(deadline) -> :timeout
    end
  end

  defp stop_worker(worker, deadline),
    do: stop_worker_with_timeout(worker, shutdown_remaining(deadline))

  defp stop_worker_with_timeout(worker, timeout) do
    try do
      Supervisor.stop(worker, :shutdown, timeout)
    catch
      :exit, _reason -> :timeout
    end
  end

  defp force_shutdown(worker, worker_ref, tasks) do
    deadline = force_deadline()
    task_monitors = Enum.map(tasks, &{&1, Process.monitor(&1)})

    Enum.each(tasks, &Process.exit(&1, :kill))

    Enum.each(task_monitors, fn {task, ref} -> await_down(task, ref) end)
    terminate_timed_out_worker(worker, worker_ref, deadline)
  end

  defp terminate_timed_out_worker(worker, worker_ref, deadline) do
    case terminate_dynamic_child(worker) do
      :terminated ->
        await_down_within(worker, worker_ref, deadline)

      outcome when outcome in [:not_found, :unavailable] ->
        case stop_worker_with_timeout(worker, min_remaining(deadline, @forced_cleanup_timeout)) do
          :ok -> await_down_within(worker, worker_ref, deadline)
          :timeout -> kill_after_dynamic_removal(worker, worker_ref, deadline)
        end
    end
  end

  defp min_remaining(:infinity, fallback), do: fallback

  defp min_remaining(deadline, fallback),
    do: min(max(deadline - System.monotonic_time(:millisecond), 0), fallback)

  defp await_down_within(process, ref, deadline) do
    timeout =
      case deadline do
        :infinity -> :infinity
        _ -> max(deadline - System.monotonic_time(:millisecond), 0)
      end

    receive do
      {:DOWN, ^ref, :process, ^process, _reason} -> :ok
    after
      timeout -> raise Temporal.Worker.ForcedShutdownError, tasks: [process]
    end
  end

  defp kill_after_dynamic_removal(worker, worker_ref, deadline) do
    case terminate_dynamic_child(worker) do
      :terminated ->
        await_down_within(worker, worker_ref, deadline)

      outcome when outcome in [:not_found, :unavailable] ->
        Process.exit(worker, :kill)
        await_down(worker, worker_ref)
    end
  end

  defp terminate_dynamic_child(worker) do
    try do
      case DynamicSupervisor.terminate_child(@dynamic_supervisor, worker) do
        :ok -> :terminated
        {:error, :not_found} -> :not_found
      end
    catch
      :exit, _reason -> :unavailable
    end
  end

  defp await_down(process, ref) do
    receive do
      {:DOWN, ^ref, :process, ^process, _reason} -> :ok
    end
  end

  defp force_deadline do
    case Process.get(@force_timeout_key, @default_force_timeout) do
      :infinity -> :infinity
      timeout -> System.monotonic_time(:millisecond) + timeout
    end
  end

  defp shutdown_deadline(:infinity), do: :infinity

  defp shutdown_deadline(timeout) when is_integer(timeout) and timeout >= 0,
    do: System.monotonic_time(:millisecond) + timeout

  defp shutdown_remaining(:infinity), do: :infinity

  defp shutdown_remaining(deadline),
    do: max(deadline - System.monotonic_time(:millisecond), 0)

  @spec run(keyword()) :: no_return()
  def run(options) do
    {:ok, worker} = start_link(options)
    ref = Process.monitor(worker)

    receive do
      {:DOWN, ^ref, :process, ^worker, reason} -> exit(reason)
    end
  end

  @doc """
  A snapshot of what this Worker is doing right now.

      %{
        alive?: true,
        run_state: :running,
        pollers: %{workflow: 2, workflow_sticky: 2, activity: 2, total: 6},
        slots: %{
          workflow: %{limit: 100, reserved: 2, used: 1, waiting: 0},
          activity: %{limit: 100, reserved: 2, used: 0, waiting: 0}
        },
        cached_workflows: 17,
        workflow_cache: %{size: 17, max_size: 1_000, hits: 94, misses: 6, evictions: 0},
        children: [...]
      }

  `reserved` counts slots this Worker has committed, including the ones its idle pollers are
  holding while they long-poll; `used` counts tasks actually executing. An idle Worker has
  `reserved` equal to its poller count and `used` at zero, which is why the two are reported
  separately rather than as one saturation number.

  `run_state` is `:running`, `:shutting_down` while `shutdown/2` is draining this Worker, or
  `:stopped` once it is gone. A task type with no configured pollers, or a Worker with sticky
  execution disabled, is simply absent from `slots` and `pollers` rather than reported as zero.

  Every reading is best-effort: a component that is restarting or already shut down is omitted,
  because observing a Worker must not be able to crash the process observing it.
  """
  def status(worker) do
    children = children(worker)
    cache = cache_status(children)

    %{
      alive?: Process.alive?(worker),
      run_state: run_state(worker),
      children:
        Enum.map(children, fn {id, pid, type, modules} ->
          %{id: id, pid: pid, type: type, modules: modules}
        end),
      pollers: poller_status(children),
      slots: slot_status(children),
      cached_workflows: if(cache, do: cache.size, else: 0),
      workflow_cache: cache
    }
  end

  defp children(worker) do
    Supervisor.which_children(worker)
  catch
    :exit, _dead_or_restarting -> []
  end

  defp run_state(worker) do
    cond do
      not Process.alive?(worker) -> :stopped
      shutting_down?(worker) -> :shutting_down
      true -> :running
    end
  end

  defp shutting_down?(worker) do
    Registry.lookup(Temporal.Worker.Registry, {worker, :shutdown}) != []
  rescue
    ArgumentError -> false
  end

  @slot_components %{
    workflow_slots: :workflow,
    activity_slots: :activity,
    local_activity_slots: :local_activity,
    nexus_slots: :nexus
  }

  defp slot_status(children) do
    children
    |> Enum.flat_map(fn
      {id, pid, _type, _modules} when is_pid(pid) ->
        case Map.fetch(@slot_components, id) do
          {:ok, task_type} -> slot_entry(task_type, pid)
          :error -> []
        end

      _restarting_child ->
        []
    end)
    |> Map.new()
  end

  defp slot_entry(task_type, pid) do
    case sample(fn -> SlotSupplier.status(pid) end) do
      {:ok, status} -> [{task_type, status}]
      :unavailable -> []
    end
  end

  defp poller_status(children) do
    counts =
      Enum.reduce(children, %{}, fn
        {{Poller, type, _index}, pid, _kind, _modules}, counts when is_pid(pid) ->
          type =
            case type do
              {:dynamic, type} -> type
              type -> type
            end

          Map.update(counts, type, 1, &(&1 + 1))

        _child, counts ->
          counts
      end)

    Map.put(counts, :total, counts |> Map.values() |> Enum.sum())
  end

  defp cache_status(children) do
    found =
      Enum.find(children, &match?({:workflow_cache, pid, _type, _modules} when is_pid(pid), &1))

    case found do
      {:workflow_cache, pid, _type, _modules} ->
        case sample(fn -> WorkflowCache.status(pid) end) do
          {:ok, status} -> status
          :unavailable -> nil
        end

      nil ->
        nil
    end
  end

  defp sample(fun) do
    {:ok, fun.()}
  catch
    :exit, _reason -> :unavailable
  end

  defp start_supervisor(options, nil), do: Temporal.Worker.Supervisor.start_link(options)

  defp start_supervisor(options, connection_owner) do
    try do
      case Temporal.Worker.Supervisor.start_link(options) do
        {:ok, _worker} = started ->
          started

        not_started ->
          ConnectionOwner.close(connection_owner)
          not_started
      end
    catch
      kind, reason ->
        ConnectionOwner.close(connection_owner)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  defp connection(options) do
    case Keyword.get(options, :connection) do
      %Connection{} = connection ->
        {:ok, connection, false}

      nil ->
        client_options =
          options
          |> Keyword.get(:client, [])
          |> Keyword.put_new(:namespace, Keyword.get(options, :namespace, "default"))

        case Connection.connect(client_options) do
          {:ok, connection} -> {:ok, connection, true}
          error -> error
        end
    end
  end
end
