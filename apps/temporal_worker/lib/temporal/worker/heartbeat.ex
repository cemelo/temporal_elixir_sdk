defmodule Temporal.Worker.Heartbeat do
  @moduledoc """
  Reports this Worker's state to the server, and tells it when the Worker shuts down.

  As a Worker starts, before it polls, this process calls `DescribeNamespace` once and publishes
  the answer as `Temporal.Worker.NamespaceInfo`. If the Namespace advertises Worker heartbeats, it
  then sends `RecordWorkerHeartbeat` on an interval — which is what lets the server list live
  Workers with their slots, pollers and sticky cache, without scraping metrics.

  ## Options

    * `:worker_heartbeat_interval` — a duration between 1 and 60 seconds, default 60 seconds.
      `false` or `0` turns heartbeats off; the Namespace is still described, because other parts of
      the Worker use the answer, and the server is still told about shutdown.

  ## Shutdown

  `Temporal.Worker.shutdown/2` sends one `ShutdownWorker` call before it stops polling, carrying a
  final heartbeat with status `SHUTTING_DOWN` when heartbeats are on. The server uses it to stop
  routing sticky Workflow Tasks to a queue nobody will poll again. The call is best-effort: a
  server that does not implement it, or cannot be reached, never delays the shutdown.

  ## What is reported

  Identity (instance key, identity string, host name, OS pid, a per-VM grouping key), the Task
  Queue and deployment version, SDK name and version, start time, slot usage per task type, poller
  counts, task totals with the change since the previous heartbeat, sticky cache counters, plugin
  names, external storage driver types and, on the first heartbeat only, the runtime and platform.

  Host CPU and memory usage are read from `:os_mon` when that application is running — add it to
  your application's `:extra_applications` to have them reported — and sent as zero otherwise.
  """

  use GenServer

  require Logger

  alias Temporal.Api.Deployment.V1.WorkerDeploymentVersion
  alias Temporal.Api.Worker.V1, as: W
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Service
  alias Temporal.Common.{Duration, ExternalStorage}
  alias Temporal.Worker.{NamespaceInfo, Poller, PollerScaler, SlotSupplier, WorkflowCache}

  @default_interval_ms 60_000
  @describe_timeout_ms 3_000
  @grouping_key {__MODULE__, :grouping_key}
  @sdk_name "temporal-elixir"
  @sdk_version Mix.Project.config()[:version] || "0.0.0"

  def start_link(options), do: GenServer.start_link(__MODULE__, options)

  @doc """
  The key grouping every Worker in this VM, as the server sees them.

  Generated once per VM. Workers sharing it are understood to share a process and its resources.
  """
  @spec grouping_key() :: String.t()
  def grouping_key do
    case :persistent_term.get(@grouping_key, nil) do
      nil ->
        key = Temporal.Common.UUID.v4()
        :persistent_term.put(@grouping_key, key)
        :persistent_term.get(@grouping_key)

      key ->
        key
    end
  end

  @doc false
  # Sends ShutdownWorker. Never raises and never waits longer than `timeout`.
  def shutting_down(nil, _timeout), do: :ok

  def shutting_down(heartbeat, timeout) when is_pid(heartbeat) do
    GenServer.call(heartbeat, :shutting_down, timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc false
  def interval_ms(options) do
    case Keyword.get(options, :worker_heartbeat_interval, @default_interval_ms) do
      disabled when disabled in [false, 0, nil] ->
        nil

      interval ->
        milliseconds =
          if is_integer(interval), do: interval, else: Duration.to_milliseconds(interval)

        unless is_integer(milliseconds) and milliseconds >= 1_000 and milliseconds <= 60_000 do
          raise ArgumentError,
                "worker_heartbeat_interval must be between 1 and 60 seconds, or false, got: " <>
                  inspect(interval)
        end

        milliseconds
    end
  end

  @impl true
  def init(options) do
    connection = Keyword.fetch!(options, :connection)

    state = %{
      id: Keyword.fetch!(options, :id),
      supervisor: Keyword.fetch!(options, :supervisor),
      options: options,
      connection: connection,
      namespace: Keyword.get(options, :namespace, connection.namespace),
      interval: interval_ms(options),
      started_at: DateTime.utc_now(),
      last_beat: nil,
      environment_sent?: false,
      beating?: false,
      commands: nil,
      status: :WORKER_STATUS_RUNNING,
      # Task totals as of the previous heartbeat, per slot type, for the per-interval deltas.
      previous_totals: %{}
    }

    {:ok, describe_namespace(state)}
  end

  # Done while starting, so the answer is known before the Worker's first poll. Bounded, so a
  # server that is slow or down delays Worker start by a few seconds at most, and then the Worker
  # runs as it always did.
  defp describe_namespace(state) do
    request = %WS.DescribeNamespaceRequest{namespace: state.namespace}

    case rpc(state, :describe_namespace, request, timeout: @describe_timeout_ms) do
      {:ok, response} ->
        info = NamespaceInfo.from_response(response)
        NamespaceInfo.publish(state.id, info)
        notify_scaler(state, info)
        state = start_commands(state, info)

        if state.interval && NamespaceInfo.capability?(info, :worker_heartbeats) do
          send(self(), :beat)
          %{state | beating?: true}
        else
          state
        end

      {:error, _reason} ->
        # An older server, or one that refused the call.
        state
    end
  end

  @impl true

  def handle_info(:beat, %{beating?: false} = state), do: {:noreply, state}

  def handle_info(:beat, state) do
    {heartbeat, state} = heartbeat(state)

    request = %WS.RecordWorkerHeartbeatRequest{
      namespace: state.namespace,
      identity: state.connection.identity,
      worker_heartbeat: [heartbeat],
      resource_id: "worker:" <> grouping_key()
    }

    case rpc(state, :record_worker_heartbeat, request) do
      {:ok, _response} ->
        Process.send_after(self(), :beat, state.interval)
        {:noreply, %{state | environment_sent?: true}}

      {:error, reason} ->
        if unimplemented?(reason) do
          # The capability said yes and the server said no; asking again cannot help.
          {:noreply, %{state | beating?: false}}
        else
          Logger.debug("Temporal Worker heartbeat failed: #{inspect(reason)}")
          Process.send_after(self(), :beat, state.interval)
          {:noreply, state}
        end
    end
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def handle_call(:shutting_down, _from, state) do
    state = stop_commands(%{state | status: :WORKER_STATUS_SHUTTING_DOWN})

    {final, state} =
      if state.beating?, do: heartbeat(state), else: {nil, state}

    request = %WS.ShutdownWorkerRequest{
      namespace: state.namespace,
      identity: state.connection.identity,
      sticky_task_queue: sticky_task_queue(state.options),
      reason: "graceful shutdown",
      worker_heartbeat: final,
      worker_instance_key: state.id,
      task_queue: Keyword.fetch!(state.options, :task_queue),
      task_queue_types: task_queue_types(state.options)
    }

    # Best-effort: an old server answers Unimplemented, and a dead one does not answer. The
    # short timeout keeps an unreachable server from eating into the drain budget.
    _ignored = rpc(state, :shutdown_worker, request, timeout: 1_500)
    {:reply, :ok, %{state | beating?: false}}
  end

  defp sticky_task_queue(options) do
    if Keyword.get(options, :sticky_execution, false),
      do: Keyword.get(options, :sticky_task_queue, ""),
      else: ""
  end

  defp task_queue_types(options) do
    for {option, type} <- [
          workflow_pollers: :TASK_QUEUE_TYPE_WORKFLOW,
          activity_pollers: :TASK_QUEUE_TYPE_ACTIVITY,
          nexus_pollers: :TASK_QUEUE_TYPE_NEXUS
        ],
        Keyword.get(options, option, 0) > 0,
        do: type
  end

  # The server may push commands to this Worker; see `Temporal.Worker.Commands`.
  defp start_commands(state, info) do
    if NamespaceInfo.capability?(info, :worker_commands) and is_nil(state.commands) do
      {:ok, poller} =
        Temporal.Worker.Commands.start_link(
          id: state.id,
          namespace: state.namespace,
          connection: state.connection
        )

      %{state | commands: poller}
    else
      state
    end
  end

  defp stop_commands(%{commands: poller} = state) when is_pid(poller) do
    Process.unlink(poller)
    Process.exit(poller, :shutdown)
    %{state | commands: nil}
  end

  defp stop_commands(state), do: state

  defp notify_scaler(state, info) do
    case Keyword.get(state.options, :poller_scaler) do
      nil -> :ok
      scaler -> PollerScaler.namespace_info(scaler, info)
    end
  end

  defp rpc(state, name, request, options \\ []) do
    Service.rpc(state.connection, :workflow, name, request, options)
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp unimplemented?(reason) do
    case reason do
      %GRPC.RPCError{status: 12} -> true
      %{status: 12} -> true
      _other -> Temporal.Client.Error.grpc_status(reason) == 12
    end
  rescue
    _error -> false
  end

  # -- building the heartbeat ------------------------------------------------

  defp heartbeat(state) do
    now = DateTime.utc_now()
    monotonic = System.monotonic_time(:millisecond)
    children = children(state.supervisor)
    pollers = poller_counts(children)
    scaler = scaler_counts(state.options)
    cache = cache_status(state)

    slot_types = [:workflow, :activity, :nexus, :local_activity]
    statuses = Map.new(slot_types, &{&1, slot_status(state, &1)})
    {cpu, memory} = host_usage()

    heartbeat = %W.WorkerHeartbeat{
      worker_instance_key: state.id,
      worker_identity: state.connection.identity,
      host_info: %W.WorkerHostInfo{
        host_name: host_name(),
        worker_grouping_key: grouping_key(),
        process_id: System.pid(),
        current_host_cpu_usage: cpu,
        current_host_mem_usage: memory
      },
      task_queue: Keyword.fetch!(state.options, :task_queue),
      deployment_version: deployment_version(Keyword.get(state.options, :deployment_options)),
      sdk_name: @sdk_name,
      sdk_version: @sdk_version,
      status: state.status,
      start_time: timestamp(state.started_at),
      heartbeat_time: timestamp(now),
      elapsed_since_last_heartbeat:
        state.last_beat && Duration.to_proto({monotonic - state.last_beat, :millisecond}),
      workflow_task_slots_info: slots(state, :workflow, statuses),
      activity_task_slots_info: slots(state, :activity, statuses),
      nexus_task_slots_info: slots(state, :nexus, statuses),
      local_activity_slots_info: slots(state, :local_activity, statuses),
      workflow_poller_info: poller_info(pollers, scaler, :workflow),
      workflow_sticky_poller_info: poller_info(pollers, %{}, :workflow_sticky),
      activity_poller_info: poller_info(pollers, scaler, :activity),
      nexus_poller_info: poller_info(pollers, scaler, :nexus),
      total_sticky_cache_hit: cache[:hits] || 0,
      total_sticky_cache_miss: cache[:misses] || 0,
      current_sticky_cache_size: cache[:size] || 0,
      plugins: plugins(state.options),
      drivers: drivers(state.connection),
      environment: if(state.environment_sent?, do: nil, else: environment())
    }

    totals =
      for {type, %{} = status} <- statuses, into: %{} do
        {type, {Map.get(status, :processed, 0), Map.get(status, :failed, 0)}}
      end

    {heartbeat, %{state | last_beat: monotonic, previous_totals: totals}}
  end

  # Host load as fractions between 0 and 1. Read from `:os_mon` when the application is running;
  # it is optional, and without it both are reported as zero rather than guessed.
  @doc false
  def host_usage do
    if Code.ensure_loaded?(:cpu_sup) and is_pid(Process.whereis(:os_mon_sup)) do
      cpu =
        case apply(:cpu_sup, :util, []) do
          busy when is_number(busy) -> busy / 100
          _unavailable -> 0.0
        end

      data = apply(:memsup, :get_system_memory_data, [])
      total = Keyword.get(data, :total_memory) || Keyword.get(data, :system_total_memory)
      free = Keyword.get(data, :available_memory) || Keyword.get(data, :free_memory, 0)

      memory = if is_integer(total) and total > 0, do: (total - free) / total, else: 0.0
      {clamp(cpu), clamp(memory)}
    else
      {0.0, 0.0}
    end
  catch
    _kind, _reason -> {0.0, 0.0}
  end

  defp clamp(value), do: value |> max(0.0) |> min(1.0)

  defp slot_status(state, type) do
    safe(fn ->
      supplier = via(state, :"#{type}_slots")
      Map.merge(SlotSupplier.status(supplier), SlotSupplier.totals(supplier))
    end)
  end

  defp deployment_version(%{deployment_name: name, build_id: build_id})
       when is_binary(name) and is_binary(build_id),
       do: %WorkerDeploymentVersion{deployment_name: name, build_id: build_id}

  defp deployment_version(_none), do: nil

  defp slots(state, type, statuses) do
    case Map.get(statuses, type) do
      %{} = status ->
        limit = Map.get(status, :limit)
        reserved = Map.get(status, :reserved, Map.get(status, :used, 0))
        processed = Map.get(status, :processed, 0)
        failed = Map.get(status, :failed, 0)
        {previous_processed, previous_failed} = Map.get(state.previous_totals, type, {0, 0})

        %W.WorkerSlotsInfo{
          current_available_slots: if(is_integer(limit), do: max(limit - reserved, 0), else: 0),
          current_used_slots: Map.get(status, :used, 0),
          slot_supplier_kind: slot_supplier_kind(state.options, type),
          total_processed_tasks: processed,
          total_failed_tasks: failed,
          last_interval_processed_tasks: max(processed - previous_processed, 0),
          last_interval_failure_tasks: max(failed - previous_failed, 0)
        }

      _unavailable ->
        nil
    end
  end

  defp slot_supplier_kind(options, type) do
    case options |> Keyword.get(:tuner, []) |> Keyword.get(type) do
      nil -> "Fixed"
      Temporal.Worker.SlotSupplier.Fixed -> "Fixed"
      {Temporal.Worker.SlotSupplier.Fixed, _options} -> "Fixed"
      Temporal.Worker.SlotSupplier.ResourceBased -> "ResourceBased"
      {Temporal.Worker.SlotSupplier.ResourceBased, _options} -> "ResourceBased"
      {module, _options} -> inspect(module)
      module -> inspect(module)
    end
  end

  defp poller_info(pollers, scaler, type) do
    current = Map.get(pollers, type, 0)
    autoscaling? = Map.has_key?(scaler, type)

    %W.WorkerPollerInfo{
      current_pollers: current,
      is_autoscaling: autoscaling?,
      target_pollers: if(autoscaling?, do: Map.fetch!(scaler, type), else: current)
    }
  end

  defp poller_counts(children) do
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
  end

  defp scaler_counts(options) do
    case Keyword.get(options, :poller_scaler) do
      nil ->
        %{}

      scaler ->
        case safe(fn -> PollerScaler.targets(scaler) end) do
          %{} = targets -> targets
          _unavailable -> %{}
        end
    end
  end

  defp cache_status(state) do
    if Keyword.get(state.options, :sticky_execution, false) do
      case safe(fn -> WorkflowCache.status(via(state, :workflow_cache)) end) do
        %{} = status -> status
        _unavailable -> %{}
      end
    else
      %{}
    end
  end

  defp plugins(options) do
    options
    |> Keyword.get(:__plugin_states__, [])
    |> Enum.map(fn {module, _state} ->
      version =
        if function_exported?(module, :version, 0), do: to_string(module.version()), else: ""

      %W.PluginInfo{name: inspect(module), version: version}
    end)
    |> Enum.sort_by(& &1.name)
  end

  defp drivers(connection) do
    connection
    |> Map.get(:external_storage)
    |> ExternalStorage.driver_types()
    |> Enum.sort()
    |> Enum.map(&%W.StorageDriverInfo{type: &1})
  end

  @doc false
  def environment do
    %W.EnvironmentInfo{
      runtimes: [
        %W.EnvironmentInfo.Runtime{
          type: :RUNTIME_TYPE_NATIVE,
          version: "erlang/otp-#{System.otp_release()} elixir-#{System.version()}"
        }
      ],
      hosting_environments: hosting_environments(),
      platform: platform()
    }
  end

  defp hosting_environments do
    for {type, variables} <- [
          HOSTING_ENVIRONMENT_TYPE_K8S: ["KUBERNETES_SERVICE_HOST"],
          HOSTING_ENVIRONMENT_TYPE_AWS_LAMBDA: ["AWS_LAMBDA_FUNCTION_NAME"],
          HOSTING_ENVIRONMENT_TYPE_AWS_ECS: [
            "ECS_CONTAINER_METADATA_URI",
            "ECS_CONTAINER_METADATA_URI_V4"
          ],
          HOSTING_ENVIRONMENT_TYPE_GOOGLE_CLOUD_RUN: [
            "K_SERVICE",
            "CLOUD_RUN_JOB",
            "CLOUD_RUN_WORKER_POOL"
          ],
          HOSTING_ENVIRONMENT_TYPE_GOOGLE_APP_ENGINE: ["GAE_SERVICE"],
          HOSTING_ENVIRONMENT_TYPE_AZURE_FUNCTIONS: ["FUNCTIONS_EXTENSION_VERSION"],
          HOSTING_ENVIRONMENT_TYPE_AZURE_APP_SERVICE: ["WEBSITE_SITE_NAME"],
          HOSTING_ENVIRONMENT_TYPE_AZURE_CONTAINER_APPS: [
            "CONTAINER_APP_NAME",
            "CONTAINER_APP_JOB_NAME"
          ]
        ],
        Enum.any?(variables, &(System.get_env(&1) not in [nil, ""])),
        do: %W.EnvironmentInfo.HostingEnvironment{type: type}
  end

  defp platform do
    architecture =
      case :erlang.system_info(:system_architecture) |> to_string() do
        "x86_64" <> _rest -> :ARCHITECTURE_AMD64
        "amd64" <> _rest -> :ARCHITECTURE_AMD64
        "aarch64" <> _rest -> :ARCHITECTURE_ARM64
        "arm64" <> _rest -> :ARCHITECTURE_ARM64
        _other -> :ARCHITECTURE_UNSPECIFIED
      end

    version =
      case :os.version() do
        {major, minor, patch} -> "#{major}.#{minor}.#{patch}"
        other -> to_string(other)
      end

    case :os.type() do
      {:unix, :darwin} ->
        %W.EnvironmentInfo.Platform{
          variant:
            {:macos,
             %W.EnvironmentInfo.MacOSPlatform{version: version, architecture: architecture}}
        }

      {:unix, :linux} ->
        %W.EnvironmentInfo.Platform{
          variant:
            {:linux,
             %W.EnvironmentInfo.LinuxPlatform{version: version, architecture: architecture}}
        }

      {:win32, _name} ->
        %W.EnvironmentInfo.Platform{
          variant:
            {:windows,
             %W.EnvironmentInfo.WindowsPlatform{version: version, architecture: architecture}}
        }

      _other ->
        nil
    end
  end

  defp host_name do
    case :inet.gethostname() do
      {:ok, name} -> to_string(name)
      _error -> ""
    end
  end

  defp timestamp(%DateTime{} = time) do
    microseconds = DateTime.to_unix(time, :microsecond)

    %Google.Protobuf.Timestamp{
      seconds: div(microseconds, 1_000_000),
      nanos: rem(microseconds, 1_000_000) * 1_000
    }
  end

  defp children(supervisor) do
    Supervisor.which_children(supervisor)
  catch
    :exit, _dead_or_shutting_down -> []
  end

  defp via(state, component), do: Temporal.Worker.Supervisor.via(state.id, component)

  defp safe(fun) do
    fun.()
  catch
    :exit, _reason -> nil
  end
end
