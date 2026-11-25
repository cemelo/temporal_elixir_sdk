defmodule Temporal.Worker.Supervisor do
  @moduledoc false
  use Supervisor

  alias Temporal.Worker.{
    ConnectionOwner,
    EagerDispatch,
    Metrics,
    Poller,
    RateLimiter,
    PollerScaler,
    SlotSupplier,
    WorkflowCache
  }

  alias Temporal.Worker.Metrics.Collector

  # Every task type defaults to polling when something is registered for it. Registering a Nexus
  # service and silently never polling is indistinguishable from a hang.
  @default_poller_counts %{workflow: 2, activity: 2, nexus: 2}

  def start_link(options), do: Supervisor.start_link(__MODULE__, options)

  @impl true
  def init(options) do
    id = normalize_id(Keyword.fetch!(options, :id))
    options = Keyword.put(options, :id, id)
    task_supervisor = via(id, :tasks)

    options =
      options
      |> apply_plugins!()
      |> normalize_registrations()
      |> normalize_deployment_options()
      |> validate_task_queue_rate!()
      |> validate_workflow_failure_error_types!()
      |> mark_auto_enroll_eligibility()
      |> configure_poller_counts()
      |> configure_poller_scaler(id)
      |> configure_sticky(id)
      |> Keyword.put_new(:local_activity_slots, via(id, :local_activity_slots))
      |> Keyword.put_new(:activity_slots, via(id, :activity_slots))
      |> Keyword.put_new(:task_supervisor, task_supervisor)

    register_plugin_states(options)

    children =
      owned_connection_specs(options) ++
        [
          Supervisor.child_spec({Task.Supervisor, name: task_supervisor}, id: :task_supervisor),
          Supervisor.child_spec(
            {SlotSupplier,
             [name: via(id, :workflow_slots)] ++
               slot_options(options, :workflow, :max_concurrent_workflow_tasks, 100)},
            id: :workflow_slots
          ),
          Supervisor.child_spec(
            {SlotSupplier,
             [name: via(id, :activity_slots)] ++
               slot_options(options, :activity, :max_concurrent_activities, 100)},
            id: :activity_slots
          ),
          Supervisor.child_spec(
            {SlotSupplier,
             [name: via(id, :nexus_slots)] ++
               slot_options(options, :nexus, :max_concurrent_nexus_tasks, 100)},
            id: :nexus_slots
          ),
          Supervisor.child_spec(
            {SlotSupplier,
             [name: via(id, :local_activity_slots)] ++
               slot_options(options, :local_activity, :max_concurrent_local_activities, 100)},
            id: :local_activity_slots
          ),
          Supervisor.child_spec(
            {RateLimiter,
             name: via(id, :activity_rate),
             rate: Keyword.get(options, :max_activities_per_second, :infinity)},
            id: :activity_rate
          ),
          Supervisor.child_spec(
            {RateLimiter,
             name: via(id, :workflow_rate),
             rate: Keyword.get(options, :max_workflow_tasks_per_second, :infinity)},
            id: :workflow_rate
          ),
          Supervisor.child_spec(
            {RateLimiter,
             name: via(id, :nexus_rate),
             rate: Keyword.get(options, :max_nexus_tasks_per_second, :infinity)},
            id: :nexus_rate
          )
        ] ++
        workflow_cache_specs(options, id) ++
        eager_dispatch_specs(options, id, task_supervisor) ++ poller_scaler_specs(options, id)

    pollers =
      poller_specs(:workflow, Keyword.fetch!(options, :workflow_pollers), options) ++
        sticky_poller_specs(options) ++
        poller_specs(:activity, Keyword.fetch!(options, :activity_pollers), options) ++
        poller_specs(:nexus, Keyword.fetch!(options, :nexus_pollers), options)

    report_worker_start(options)

    # The heartbeat process describes the Namespace as it starts, and has to do so before the
    # first poll: a poll tells the server where to push commands for the tasks it hands out, and
    # only the Namespace says whether there is such a place.
    Supervisor.init(children ++ heartbeat_specs(options) ++ pollers ++ collector_specs(options),
      strategy: :one_for_one,
      max_restarts: 20,
      max_seconds: 10
    )
  end

  defp report_worker_start(options) do
    for {type, option} <- [
          {:workflow, :workflow_pollers},
          {:activity, :activity_pollers},
          {:nexus, :nexus_pollers}
        ],
        Keyword.fetch!(options, option) > 0 do
      Metrics.worker_start(%{
        namespace: metrics_namespace(options),
        task_queue: Keyword.fetch!(options, :task_queue),
        task_type: type,
        worker_type: Metrics.worker_type(type)
      })
    end

    :ok
  end

  # It needs a connection to describe the Namespace with, which a Worker built for replay-only
  # tests may not have.
  defp heartbeat_specs(options) do
    if Keyword.has_key?(options, :connection) and Keyword.get(options, :worker_heartbeat, true) do
      # Validated here so a bad interval fails Worker start instead of crash-looping a child.
      _interval = Temporal.Worker.Heartbeat.interval_ms(options)

      [
        Supervisor.child_spec(
          {Temporal.Worker.Heartbeat, Keyword.put(options, :supervisor, self())},
          id: :heartbeat
        )
      ]
    else
      []
    end
  end

  defp collector_specs(options) do
    if Collector.enabled?(options) do
      collector_options =
        options
        |> Keyword.take([:id, :metrics_interval_ms, :sticky_execution, :task_queue])
        |> Keyword.merge(namespace: metrics_namespace(options), supervisor: self())

      [Supervisor.child_spec({Collector, collector_options}, id: :metrics_collector)]
    else
      []
    end
  end

  defp metrics_namespace(options) do
    case Keyword.get(options, :namespace) do
      nil ->
        case Keyword.get(options, :connection) do
          %{namespace: namespace} -> namespace
          _no_connection -> nil
        end

      namespace ->
        namespace
    end
  end

  defp poller_specs(_type, 0, _options), do: []

  defp poller_specs(type, count, options) do
    for index <- 1..count do
      Supervisor.child_spec({Poller, Keyword.merge(options, type: type, poller_id: index)},
        id: {Poller, type, index},
        shutdown: :brutal_kill
      )
    end
  end

  defp sticky_poller_specs(options) do
    if Keyword.fetch!(options, :sticky_execution) do
      count =
        Keyword.get(
          options,
          :sticky_workflow_pollers,
          Keyword.fetch!(options, :workflow_pollers)
        )

      validate_poller_count!(:sticky_workflow_pollers, count)
      validate_poller_registrations!(:sticky_workflow_pollers, count, :workflow, options)
      sticky_poller_specs(options, count)
    else
      []
    end
  end

  defp sticky_poller_specs(_options, 0), do: []

  defp sticky_poller_specs(options, count) when is_integer(count) and count > 0 do
    for index <- 1..count do
      poller_options =
        Keyword.merge(options, type: :workflow, poller_id: index, sticky_poller?: true)

      Supervisor.child_spec({Poller, poller_options},
        id: {Poller, :workflow_sticky, index},
        shutdown: :brutal_kill
      )
    end
  end

  defp owned_connection_specs(options) do
    if Keyword.get(options, :owns_connection?, false) do
      connection_owner =
        case Keyword.get(options, :connection_owner) do
          %ConnectionOwner{} = connection_owner ->
            connection_owner

          nil ->
            options
            |> Keyword.fetch!(:connection)
            |> ConnectionOwner.new()
        end

      [
        Supervisor.child_spec({ConnectionOwner, connection_owner}, id: :connection_owner)
      ]
    else
      []
    end
  end

  defp workflow_cache_specs(options, id) do
    if Keyword.fetch!(options, :sticky_execution) do
      [
        Supervisor.child_spec(
          {
            WorkflowCache,
            name: via(id, :workflow_cache),
            max_size: Keyword.fetch!(options, :max_cached_workflows),
            namespace: metrics_namespace(options),
            task_queue: Keyword.fetch!(options, :task_queue)
          },
          id: :workflow_cache
        )
      ]
    else
      []
    end
  end

  # A Worker only advertises itself for eager dispatch when it actually runs Workflows or
  # Activities and its namespace is known, since the namespace and Task Queue together are the
  # registry key a client looks up. The entry records which of the two it can serve.
  defp eager_dispatch_specs(options, id, task_supervisor) do
    namespace = metrics_namespace(options)

    nothing_registered? =
      map_size(Keyword.fetch!(options, :workflows)) == 0 and
        map_size(Keyword.fetch!(options, :activities)) == 0

    if nothing_registered? or is_nil(namespace) do
      []
    else
      dispatch_options =
        options
        |> Keyword.put(:namespace, namespace)
        |> Keyword.put(:workflow_slots, via(id, :workflow_slots))
        |> Keyword.put(:task_supervisor, task_supervisor)

      [Supervisor.child_spec({EagerDispatch, dispatch_options}, id: :eager_dispatch)]
    end
  end

  defp configure_sticky(options, id) do
    max_size = Keyword.get(options, :max_cached_workflows, 1_000)
    sticky? = Keyword.get(options, :sticky_execution, true)

    unless is_integer(max_size) and max_size >= 0 do
      raise ArgumentError,
            "max_cached_workflows must be a non-negative integer, got: #{inspect(max_size)}"
    end

    unless is_boolean(sticky?) do
      raise ArgumentError, "sticky_execution must be a boolean, got: #{inspect(sticky?)}"
    end

    enabled? = sticky? and max_size > 0

    options
    |> Keyword.put(:sticky_execution, enabled?)
    |> Keyword.put(:max_cached_workflows, max_size)
    |> Keyword.put(:workflow_cache, if(enabled?, do: via(id, :workflow_cache), else: nil))
    |> Keyword.put_new(:sticky_task_queue, "#{Keyword.fetch!(options, :task_queue)}/#{id}")
  end

  defp slot_options(options, kind, legacy_key, default) do
    case options |> Keyword.get(:tuner, []) |> Keyword.get(kind) do
      nil -> [slots: Keyword.get(options, legacy_key, default)]
      module when is_atom(module) -> [policy: {module, []}]
      {module, policy_options} -> [policy: {module, policy_options}]
    end
  end

  # A Worker that configured neither autoscaling nor any poller count left the choice to the
  # server, which may ask for autoscaling by default through a Namespace capability. This has to be
  # recorded before the poller counts are defaulted, after which "unset" is no longer visible.
  defp mark_auto_enroll_eligibility(options) do
    configured? =
      Enum.any?(
        [:poller_autoscaling, :workflow_pollers, :activity_pollers, :nexus_pollers],
        &Keyword.has_key?(options, &1)
      )

    Keyword.put(options, :__poller_auto_enroll__, not configured?)
  end

  defp poller_scaler?(options) do
    Keyword.get(options, :poller_autoscaling, false) == true or
      Keyword.get(options, :__poller_auto_enroll__, false)
  end

  defp configure_poller_scaler(options, id) do
    if poller_scaler?(options) do
      Keyword.put(options, :poller_scaler, via(id, :poller_scaler))
    else
      options
    end
  end

  defp poller_scaler_specs(options, id) do
    if poller_scaler?(options) do
      explicit? = Keyword.get(options, :poller_autoscaling, false) == true

      scaler_options =
        options
        |> Keyword.take([:min_pollers, :max_pollers, :scale_down_interval_ms])
        |> Keyword.merge(
          name: via(id, :poller_scaler),
          supervisor: self(),
          worker_options: options,
          static_counts: static_poller_counts(options),
          active?: explicit?,
          auto_enroll?: not explicit?
        )

      [Supervisor.child_spec({PollerScaler, scaler_options}, id: :poller_scaler)]
    else
      []
    end
  end

  defp static_poller_counts(options) do
    %{
      workflow: Keyword.fetch!(options, :workflow_pollers),
      activity: Keyword.fetch!(options, :activity_pollers),
      nexus: Keyword.fetch!(options, :nexus_pollers)
    }
  end

  defp normalize_id(id) when is_binary(id), do: id
  defp normalize_id(id), do: to_string(id)

  defp apply_plugins!(options) do
    if Keyword.has_key?(options, :__plugin_states__) do
      options
    else
      case Temporal.Worker.Plugin.apply(options) do
        {:ok, options} -> options
        {:error, reason} -> raise ArgumentError, "Worker plugin failed: #{inspect(reason)}"
      end
    end
  end

  defp register_plugin_states(options) do
    case Keyword.get(options, :__plugin_states__, []) do
      [] -> :ok
      states -> Registry.register(Temporal.Worker.Registry, {self(), :plugin_states}, states)
    end

    :ok
  end

  defp normalize_deployment_options(options) do
    case Keyword.fetch(options, :deployment_options) do
      {:ok, deployment_options} ->
        Keyword.put(
          options,
          :deployment_options,
          Temporal.Worker.DeploymentOptions.new!(deployment_options)
        )

      :error ->
        options
    end
  end

  defp validate_task_queue_rate!(options) do
    case Keyword.get(options, :max_task_queue_activities_per_second) do
      nil ->
        options

      rate when is_number(rate) and rate > 0 ->
        options

      rate ->
        raise ArgumentError,
              "max_task_queue_activities_per_second must be a positive number, " <>
                "got: #{inspect(rate)}"
    end
  end

  defp validate_workflow_failure_error_types!(options) do
    types = Keyword.get(options, :workflow_failure_error_types, [])

    unless is_list(types) do
      raise ArgumentError,
            "workflow_failure_error_types must be a list, got: #{inspect(types)}"
    end

    Enum.each(types, &validate_workflow_failure_error_type!/1)
    options
  end

  defp validate_workflow_failure_error_type!(:nondeterminism), do: :ok

  defp validate_workflow_failure_error_type!(module) when is_atom(module) do
    if Code.ensure_loaded?(module) and function_exported?(module, :exception, 1) do
      :ok
    else
      raise ArgumentError,
            "workflow_failure_error_types accepts :nondeterminism or exception modules, got: " <>
              inspect(module)
    end
  end

  defp validate_workflow_failure_error_type!(type) do
    raise ArgumentError,
          "workflow_failure_error_types accepts :nondeterminism or exception modules, got: " <>
            inspect(type)
  end

  defp normalize_registrations(options) do
    options
    |> Keyword.update(:workflows, %{}, &registrations(&1, :workflow))
    |> Keyword.update(:activities, %{}, &registrations(&1, :activity))
    |> Keyword.update(:nexus, %{}, &registrations(&1, :nexus))
  end

  defp configure_poller_counts(options) do
    options
    |> configure_poller_count(:workflow, :workflow_pollers)
    |> configure_poller_count(:activity, :activity_pollers)
    |> configure_poller_count(:nexus, :nexus_pollers)
  end

  defp configure_poller_count(options, type, option) do
    registrations = Keyword.fetch!(options, registration_option(type))

    count =
      case Keyword.fetch(options, option) do
        {:ok, count} -> count
        :error when map_size(registrations) == 0 -> 0
        :error -> Map.fetch!(@default_poller_counts, type)
      end

    validate_poller_count!(option, count)
    validate_poller_registrations!(option, count, type, options)
    Keyword.put(options, option, count)
  end

  defp validate_poller_count!(_option, count) when is_integer(count) and count >= 0, do: :ok

  defp validate_poller_count!(option, count) do
    raise ArgumentError,
          "#{option} must be a non-negative integer, got: #{inspect(count)}"
  end

  defp validate_poller_registrations!(_option, 0, _type, _options), do: :ok

  defp validate_poller_registrations!(option, count, type, options) do
    registrations = Keyword.fetch!(options, registration_option(type))

    if map_size(registrations) == 0 do
      raise ArgumentError,
            "#{option} must be 0 when no #{registration_label(type)} are registered, " <>
              "got: #{inspect(count)}"
    end

    :ok
  end

  defp registration_option(:workflow), do: :workflows
  defp registration_option(:activity), do: :activities
  defp registration_option(:nexus), do: :nexus

  defp registration_label(:workflow), do: "Workflows"
  defp registration_label(:activity), do: "Activities"
  defp registration_label(:nexus), do: "Nexus handlers"

  defp registrations(value, _type) when is_map(value), do: value

  defp registrations(modules, type) when is_list(modules) do
    Map.new(modules, fn module ->
      name =
        case type do
          :workflow ->
            if function_exported?(module, :__temporal_workflow_type__, 0),
              do: module.__temporal_workflow_type__(),
              else: inspect(module)

          :activity ->
            if function_exported?(module, :__temporal_activity_type__, 0),
              do: module.__temporal_activity_type__(),
              else: inspect(module)

          :nexus ->
            if function_exported?(module, :__temporal_nexus_service__, 0),
              do: module.__temporal_nexus_service__(),
              else: inspect(module)
        end

      {name, module}
    end)
  end

  def via(id, component), do: {:via, Registry, {Temporal.Worker.Registry, {id, component}}}
end
