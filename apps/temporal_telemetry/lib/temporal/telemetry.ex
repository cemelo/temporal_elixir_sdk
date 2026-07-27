defmodule Temporal.Telemetry do
  @moduledoc """
  The standard Temporal metric set, as `Telemetry.Metrics` definitions.

  A Grafana dashboard written against a Go or TypeScript Worker filters on metric *names*, *types*
  and *tags* — `temporal_workflow_task_execution_latency`, a histogram, tagged
  `namespace`/`task_queue`/`workflow_type`. That, and not the transport, is the cross-SDK contract.
  The other SDKs happen to get their metrics out of the Rust core; this one derives the same set
  from the `:telemetry` events it already emits.

      children = [
        {TelemetryMetricsPrometheus.Core, metrics: Temporal.Telemetry.definitions()}
      ]

  Because these are plain `Telemetry.Metrics` structs, every BEAM reporter works with no SDK code:
  StatsD, Prometheus, `:telemetry_metrics_console`, Datadog, or your own.

  This application deliberately does **not** depend on `:temporal_worker` or `:temporal_client`.
  `Telemetry.Metrics` attaches by event name, and event names are literals — so the metric set can
  be compiled and inspected without loading a Worker.

  ## OpenTelemetry / OTLP

  There is no maintained *official* OTLP **metrics** path on the BEAM: `opentelemetry_experimental`
  is the metrics SDK, it is at 0.5.1, and its last release was 2024-03-19. This SDK does not depend
  on it and does not ship an exporter for it. The recipe, if you want OTLP anyway, is the same as
  for any other reporter — hand `definitions/1` to a third-party OTLP-capable
  `Telemetry.Metrics` reporter:

      {SomeOtlpReporter, metrics: Temporal.Telemetry.definitions()}

  Traces are a separate matter and are fully supported: see
  `Temporal.Interceptors.OpenTelemetry`.

  ## Units

  Every duration is emitted in `:native` units and converted at the reporter boundary, so `:unit`
  (default `:millisecond`) changes them all consistently. Bucket boundaries are interpreted in the
  configured unit.

  ## What is deliberately absent

  `temporal_workflow_active_thread_count` is **not** implemented and will not be. It counts threads
  in a Java or Go Workflow worker's thread pool. The BEAM has no such pool: a Workflow Task runs in
  a process spawned for it and there is no bounded pool whose exhaustion the number would warn
  about. Publishing a BEAM process count under that name would make a cross-SDK dashboard read as
  if it meant the same thing, and an operator would draw the wrong conclusion from it. A missing
  panel is honest; a wrong one is not.


  ## Options

    * `:prefix` — prepended to every name (default `"temporal_"`). Pass `""` for none.
    * `:global_tags` — a map or keyword list of extra `{tag, value}` pairs put on every metric.
      Values are constants; the keys become labels.
    * `:attach_service_name` — add a `service_name` tag (default `true`).
    * `:service_name` — its value (default `"temporal-elixir-sdk"`). Dashboards that filter
      `service_name="temporal-core-sdk"` can pin that instead of being rewritten.
    * `:buckets` — a map of histogram boundaries keyed by the **unprefixed** metric name, e.g.
      `%{"request_latency" => [10, 100, 1000]}`. Merged over the defaults.
    * `:unit` — the unit durations are reported in (default `:millisecond`).
    * `:only` / `:except` — lists of unprefixed names to include or exclude.

  ## Events these are derived from

  | Event | Emitted by |
  | --- | --- |
  | `[:temporal, :client, :request]` | `Temporal.Client.Metrics`, once per gRPC *attempt* |
  | `[:temporal, :worker, :start]` | `Temporal.Worker.Supervisor` |
  | `[:temporal, :worker, :poller, :start]` | `Temporal.Worker.Poller` |
  | `[:temporal, :worker, :poll, :outcome]` | `Temporal.Worker.Poller` |
  | `[:temporal, :worker, :task, :schedule_to_start]` | `Temporal.Worker.Poller` |
  | `[:temporal, :worker, :slots]` | `Temporal.Worker.Metrics.Collector` (sampled) |
  | `[:temporal, :worker, :pollers]` | `Temporal.Worker.Metrics.Collector` (sampled) |
  | `[:temporal, :worker, :cache]` | `Temporal.Worker.WorkflowCache` |
  | `[:temporal, :worker, :cache, :size]` | `Temporal.Worker.Metrics.Collector` (sampled) |
  | `[:temporal, :workflow, :task, :stop]` | `Temporal.Worker.Executor.Workflow` |
  | `[:temporal, :activity, :execute, :stop]` | `Temporal.Worker.Executor.Activity` |
  | `[:temporal, :activity, :endtoend]` | `Temporal.Worker.Executor.Activity` |
  | `[:temporal, :activity, :task_error]` | `Temporal.Worker.Executor.Activity` |
  | `[:temporal, :activity, :unregistered]` | `Temporal.Worker.Executor.Activity` |
  | `[:temporal, :local_activity, :execute, :stop]` | `Temporal.Workflow.LocalActivity` |
  | `[:temporal, :local_activity, :endtoend]` | `Temporal.Workflow.LocalActivity` |
  | `[:temporal, :nexus, :task, :stop]` | `Temporal.Worker.Executor.Nexus` |
  | `[:temporal, :workflow, :outcome]` | `Temporal.Worker.Executor.Workflow` |
  | `[:temporal, :workflow, :endtoend]` | `Temporal.Worker.Executor.Workflow` |

  Local Activities report from the Runtime rather than from a Worker executor, because they are
  the one execution path with no Worker-side task to hang a span on.
  """

  alias Telemetry.Metrics

  @default_prefix "temporal_"
  @default_service_name "temporal-elixir-sdk"
  @default_unit :millisecond

  @allowed_tags [
    :namespace,
    :task_queue,
    :workflow_type,
    :activity_type,
    :operation,
    :worker_type,
    :poller_type,
    :failure_reason,
    :nexus_service,
    :nexus_operation,
    :service_name
  ]

  # Millisecond boundaries from sdk-core's `define_latency_buckets!`.
  @wf_latency_buckets [
    100,
    500,
    1_000,
    1_500,
    2_000,
    5_000,
    10_000,
    30_000,
    60_000,
    120_000,
    300_000,
    600_000,
    1_800_000,
    3_600_000,
    30_600_000,
    86_400_000
  ]
  @wf_task_buckets [1, 10, 20, 50, 100, 200, 500, 1_000]
  @activity_exec_buckets [50, 100, 500, 1_000, 5_000, 10_000, 60_000]
  @sched_to_start_buckets [100, 500, 1_000, 5_000, 10_000, 100_000, 1_000_000]

  # sdk-core's catch-all histogram boundaries.
  @fallback_buckets [50, 100, 500, 1_000, 2_500, 10_000]

  @default_buckets %{
    "workflow_endtoend_latency" => @wf_latency_buckets,
    "workflow_task_execution_latency" => @wf_task_buckets,
    "workflow_task_replay_latency" => @wf_task_buckets,
    "activity_execution_latency" => @activity_exec_buckets,
    "workflow_task_schedule_to_start_latency" => @sched_to_start_buckets,
    "activity_schedule_to_start_latency" => @sched_to_start_buckets
  }

  @client_request [:temporal, :client, :request]
  @worker_start [:temporal, :worker, :start]
  @poller_start [:temporal, :worker, :poller, :start]
  @poll_outcome [:temporal, :worker, :poll, :outcome]
  @schedule_to_start [:temporal, :worker, :task, :schedule_to_start]
  @slots [:temporal, :worker, :slots]
  @pollers [:temporal, :worker, :pollers]
  @cache [:temporal, :worker, :cache]
  @cache_size [:temporal, :worker, :cache, :size]
  @workflow_task_stop [:temporal, :workflow, :task, :stop]
  @activity_stop [:temporal, :activity, :execute, :stop]
  @activity_endtoend [:temporal, :activity, :endtoend]
  @activity_task_error [:temporal, :activity, :task_error]
  @activity_unregistered [:temporal, :activity, :unregistered]
  @local_activity_stop [:temporal, :local_activity, :execute, :stop]
  @local_activity_endtoend [:temporal, :local_activity, :endtoend]
  @workflow_outcome [:temporal, :workflow, :outcome]
  @workflow_endtoend [:temporal, :workflow, :endtoend]
  @nexus_task_stop [:temporal, :nexus, :task, :stop]

  @doc "The tag keys any `temporal_*` metric is allowed to carry, before `:global_tags`."
  @spec allowed_tags() :: [atom()]
  def allowed_tags, do: @allowed_tags

  @doc "The default histogram boundaries, keyed by unprefixed metric name."
  @spec default_buckets() :: %{String.t() => [number()]}
  def default_buckets, do: @default_buckets

  @doc "The unprefixed names of every metric in the set."
  @spec names() :: [String.t()]
  def names, do: Enum.map(specs(), & &1.name)

  @doc """
  Builds the metric set.

  See the moduledoc for options.
  """
  @spec definitions(keyword()) :: [Metrics.t()]
  def definitions(options \\ []) do
    config = config(options)

    specs()
    |> Enum.filter(fn spec ->
      (is_nil(config.only) or MapSet.member?(config.only, spec.name)) and
        (is_nil(config.except) or not MapSet.member?(config.except, spec.name))
    end)
    |> Enum.map(&build(&1, config))
  end

  defp config(options) do
    global_tags = options |> Keyword.get(:global_tags, %{}) |> Map.new()

    global_tags =
      if Keyword.get(options, :attach_service_name, true) do
        Map.put_new(
          global_tags,
          :service_name,
          Keyword.get(options, :service_name, @default_service_name)
        )
      else
        global_tags
      end

    %{
      prefix: Keyword.get(options, :prefix, @default_prefix),
      global_tags: global_tags,
      global_tag_keys: global_tags |> Map.keys() |> Enum.sort(),
      buckets:
        Map.merge(
          @default_buckets,
          Map.new(Keyword.get(options, :buckets, %{}), fn {name, value} ->
            {to_string(name), value}
          end)
        ),
      unit: Keyword.get(options, :unit, @default_unit),
      only: normalize_names(Keyword.get(options, :only)),
      except: normalize_names(Keyword.get(options, :except))
    }
  end

  defp normalize_names(nil), do: nil
  defp normalize_names(names), do: MapSet.new(names, &to_string/1)

  defp build(spec, config) do
    name = config.prefix <> spec.name
    tags = spec.tags ++ config.global_tag_keys

    options =
      [
        event_name: spec.event,
        measurement: spec.measurement,
        tags: tags,
        tag_values: tag_values(config.global_tags),
        description: spec.description
      ]
      |> put_keep(spec)
      |> put_distribution_options(spec, config)

    apply(Metrics, spec.type, [name, options])
  end

  defp put_keep(options, %{keep: nil}), do: options
  defp put_keep(options, %{keep: keep}), do: Keyword.put(options, :keep, keep)

  defp put_distribution_options(options, %{type: :distribution} = spec, config) do
    buckets = Map.get(config.buckets, spec.name, @fallback_buckets)

    options
    |> Keyword.put(:unit, {:native, config.unit})
    |> Keyword.put(:reporter_options, buckets: buckets)
  end

  defp put_distribution_options(options, _spec, _config), do: options

  # Project event metadata onto the bounded metric tag set.
  defp tag_values(global_tags) do
    fn metadata ->
      Map.merge(
        %{
          namespace: metadata[:namespace] || metadata[:temporal_namespace],
          task_queue: metadata[:task_queue] || metadata[:temporal_task_queue],
          workflow_type: metadata[:workflow_type] || metadata[:temporal_workflow_type],
          activity_type: metadata[:activity_type] || metadata[:temporal_activity_type],
          operation: metadata[:operation],
          worker_type: metadata[:worker_type],
          poller_type: metadata[:poller_type],
          failure_reason: metadata[:failure_reason],
          nexus_service: metadata[:nexus_service],
          nexus_operation: metadata[:nexus_operation]
        },
        global_tags
      )
    end
  end

  defp task_type?(type), do: fn metadata -> metadata[:task_type] == type end

  defp all(predicates),
    do: fn metadata -> Enum.all?(predicates, & &1.(metadata)) end

  defp outcome?(outcome), do: fn metadata -> metadata[:outcome] == outcome end

  defp unary?, do: fn metadata -> metadata[:long_poll?] != true end
  defp long_poll?, do: fn metadata -> metadata[:long_poll?] == true end
  defp failed?, do: fn metadata -> metadata[:status] == :error end

  defp specs do
    client_specs() ++
      worker_specs() ++
      workflow_task_specs() ++
      workflow_outcome_specs() ++
      activity_specs() ++
      local_activity_specs() ++
      nexus_specs()
  end

  # sdk-core does not tag Nexus metrics by service or operation.
  defp nexus_specs do
    [
      %{
        name: "nexus_task_execution_latency",
        type: :distribution,
        event: @nexus_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue],
        keep: nil,
        description: "Time spent executing one Nexus Task"
      },
      %{
        name: "nexus_task_execution_failed",
        type: :counter,
        event: @nexus_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :failure_reason],
        keep: outcome?(:failed),
        description: "Nexus Tasks the Worker could not answer successfully"
      },
      %{
        name: "nexus_task_endtoend_latency",
        type: :distribution,
        event: @nexus_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue],
        keep: outcome?(:ok),
        description: "End-to-end latency of a Nexus Task the Worker answered"
      },
      %{
        name: "nexus_task_schedule_to_start_latency",
        type: :distribution,
        event: @schedule_to_start,
        measurement: :duration,
        tags: [:namespace, :task_queue],
        keep: task_type?(:nexus),
        description: "Time a Nexus Task waited on the Task Queue before starting"
      }
    ]
  end

  defp local_activity_specs do
    [
      %{
        name: "local_activity_total",
        type: :counter,
        event: @local_activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :workflow_type],
        keep: nil,
        description: "Local Activities executed"
      },
      %{
        name: "local_activity_execution_latency",
        type: :distribution,
        event: @local_activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :workflow_type],
        keep: nil,
        description: "Time spent executing one local Activity"
      },
      %{
        name: "local_activity_execution_failed",
        type: :counter,
        event: @local_activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :workflow_type, :failure_reason],
        keep: outcome?(:failed),
        description: "Local Activity executions that failed"
      },
      %{
        name: "local_activity_execution_cancelled",
        type: :counter,
        event: @local_activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :workflow_type],
        keep: outcome?(:cancelled),
        description: "Local Activity executions that ended in cancellation"
      },
      %{
        name: "local_activity_succeed_endtoend_latency",
        type: :distribution,
        event: @local_activity_endtoend,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :workflow_type],
        keep: nil,
        description: "End-to-end latency of a local Activity that succeeded, across all attempts"
      }
    ]
  end

  defp workflow_outcome_specs do
    [
      %{
        name: "workflow_completed",
        type: :counter,
        event: @workflow_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: outcome?(:completed),
        description: "Workflows that completed successfully"
      },
      %{
        name: "workflow_failed",
        type: :counter,
        event: @workflow_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: outcome?(:failed),
        description: "Workflows that failed"
      },
      %{
        name: "workflow_canceled",
        type: :counter,
        event: @workflow_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: outcome?(:cancelled),
        description: "Workflows that were cancelled"
      },
      %{
        name: "workflow_continue_as_new",
        type: :counter,
        event: @workflow_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: outcome?(:continued_as_new),
        description: "Workflows that continued as new"
      },
      %{
        name: "workflow_endtoend_latency",
        type: :distribution,
        event: @workflow_endtoend,
        measurement: :duration,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: nil,
        description: "Time from a Workflow Execution starting to it reaching a terminal state"
      }
    ]
  end

  defp client_specs do
    [
      %{
        name: "request",
        type: :counter,
        event: @client_request,
        measurement: :count,
        tags: [:namespace, :operation],
        keep: unary?(),
        description: "gRPC requests issued, counted per network attempt"
      },
      %{
        name: "request_failure",
        type: :counter,
        event: @client_request,
        measurement: :count,
        tags: [:namespace, :operation],
        keep: all([unary?(), failed?()]),
        description: "gRPC request attempts that failed"
      },
      %{
        name: "request_latency",
        type: :distribution,
        event: @client_request,
        measurement: :duration,
        tags: [:namespace, :operation],
        keep: unary?(),
        description: "Latency of one gRPC request attempt"
      },
      %{
        name: "long_request",
        type: :counter,
        event: @client_request,
        measurement: :count,
        tags: [:namespace, :operation],
        keep: long_poll?(),
        description: "Long-poll gRPC requests issued, counted per network attempt"
      },
      %{
        name: "long_request_failure",
        type: :counter,
        event: @client_request,
        measurement: :count,
        tags: [:namespace, :operation],
        keep: all([long_poll?(), failed?()]),
        description: "Long-poll gRPC request attempts that failed"
      },
      %{
        name: "long_request_latency",
        type: :distribution,
        event: @client_request,
        measurement: :duration,
        tags: [:namespace, :operation],
        keep: long_poll?(),
        description: "Latency of one long-poll gRPC request attempt"
      }
    ]
  end

  defp worker_specs do
    [
      %{
        name: "worker_start",
        type: :counter,
        event: @worker_start,
        measurement: :count,
        tags: [:namespace, :task_queue, :worker_type],
        keep: nil,
        description: "Workers started"
      },
      %{
        name: "poller_start",
        type: :counter,
        event: @poller_start,
        measurement: :count,
        tags: [:namespace, :task_queue, :worker_type, :poller_type],
        keep: nil,
        description: "Pollers started"
      },
      %{
        name: "num_pollers",
        type: :last_value,
        event: @pollers,
        measurement: :count,
        tags: [:namespace, :task_queue, :worker_type, :poller_type],
        keep: nil,
        description: "Pollers currently running"
      },
      %{
        name: "workflow_task_queue_poll_empty",
        type: :counter,
        event: @poll_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: all([task_type?(:workflow), outcome?(:empty)]),
        description: "Workflow Task polls that returned no task"
      },
      %{
        name: "workflow_task_queue_poll_succeed",
        type: :counter,
        event: @poll_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: all([task_type?(:workflow), outcome?(:task)]),
        description: "Workflow Task polls that returned a task"
      },
      %{
        name: "activity_poll_no_task",
        type: :counter,
        event: @poll_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: all([task_type?(:activity), outcome?(:empty)]),
        description: "Activity Task polls that returned no task"
      },
      %{
        name: "nexus_poll_no_task",
        type: :counter,
        event: @poll_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: all([task_type?(:nexus), outcome?(:empty)]),
        description: "Nexus Task polls that returned no task"
      },
      %{
        name: "worker_task_slots_available",
        type: :last_value,
        event: @slots,
        measurement: :available,
        tags: [:namespace, :task_queue, :worker_type],
        keep: nil,
        description: "Slots this Worker may still reserve"
      },
      %{
        name: "worker_task_slots_used",
        type: :last_value,
        event: @slots,
        measurement: :used,
        tags: [:namespace, :task_queue, :worker_type],
        keep: nil,
        description: "Slots currently running a task"
      },
      %{
        name: "sticky_cache_hit",
        type: :counter,
        event: @cache,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: outcome?(:hit),
        description: "Workflow Tasks served from the sticky cache"
      },
      %{
        name: "sticky_cache_miss",
        type: :counter,
        event: @cache,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: outcome?(:miss),
        description: "Workflow Tasks that had to rebuild from history"
      },
      %{
        name: "sticky_cache_size",
        type: :last_value,
        event: @cache_size,
        measurement: :size,
        tags: [:namespace, :task_queue],
        keep: nil,
        description: "Workflow Executions held in the sticky cache"
      },
      %{
        name: "sticky_cache_total_forced_eviction",
        type: :counter,
        event: @cache,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: outcome?(:forced_eviction),
        description: "Cache entries evicted to stay under the size limit"
      }
    ]
  end

  defp workflow_task_specs do
    [
      %{
        name: "workflow_task_execution_latency",
        type: :distribution,
        event: @workflow_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: nil,
        description: "Time spent executing one Workflow Task"
      },
      %{
        name: "workflow_task_execution_failed",
        type: :counter,
        event: @workflow_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :workflow_type, :failure_reason],
        keep: outcome?(:failed),
        description: "Workflow Tasks that failed"
      },
      %{
        name: "workflow_task_schedule_to_start_latency",
        type: :distribution,
        event: @schedule_to_start,
        measurement: :duration,
        tags: [:namespace, :task_queue],
        keep: task_type?(:workflow),
        description: "Time a Workflow Task waited on the Task Queue before starting"
      },
      %{
        name: "workflow_task_replay_latency",
        type: :distribution,
        event: @workflow_task_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :workflow_type],
        keep: fn metadata -> metadata[:replaying?] == true end,
        description: "Time spent replaying history on a Workflow Task that replayed any of it"
      }
    ]
  end

  defp activity_specs do
    [
      %{
        name: "activity_task_received",
        type: :counter,
        event: @poll_outcome,
        measurement: :count,
        tags: [:namespace, :task_queue],
        keep: all([task_type?(:activity), outcome?(:task)]),
        description: "Activity Task polls that returned a task"
      },
      %{
        name: "activity_execution_latency",
        type: :distribution,
        event: @activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type],
        keep: nil,
        description: "Time spent executing one Activity Task"
      },
      %{
        name: "activity_execution_failed",
        type: :counter,
        event: @activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type, :failure_reason],
        keep: outcome?(:failed),
        description: "Activity executions that failed"
      },
      %{
        name: "activity_execution_cancelled",
        type: :counter,
        event: @activity_stop,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type],
        keep: outcome?(:cancelled),
        description: "Activity executions that ended in cancellation"
      },
      %{
        name: "activity_succeed_endtoend_latency",
        type: :distribution,
        event: @activity_endtoend,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type],
        keep: nil,
        description: "Scheduled-to-completed latency of a successful Activity"
      },
      %{
        name: "activity_schedule_to_start_latency",
        type: :distribution,
        event: @schedule_to_start,
        measurement: :duration,
        tags: [:namespace, :task_queue, :activity_type],
        keep: task_type?(:activity),
        description: "Time an Activity Task waited on the Task Queue before starting"
      },
      %{
        name: "activity_task_error",
        type: :counter,
        event: @activity_task_error,
        measurement: :count,
        tags: [:namespace, :task_queue, :activity_type, :failure_reason],
        keep: nil,
        description: "Activity outcomes the Worker could not report to the server"
      },
      %{
        name: "unregistered_activity_invocation",
        type: :counter,
        event: @activity_unregistered,
        measurement: :count,
        tags: [:namespace, :task_queue, :activity_type],
        keep: nil,
        description: "Activity Tasks for a type this Worker has no registration for"
      }
    ]
  end
end
