defmodule Temporal.TelemetryTest do
  use ExUnit.Case, async: true

  @fixture Path.join(__DIR__, "../fixtures/metric_parity.txt")

  defp triple(definition) do
    type = definition.__struct__ |> Module.split() |> List.last()

    Enum.join(definition.name, "_") <>
      "|" <> type <> "|" <> Enum.map_join(Enum.sort(definition.tags), ",", &Atom.to_string/1)
  end

  defp name(definition), do: Enum.join(definition.name, "_")

  defp by_name(definitions, name),
    do: Enum.find(definitions, &(name(&1) == name)) || flunk("no metric named #{name}")

  describe "cross-SDK parity" do
    test "every {name, type, tags} triple matches the checked-in fixture" do
      expected = @fixture |> File.read!() |> String.split("\n", trim: true) |> Enum.sort()
      actual = Temporal.Telemetry.definitions() |> Enum.map(&triple/1) |> Enum.sort()

      assert actual == expected
    end

    @core_fixture Path.join(__DIR__, "../fixtures/sdk_core_metrics.txt")

    defp core_metrics do
      @core_fixture
      |> File.read!()
      |> String.split("\n", trim: true)
      |> Enum.reject(&String.starts_with?(&1, "#"))
      |> Enum.map(fn line ->
        [name, status | _rest] = String.split(line, "\t")
        {name, status}
      end)
    end

    test "every name this SDK publishes is either sdk-core's or explicitly declared as ours" do
      declared = Map.new(core_metrics())

      for definition <- Temporal.Telemetry.definitions() do
        unprefixed = definition |> name() |> String.replace_prefix("temporal_", "")

        assert Map.has_key?(declared, unprefixed),
               """
               `temporal_#{unprefixed}` is published under the cross-SDK prefix but appears \
               nowhere in test/fixtures/sdk_core_metrics.txt. Either it is a real sdk-core metric \
               (add it with status `core` and a citation) or it is this SDK's own (add it with \
               status `ours` and say why no core equivalent exists). Shipping an undeclared \
               `temporal_*` name makes a dashboard look portable when it is not.
               """
      end
    end

    @unimplemented []

    test "the standard metrics this SDK does not yet emit are the ones we say they are" do
      published =
        Temporal.Telemetry.definitions()
        |> Enum.map(&(&1 |> name() |> String.replace_prefix("temporal_", "")))
        |> MapSet.new()

      missing =
        core_metrics()
        |> Enum.filter(fn {_name, status} -> status == "core" end)
        |> Enum.map(&elem(&1, 0))
        |> Enum.reject(&MapSet.member?(published, &1))
        |> Enum.sort()

      assert missing == Enum.sort(@unimplemented),
             "the unimplemented-metric list is out of date: #{inspect(missing)}"
    end

    test "the set has no duplicate names" do
      names = Temporal.Telemetry.definitions() |> Enum.map(&name/1)
      assert names == Enum.uniq(names)
    end

    test "every metric is attached to a [:temporal | _] event" do
      for definition <- Temporal.Telemetry.definitions() do
        assert [:temporal | _rest] = definition.event_name
      end
    end
  end

  describe "tag cardinality" do
    test "no metric uses a tag outside the allowlist" do
      allowed = MapSet.new(Temporal.Telemetry.allowed_tags())

      for definition <- Temporal.Telemetry.definitions() do
        extra = definition.tags |> MapSet.new() |> MapSet.difference(allowed)

        assert MapSet.size(extra) == 0,
               "#{name(definition)} carries disallowed tags: #{inspect(MapSet.to_list(extra))}"
      end
    end

    test "global tag keys are the only thing that widens the allowlist" do
      allowed = MapSet.new(Temporal.Telemetry.allowed_tags() ++ [:region, :cluster])

      definitions =
        Temporal.Telemetry.definitions(global_tags: %{region: "eu-west-1", cluster: "a"})

      for definition <- definitions do
        assert MapSet.subset?(MapSet.new(definition.tags), allowed)
      end
    end

    test "no metric is tagged by an unbounded identifier" do
      forbidden = MapSet.new([:workflow_id, :run_id, :activity_id, :attempt, :task_token])

      for definition <- Temporal.Telemetry.definitions() do
        assert MapSet.disjoint?(MapSet.new(definition.tags), forbidden),
               "#{name(definition)} is tagged by an unbounded identifier"
      end
    end

    test "tag_values never produces a forbidden key, however rich the event metadata" do
      definition =
        Temporal.Telemetry.definitions() |> by_name("temporal_activity_execution_latency")

      values =
        definition.tag_values.(%{
          activity_type: "Charge",
          activity_id: "act-1",
          workflow_id: "wf-1",
          run_id: "run-1",
          attempt: 3,
          task_token: "opaque",
          temporal_namespace: "default",
          temporal_task_queue: "queue"
        })

      refute Map.has_key?(values, :workflow_id)
      refute Map.has_key?(values, :run_id)
      refute Map.has_key?(values, :activity_id)
      refute Map.has_key?(values, :attempt)
      refute Map.has_key?(values, :task_token)
      assert values.namespace == "default"
      assert values.task_queue == "queue"
      assert values.activity_type == "Charge"
    end
  end

  describe "options" do
    test ":prefix replaces the default" do
      names = Temporal.Telemetry.definitions(prefix: "tmprl_") |> Enum.map(&name/1)

      assert "tmprl_request_latency" in names
      refute Enum.any?(names, &String.starts_with?(&1, "temporal_"))
    end

    test "an empty prefix leaves the bare names" do
      names = Temporal.Telemetry.definitions(prefix: "") |> Enum.map(&name/1)

      assert "request_latency" in names
      assert "worker_task_slots_available" in names
    end

    test ":global_tags become tags with constant values" do
      definition =
        Temporal.Telemetry.definitions(global_tags: [region: "eu-west-1"])
        |> by_name("temporal_request")

      assert :region in definition.tags
      assert definition.tag_values.(%{namespace: "ns", operation: "Op"}).region == "eu-west-1"
    end

    test ":buckets are keyed by the unprefixed name, so a custom prefix still applies them" do
      definition =
        Temporal.Telemetry.definitions(
          prefix: "tmprl_",
          buckets: %{"request_latency" => [1, 2, 3]}
        )
        |> by_name("tmprl_request_latency")

      assert definition.reporter_options[:buckets] == [1, 2, 3]
    end

    # Expected boundaries from sdk-core's `define_latency_buckets!`.
    test "histogram boundaries match sdk-core's ladders exactly" do
      definitions = Temporal.Telemetry.definitions()

      buckets = fn name -> by_name(definitions, name).reporter_options[:buckets] end

      assert buckets.("temporal_workflow_task_execution_latency") ==
               [1, 10, 20, 50, 100, 200, 500, 1_000]

      assert buckets.("temporal_activity_execution_latency") ==
               [50, 100, 500, 1_000, 5_000, 10_000, 60_000]

      for name <- [
            "temporal_workflow_task_schedule_to_start_latency",
            "temporal_activity_schedule_to_start_latency"
          ] do
        assert buckets.(name) == [100, 500, 1_000, 5_000, 10_000, 100_000, 1_000_000],
               "#{name} must use core's schedule-to-start ladder"
      end

      for name <- [
            "temporal_request_latency",
            "temporal_long_request_latency",
            "temporal_activity_succeed_endtoend_latency"
          ] do
        assert buckets.(name) == [50, 100, 500, 1_000, 2_500, 10_000],
               "#{name} must fall to core's default ladder"
      end
    end

    test "the Workflow end-to-end ladder is pinned even though its metric ships in 8b" do
      assert Temporal.Telemetry.default_buckets()["workflow_endtoend_latency"] ==
               [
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
    end

    test ":attach_service_name false drops the tag" do
      for definition <- Temporal.Telemetry.definitions(attach_service_name: false) do
        refute :service_name in definition.tags
      end
    end

    test ":service_name pins the value dashboards filter on" do
      definition =
        Temporal.Telemetry.definitions(service_name: "temporal-core-sdk")
        |> by_name("temporal_request")

      assert definition.tag_values.(%{}).service_name == "temporal-core-sdk"
    end

    test ":unit converts the native durations the SDK emits" do
      definition =
        Temporal.Telemetry.definitions(unit: :second) |> by_name("temporal_request_latency")

      assert definition.unit == :second

      native_second = System.convert_time_unit(1, :second, :native)
      assert_in_delta definition.measurement.(%{duration: native_second}), 1.0, 0.001
    end

    test ":only narrows the set" do
      names =
        Temporal.Telemetry.definitions(only: ["request", :request_latency]) |> Enum.map(&name/1)

      assert Enum.sort(names) == ["temporal_request", "temporal_request_latency"]
    end

    test ":except removes from the set" do
      names = Temporal.Telemetry.definitions(except: [:request]) |> Enum.map(&name/1)

      refute "temporal_request" in names
      assert "temporal_request_latency" in names
    end
  end

  describe "recording rules" do
    test "a unary request is counted by temporal_request and not by temporal_long_request" do
      definitions = Temporal.Telemetry.definitions()
      metadata = %{namespace: "ns", operation: "StartWorkflowExecution", long_poll?: false}

      assert by_name(definitions, "temporal_request").keep.(metadata)
      refute by_name(definitions, "temporal_long_request").keep.(metadata)
    end

    test "a long poll is counted by temporal_long_request only" do
      definitions = Temporal.Telemetry.definitions()
      metadata = %{namespace: "ns", operation: "PollWorkflowTaskQueue", long_poll?: true}

      refute by_name(definitions, "temporal_request").keep.(metadata)
      assert by_name(definitions, "temporal_long_request").keep.(metadata)
    end

    test "failures are counted only when the attempt actually failed" do
      definitions = Temporal.Telemetry.definitions()
      failure = by_name(definitions, "temporal_request_failure").keep

      assert failure.(%{long_poll?: false, status: :error})
      refute failure.(%{long_poll?: false, status: :ok})
    end

    test "poll outcomes are routed by task type" do
      definitions = Temporal.Telemetry.definitions()

      assert by_name(definitions, "temporal_workflow_task_queue_poll_empty").keep.(%{
               task_type: :workflow,
               outcome: :empty
             })

      refute by_name(definitions, "temporal_workflow_task_queue_poll_empty").keep.(%{
               task_type: :activity,
               outcome: :empty
             })

      assert by_name(definitions, "temporal_activity_poll_no_task").keep.(%{
               task_type: :activity,
               outcome: :empty
             })

      assert by_name(definitions, "temporal_nexus_poll_no_task").keep.(%{
               task_type: :nexus,
               outcome: :empty
             })
    end

    test "cache counters are routed by outcome" do
      definitions = Temporal.Telemetry.definitions()

      assert by_name(definitions, "temporal_sticky_cache_hit").keep.(%{outcome: :hit})
      assert by_name(definitions, "temporal_sticky_cache_miss").keep.(%{outcome: :miss})

      assert by_name(definitions, "temporal_sticky_cache_total_forced_eviction").keep.(%{
               outcome: :forced_eviction
             })

      refute by_name(definitions, "temporal_sticky_cache_hit").keep.(%{outcome: :miss})
    end

    test "a cancelled Activity is not counted as a failure" do
      definitions = Temporal.Telemetry.definitions()

      refute by_name(definitions, "temporal_activity_execution_failed").keep.(%{
               outcome: :cancelled
             })

      assert by_name(definitions, "temporal_activity_execution_cancelled").keep.(%{
               outcome: :cancelled
             })
    end
  end

  test "temporal_workflow_active_thread_count is deliberately absent" do
    refute "temporal_workflow_active_thread_count" in Enum.map(
             Temporal.Telemetry.definitions(),
             &name/1
           )
  end
end
