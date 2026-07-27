defmodule Temporal.Workflow.ObservabilityTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Temporal.Workflow.{Context, Logger, Metrics, Runtime}

  defp put_context(replaying?, interceptors \\ []) do
    Process.put(
      {Runtime, :state},
      %Runtime.State{
        interceptors: interceptors,
        persisted_commands: if(replaying?, do: [{:timer, "unconsumed"}], else: []),
        context: %Context{
          namespace: "ns-1",
          workflow_id: "wf-1",
          run_id: "run-1",
          workflow_type: "MyWorkflow",
          task_queue: "tq-1",
          attempt: 2,
          replaying?: replaying?
        }
      }
    )
  end

  setup do
    on_exit(fn -> Process.delete({Runtime, :state}) end)
    :ok
  end

  describe "Logger" do
    test "emits on a live task" do
      put_context(false)
      assert capture_log(fn -> Logger.info("live") end) =~ "live"
    end

    test "is silent during replay, so history length does not flood the log" do
      put_context(true)
      refute capture_log(fn -> Logger.info("replayed") end) =~ "replayed"
    end

    test "tags carry the execution" do
      put_context(false)
      tags = Logger.tags()

      assert tags[:temporal_workflow_id] == "wf-1"
      assert tags[:temporal_run_id] == "run-1"
      assert tags[:temporal_workflow_type] == "MyWorkflow"
      assert tags[:temporal_attempt] == 2
    end
  end

  describe "Metrics" do
    setup do
      owner = self()

      :telemetry.attach(
        "wf-metrics-test",
        [:temporal, :workflow, :metric],
        fn _e, m, meta, _ -> send(owner, {:metric, m, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("wf-metrics-test") end)
    end

    test "emits on a live task" do
      put_context(false)
      Metrics.counter("orders.approved", 3, region: "eu")

      assert_received {:metric, %{value: 3}, meta}
      assert meta.metric == "orders.approved"
      assert meta.region == "eu"
      assert meta.temporal_workflow_type == "MyWorkflow"
      assert meta.temporal_namespace == "ns-1"
      assert meta.temporal_task_queue == "tq-1"
    end

    test "the bounded tag set carries no unbounded identifier" do
      put_context(false)
      Metrics.counter("orders.approved")

      assert_received {:metric, _measurements, meta}

      for key <- [:temporal_workflow_id, :temporal_run_id, :temporal_attempt] do
        refute Map.has_key?(meta, key)
      end
    end

    test "config :metric_tags, :legacy restores the old, unbounded metadata" do
      Application.put_env(:temporal_common, :metric_tags, :legacy)
      on_exit(fn -> Application.delete_env(:temporal_common, :metric_tags) end)

      put_context(false)
      Metrics.counter("orders.approved")

      assert_received {:metric, _measurements, meta}
      assert meta.temporal_workflow_id == "wf-1"
      assert meta.temporal_run_id == "run-1"
    end

    test "is silent during replay, so counts track events not history length" do
      put_context(true)
      Metrics.counter("orders.approved")

      refute_received {:metric, _, _}
    end
  end

  describe "attribute interception" do
    defmodule Tagger do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def operations, do: [:log_attributes, :metric_tags]

      @impl true
      def intercept(:log_attributes, input, next, _config),
        do: next.(%{input | attributes: Keyword.put(input.attributes, :tenant, "acme")})

      def intercept(:metric_tags, input, next, _config) do
        attributes =
          input.attributes
          |> Keyword.delete(:temporal_run_id)
          |> Keyword.put(:tier, "gold")

        next.(%{input | attributes: attributes})
      end
    end

    defmodule Wrecker do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def operations, do: [:log_attributes]

      @impl true
      def intercept(:log_attributes, _input, _next, _config), do: :not_a_keyword_list
    end

    test "an interceptor adds an attribute to every log line" do
      put_context(false, [{Tagger, nil}])

      assert Logger.tags()[:tenant] == "acme"
      assert Logger.tags()[:temporal_workflow_id] == "wf-1"
    end

    test "metric tags go through their own stage, not the log one" do
      owner = self()

      :telemetry.attach(
        "wf-metric-tags-test",
        [:temporal, :workflow, :metric],
        fn _e, m, meta, _ -> send(owner, {:metric, m, meta}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("wf-metric-tags-test") end)

      put_context(false, [{Tagger, nil}])
      Metrics.counter("orders.approved", 1, region: "eu")

      assert_received {:metric, %{value: 1}, meta}
      assert meta.tier == "gold"
      assert meta.region == "eu"
      refute Map.has_key?(meta, :tenant)
      refute Map.has_key?(meta, :temporal_run_id)
    end

    test "an interceptor returning a non-keyword result cannot break logging" do
      put_context(false, [{Wrecker, nil}])

      assert Logger.tags()[:temporal_workflow_id] == "wf-1"
    end

    test "with no interceptors the tags are the base set" do
      put_context(false)

      assert Logger.tags() == Logger.base_tags()
    end
  end
end
