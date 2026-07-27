defmodule Temporal.Activity.ObservabilityTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Temporal.Activity.{Context, Logger, Metrics}

  setup do
    Context.attach(%Context{
      connection: %Temporal.Client.Connection{
        channel: nil,
        target: "t",
        namespace: "ns-1",
        identity: "i"
      },
      task: %{task_token: "token-1"},
      namespace: "ns-1",
      task_queue: "tq-1",
      identity: "i",
      activity_id: "act-1",
      activity_type: "Charge",
      workflow_id: "wf-1",
      run_id: "run-1",
      attempt: 3
    })

    on_exit(&Context.detach/0)
    :ok
  end

  describe "Logger" do
    test "tags every entry with the execution it came from" do
      tags = Logger.tags()

      assert tags[:temporal_activity_id] == "act-1"
      assert tags[:temporal_activity_type] == "Charge"
      assert tags[:temporal_workflow_id] == "wf-1"
      assert tags[:temporal_run_id] == "run-1"
      assert tags[:temporal_attempt] == 3
      assert tags[:temporal_task_queue] == "tq-1"
      assert tags[:temporal_namespace] == "ns-1"
    end

    test "emits at each level" do
      assert capture_log(fn -> Logger.info("hello") end) =~ "hello"
      assert capture_log(fn -> Logger.error("bad") end) =~ "bad"
    end

    test "caller metadata is merged on top of the tags" do
      log = capture_log(fn -> Logger.info("charging", amount: 500) end)
      assert log =~ "charging"
    end

    test "raises outside an Activity rather than emitting untagged" do
      Context.detach()

      assert_raise RuntimeError, ~r/outside an Activity execution/, fn ->
        Logger.tags()
      end
    end
  end

  describe "Metrics" do
    setup do
      owner = self()

      :telemetry.attach(
        "activity-metrics-test",
        [:temporal, :activity, :metric],
        fn _e, measurements, metadata, _ -> send(owner, {:metric, measurements, metadata}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("activity-metrics-test") end)
    end

    test "a counter reaches telemetry with tags" do
      Metrics.counter("payments.charged", 2, currency: "usd")

      assert_received {:metric, %{value: 2}, metadata}
      assert metadata.metric == "payments.charged"
      assert metadata.kind == :counter
      assert metadata.currency == "usd"
      assert metadata.temporal_activity_type == "Charge"
      assert metadata.temporal_namespace == "ns-1"
      assert metadata.temporal_task_queue == "tq-1"
    end

    test "the bounded tag set carries no unbounded identifier" do
      Metrics.counter("payments.charged")

      assert_received {:metric, _measurements, metadata}

      for key <- [
            :temporal_activity_id,
            :temporal_workflow_id,
            :temporal_run_id,
            :temporal_attempt
          ] do
        refute Map.has_key?(metadata, key)
      end
    end

    test "config :metric_tags, :legacy restores the old, unbounded metadata" do
      Application.put_env(:temporal_common, :metric_tags, :legacy)
      on_exit(fn -> Application.delete_env(:temporal_common, :metric_tags) end)

      Metrics.counter("payments.charged")

      assert_received {:metric, _measurements, metadata}
      assert metadata.temporal_activity_id == "act-1"
      assert metadata.temporal_run_id == "run-1"
    end

    test "a gauge and a histogram are distinguished by :kind" do
      Metrics.gauge("queue.depth", 10)
      assert_received {:metric, %{value: 10}, %{kind: :gauge}}

      Metrics.histogram("latency", 42)
      assert_received {:metric, %{value: 42}, %{kind: :histogram}}
    end

    test "counter defaults to 1" do
      Metrics.counter("hits")
      assert_received {:metric, %{value: 1}, _}
    end
  end

  describe "Context additions" do
    test "client/0 reuses the Activity's connection" do
      assert %Temporal.Client{connection: %{namespace: "ns-1"}} = Context.client()
    end

    test "task_token/0 exposes the token for async completion" do
      assert Context.task_token() == "token-1"
    end

    test "local?/0 is false for a normal Activity" do
      refute Context.local?()
    end
  end
end
