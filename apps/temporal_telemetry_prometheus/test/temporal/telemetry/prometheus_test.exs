defmodule Temporal.Telemetry.PrometheusTest do
  use ExUnit.Case, async: false

  alias Temporal.Telemetry.Prometheus
  alias Temporal.Telemetry.Prometheus.SyntheticEvents

  @golden Path.join(__DIR__, "../../fixtures/exposition.golden")

  setup do
    name = :"temporal_metrics_#{System.unique_integer([:positive])}"
    start_supervised!({Prometheus, name: name, service_name: "temporal-elixir-sdk"})
    SyntheticEvents.emit_all()
    {:ok, name: name, exposition: Prometheus.scrape(name)}
  end

  # Regenerate with `GOLDEN=overwrite mix test apps/temporal_telemetry_prometheus`.
  test "the exposition text matches the golden file", %{exposition: exposition} do
    actual = normalize(exposition)

    if System.get_env("GOLDEN") == "overwrite" do
      File.mkdir_p!(Path.dirname(@golden))
      File.write!(@golden, actual)
    end

    assert actual == File.read!(@golden)
  end

  test "a histogram bucket line has the cross-SDK shape", %{exposition: exposition} do
    assert exposition =~
             ~s(temporal_workflow_task_execution_latency_bucket{namespace="default",service_name="temporal-elixir-sdk",task_queue="orders",workflow_type="OrderWorkflow",le="10"})
  end

  test "every metric in the set appears in the exposition", %{exposition: exposition} do
    for name <- Temporal.Telemetry.names() do
      assert exposition =~ "# TYPE temporal_#{name} ", "temporal_#{name} is missing"
    end
  end

  test "counters, gauges and histograms render with the right Prometheus types", %{
    exposition: exposition
  } do
    assert exposition =~ "# TYPE temporal_request counter"
    assert exposition =~ "# TYPE temporal_worker_task_slots_available gauge"
    assert exposition =~ "# TYPE temporal_request_latency histogram"
  end

  test "a unary request and a long poll are counted separately", %{exposition: exposition} do
    assert exposition =~
             ~s(temporal_request{namespace="default",operation="StartWorkflowExecution",service_name="temporal-elixir-sdk"} 2)

    assert exposition =~
             ~s(temporal_long_request{namespace="default",operation="PollWorkflowTaskQueue",service_name="temporal-elixir-sdk"} 2)

    assert exposition =~
             ~s(temporal_request_failure{namespace="default",operation="StartWorkflowExecution",service_name="temporal-elixir-sdk"} 1)
  end

  test "gauges report the last sampled value", %{exposition: exposition} do
    assert exposition =~
             ~s(temporal_worker_task_slots_available{namespace="default",service_name="temporal-elixir-sdk",task_queue="orders",worker_type="WorkflowWorker"} 98)

    assert exposition =~
             ~s(temporal_worker_task_slots_used{namespace="default",service_name="temporal-elixir-sdk",task_queue="orders",worker_type="WorkflowWorker"} 2)

    assert exposition =~
             ~s(temporal_sticky_cache_size{namespace="default",service_name="temporal-elixir-sdk",task_queue="orders"} 7)
  end

  test "failure_reason is a bounded label, never a message", %{exposition: exposition} do
    assert exposition =~ ~s(failure_reason="non_determinism_error")
    assert exposition =~ ~s(failure_reason="application_error")
  end

  test "no exposed label is an unbounded identifier", %{exposition: exposition} do
    for label <- ~w(workflow_id run_id activity_id attempt task_token) do
      refute exposition =~ "#{label}=", "#{label} leaked into the exposition"
    end
  end

  test ":service_name can be pinned to what an existing dashboard filters on" do
    name = :"pinned_#{System.unique_integer([:positive])}"
    start_supervised!({Prometheus, name: name, service_name: "temporal-core-sdk"})
    SyntheticEvents.emit_all()

    assert Prometheus.scrape(name) =~ ~s(service_name="temporal-core-sdk")
  end

  test "global tags reach the exposition as labels" do
    name = :"tagged_#{System.unique_integer([:positive])}"
    start_supervised!({Prometheus, name: name, global_tags: %{region: "eu-west-1"}})
    SyntheticEvents.emit_all()

    assert Prometheus.scrape(name) =~ ~s(region="eu-west-1")
  end

  describe "Plug" do
    test "serves the exposition as text/plain", %{name: name} do
      conn =
        Plug.Test.conn(:get, "/metrics")
        |> Temporal.Telemetry.Prometheus.Plug.call(
          Temporal.Telemetry.Prometheus.Plug.init(name: name)
        )

      assert conn.status == 200
      assert Plug.Conn.get_resp_header(conn, "content-type") == ["text/plain; charset=utf-8"]
      assert conn.resp_body =~ "# TYPE temporal_request counter"
    end
  end

  # ETS order is unstable; preserve line order within each sorted metric block.
  defp normalize(exposition) do
    exposition
    |> String.split("# HELP ", trim: true)
    |> Enum.map(&("# HELP " <> String.trim_trailing(&1)))
    |> Enum.sort()
    |> Enum.join("\n")
    |> Kernel.<>("\n")
  end
end
