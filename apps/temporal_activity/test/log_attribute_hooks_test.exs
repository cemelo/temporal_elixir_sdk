defmodule Temporal.Activity.LogAttributeHooksTest do
  use ExUnit.Case, async: false

  alias Temporal.Activity.{Context, Logger, Metrics}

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
    def intercept(:log_attributes, _input, _next, _config), do: "not a keyword list"
  end

  defp attach(interceptors) do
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
      attempt: 3,
      interceptors: interceptors
    })

    on_exit(&Context.detach/0)
  end

  test "an interceptor adds an attribute to every log line" do
    attach([{Tagger, nil}])

    assert Logger.tags()[:tenant] == "acme"
    assert Logger.tags()[:temporal_activity_id] == "act-1"
  end

  test "metric tags go through their own stage, not the log one" do
    attach([{Tagger, nil}])

    self = self()

    :telemetry.attach(
      "activity-metric-tags",
      [:temporal, :activity, :metric],
      fn _event, measurements, metadata, _config ->
        send(self, {:metric, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach("activity-metric-tags") end)

    Metrics.counter("payments.charged", 1, currency: "usd")

    assert_received {:metric, %{value: 1}, metadata}
    assert metadata.tier == "gold"
    assert metadata.currency == "usd"
    refute Map.has_key?(metadata, :tenant)
    refute Map.has_key?(metadata, :temporal_run_id)
  end

  test "an interceptor returning a non-keyword result cannot break logging" do
    attach([{Wrecker, nil}])

    assert Logger.tags()[:temporal_activity_id] == "act-1"
  end

  test "with no interceptors the tags are the base set" do
    attach([])

    assert Logger.tags() == Logger.base_tags()
  end
end
