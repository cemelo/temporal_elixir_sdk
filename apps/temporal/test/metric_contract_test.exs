defmodule Temporal.MetricContractTest do
  use ExUnit.Case, async: true

  test "the emitter's tag allowlist and the reporter's are the same set" do
    assert Enum.sort(Temporal.Common.Metrics.allowed_tags()) ==
             Enum.sort(Temporal.Telemetry.allowed_tags())
  end

  test "no forbidden tag is in the allowlist" do
    allowed = MapSet.new(Temporal.Telemetry.allowed_tags())
    forbidden = MapSet.new(Temporal.Common.Metrics.forbidden_tags())

    assert MapSet.disjoint?(allowed, forbidden)
  end

  test "failure_reason values are a closed list of atoms" do
    reasons = Temporal.Common.Metrics.failure_reasons()

    assert Enum.all?(reasons, &is_atom/1)
    assert Temporal.Common.Metrics.failure_reason(%GRPC.RPCError{status: 14}) in reasons
    assert Temporal.Common.Metrics.failure_reason(%RuntimeError{message: "boom"}) in reasons
    assert Temporal.Common.Metrics.failure_reason(:something_unexpected) in reasons
  end

  test "a failure reason never carries the exception message" do
    reason = Temporal.Common.Metrics.failure_reason(%RuntimeError{message: "card 4242 declined"})

    assert is_atom(reason)
    refute reason |> Atom.to_string() |> String.contains?("4242")
  end

  test "starting a Worker reports itself, once per task type it polls for" do
    :telemetry_test.attach_event_handlers(self(), [[:temporal, :worker, :start]])

    on_exit(fn ->
      :telemetry.detach({:telemetry_test, [[:temporal, :worker, :start]], self()})
    end)

    connection = %Temporal.Client.Connection{
      channel: nil,
      target: "test",
      namespace: "metrics-default",
      identity: "worker"
    }

    {:ok, worker} =
      Temporal.start_worker(
        id: "metrics-facade-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: "facade-queue",
        sticky_execution: false,
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker) end)

    refute_received {[:temporal, :worker, :start], _ref, _measurements, _metadata}
  end
end
