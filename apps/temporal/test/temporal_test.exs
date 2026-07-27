defmodule TemporalTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection

  test "public facade starts and shuts down an idle Worker" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker"
    }

    assert {:ok, worker} =
             Temporal.start_worker(
               id: "facade-worker-#{System.unique_integer([:positive])}",
               connection: connection,
               task_queue: "queue",
               sticky_execution: false,
               workflow_pollers: 0,
               activity_pollers: 0,
               nexus_pollers: 0
             )

    assert Process.alive?(worker)
    assert :ok = Temporal.Worker.shutdown(worker)
    refute Process.alive?(worker)
  end
end
