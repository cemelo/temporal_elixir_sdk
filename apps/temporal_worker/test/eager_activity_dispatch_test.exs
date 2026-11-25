defmodule Temporal.Worker.EagerActivityDispatchTest do
  @moduledoc """
  Serving a standalone Activity the server returns inline with `StartActivityExecution`.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.ActivityType
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{EagerDispatch, SlotSupplier}

  defmodule Echo do
    use Temporal.Activity, name: "eager-echo"

    @impl true
    def execute([value]), do: value
  end

  defmodule TestWorkflow do
    use Temporal.Workflow, name: "eager-activity-test-workflow"

    @impl true
    def execute(_args), do: :ok
  end

  defmodule Recorder do
    @moduledoc false
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, %{}}
    end
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Recorder, self()}]
    }
  end

  defp start_worker(registrations) do
    id = "eager-activity-#{System.unique_integer([:positive])}"
    queue = "queue-#{id}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        [
          id: id,
          connection: connection(),
          namespace: "default",
          task_queue: queue,
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false,
          max_concurrent_activities: 1
        ] ++ registrations
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker, 1_000) end)
    {id, queue}
  end

  test "an Activity Worker reserves a slot, runs the eager task, and frees the slot" do
    {id, queue} = start_worker(activities: [Echo])
    slots = Temporal.Worker.Supervisor.via(id, :activity_slots)

    assert {:ok, reservation} = EagerDispatch.reserve_activity("default", queue)
    assert %{reserved: 1} = SlotSupplier.status(slots)

    # The Worker has one Activity slot, so a second eager start is refused rather than queued.
    assert EagerDispatch.reserve_activity("default", queue) == :error

    connection = connection()

    task = %WS.PollActivityTaskQueueResponse{
      task_token: "eager-token",
      activity_id: "activity-1",
      activity_type: %ActivityType{name: "eager-echo"},
      input: Connection.encode(connection, ["hello"]),
      attempt: 1
    }

    assert :ok = EagerDispatch.dispatch(reservation, task)

    assert_receive {:rpc, :respond_activity_task_completed, request}, 15_000
    assert request.task_token == "eager-token"
    assert Connection.decode(connection, request.result) == ["hello"]

    assert_eventually(fn -> match?(%{reserved: 0, used: 0}, SlotSupplier.status(slots)) end)
  end

  test "an unused reservation is released" do
    {id, queue} = start_worker(activities: [Echo])
    slots = Temporal.Worker.Supervisor.via(id, :activity_slots)

    assert {:ok, reservation} = EagerDispatch.reserve_activity("default", queue)
    assert :ok = EagerDispatch.release(reservation)
    assert %{reserved: 0} = SlotSupplier.status(slots)
  end

  test "a Worker with no Activities does not serve eager Activity starts" do
    {_id, queue} = start_worker(workflows: [TestWorkflow])

    assert EagerDispatch.reserve_activity("default", queue) == :error
    assert {:ok, _workflow_reservation} = EagerDispatch.reserve("default", queue)
  end

  test "a Worker with only Activities does not serve eager Workflow starts" do
    {_id, queue} = start_worker(activities: [Echo])

    assert EagerDispatch.reserve("default", queue) == :error
  end

  defp assert_eventually(condition, attempts \\ 1_500) do
    cond do
      condition.() -> :ok
      attempts == 0 -> flunk("condition never became true")
      true -> Process.sleep(10) && assert_eventually(condition, attempts - 1)
    end
  end
end
