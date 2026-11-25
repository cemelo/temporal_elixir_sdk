defmodule Temporal.Worker.PollerAutoscalingTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Taskqueue.V1.PollerScalingDecision
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{Poller, PollerScaler}
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  defmodule TestActivity do
    use Temporal.Activity, name: "poller-autoscaling-activity"

    def execute(_args), do: :ok
  end

  defmodule ScalingInterceptor do
    def intercept(:client_rpc, %{rpc: :poll_activity_task_queue}, _next, {owner, agent}) do
      case Agent.get_and_update(agent, fn taken -> {taken, taken + 1} end) do
        0 ->
          {:ok,
           %WS.PollActivityTaskQueueResponse{
             task_token: <<>>,
             poller_scaling_decision: %PollerScalingDecision{poll_request_delta_suggestion: 2}
           }}

        _later ->
          send(owner, :poll_parked)
          Process.sleep(:infinity)
      end
    end

    def intercept(:client_rpc, input, _next, _transport) do
      raise "unexpected RPC: #{inspect(input.rpc)}"
    end
  end

  test "a scaling suggestion carried on a real poll response adds pollers" do
    {id, worker} = start_worker(activity_pollers: 1, max_pollers: 5)
    scaler = WorkerSupervisor.via(id, :poller_scaler)

    eventually(fn -> assert %{activity: 3} = PollerScaler.status(scaler) end)

    ids = poller_ids(worker)
    assert {Poller, :activity, 1} in ids
    assert {Poller, {:dynamic, :activity}, 2} in ids
    assert {Poller, {:dynamic, :activity}, 3} in ids
  end

  test "the pollers it adds are the ones it can remove, and the declared ones survive" do
    {id, worker} =
      start_worker(activity_pollers: 1, max_pollers: 5, min_pollers: 0, scale_down_interval_ms: 0)

    scaler = WorkerSupervisor.via(id, :poller_scaler)
    eventually(fn -> assert %{activity: 3} = PollerScaler.status(scaler) end)

    PollerScaler.report(scaler, :activity, %PollerScalingDecision{
      poll_request_delta_suggestion: -10
    })

    eventually(fn -> assert %{activity: 1} = PollerScaler.status(scaler) end)

    ids = poller_ids(worker)
    assert ids == [{Poller, :activity, 1}]
  end

  test "an autoscaled poller is counted as an Activity poller by status/1" do
    {id, worker} = start_worker(activity_pollers: 1, max_pollers: 5)
    scaler = WorkerSupervisor.via(id, :poller_scaler)

    eventually(fn -> assert %{activity: 3} = PollerScaler.status(scaler) end)
    eventually(fn -> assert %{activity: 3, total: 3} = Temporal.Worker.status(worker).pollers end)

    refute Map.has_key?(Temporal.Worker.status(worker).pollers, {:dynamic, :activity})
  end

  test "an autoscaled poller is counted by temporal_num_pollers" do
    :telemetry_test.attach_event_handlers(self(), [[:temporal, :worker, :pollers]])

    on_exit(fn ->
      :telemetry.detach({:telemetry_test, [[:temporal, :worker, :pollers]], self()})
    end)

    {id, _worker} =
      start_worker(activity_pollers: 1, max_pollers: 5, metrics_interval_ms: 20)

    eventually(fn ->
      assert %{activity: 3} = PollerScaler.status(WorkerSupervisor.via(id, :poller_scaler))
    end)

    assert_receive {[:temporal, :worker, :pollers], _ref, %{count: 3},
                    %{poller_type: "activity_task"}},
                   2_000
  end

  test "autoscaling stays off unless asked for, so no scaler is wired into the pollers" do
    {id, _worker} = start_worker(activity_pollers: 1, poller_autoscaling: false)

    assert Registry.lookup(Temporal.Worker.Registry, {id, :poller_scaler}) == []
    assert_receive :poll_parked, 15_000
  end

  defp start_worker(options) do
    id = "poller-autoscaling-#{System.unique_integer([:positive])}"
    owner = self()

    agent = start_supervised!({Agent, fn -> 0 end}, id: {:polls, id})

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{ScalingInterceptor, {owner, agent}}]
    }

    defaults = [
      id: id,
      connection: connection,
      task_queue: "poller-autoscaling-queue",
      activities: [TestActivity],
      workflow_pollers: 0,
      nexus_pollers: 0,
      sticky_execution: false,
      poller_autoscaling: true
    ]

    worker =
      start_supervised!(
        Supervisor.child_spec({WorkerSupervisor, Keyword.merge(defaults, options)}, id: id)
      )

    {id, worker}
  end

  defp poller_ids(worker) do
    worker
    |> Supervisor.which_children()
    |> Enum.flat_map(fn
      {{Poller, _kind, _index} = child_id, _pid, _type, _modules} -> [child_id]
      _child -> []
    end)
    |> Enum.sort()
  end

  defp eventually(assertion, attempts \\ 3_000) do
    assertion.()
  rescue
    error ->
      if attempts > 0 do
        Process.sleep(5)
        eventually(assertion, attempts - 1)
      else
        reraise error, __STACKTRACE__
      end
  end
end
