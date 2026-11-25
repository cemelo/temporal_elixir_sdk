defmodule Temporal.Worker.SlotSupplierWiringTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{EagerDispatch, SlotSupplier}
  alias Temporal.Worker.Executor.LocalActivity
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  @task_queue "slot-wiring-queue"

  defmodule RecordingPolicy do
    @moduledoc false
    @behaviour Temporal.Worker.SlotSupplier.Policy

    @impl true
    def init(options), do: {:ok, %{owner: Keyword.fetch!(options, :owner), used: 0}}

    @impl true
    def try_reserve(state, slot_info) do
      send(state.owner, {:reserve, slot_info})
      {:ok, %{state | used: state.used + 1}}
    end

    @impl true
    def release(state, outcome) do
      send(state.owner, {:release, outcome})
      %{state | used: state.used - 1}
    end

    @impl true
    def status(state), do: %{limit: :infinity, used: state.used}
  end

  defmodule TestWorkflow do
    use Temporal.Workflow, name: "slot-wiring-workflow"

    def execute(_args), do: :ok
  end

  defmodule PollInterceptor do
    def intercept(:client_rpc, %{rpc: rpc}, _next, {owner, agent})
        when rpc == :poll_workflow_task_queue do
      case Agent.get_and_update(agent, fn taken -> {taken, taken + 1} end) do
        0 ->
          {:ok, %WS.PollWorkflowTaskQueueResponse{task_token: "slot-wiring-token"}}

        _later ->
          send(owner, :poll_parked)
          Process.sleep(:infinity)
      end
    end

    def intercept(:client_rpc, input, _next, _transport) do
      raise "unexpected RPC: #{inspect(input.rpc)}"
    end
  end

  describe "poller" do
    test "reserves a Workflow slot as a Workflow slot and releases it as failed when the task crashes" do
      capture_log(fn ->
        start_worker(workflow_pollers: 1, sticky_execution: false)

        assert_receive {:reserve, %{type: :workflow, task_queue: @task_queue, sticky?: false}},
                       1_000

        assert_receive {:release, :failed}, 15_000
      end)
    end

    test "a sticky poller says so, even though it shares the Workflow supplier" do
      start_worker(workflow_pollers: 0, sticky_workflow_pollers: 1, max_cached_workflows: 8)

      assert_receive {:reserve, %{type: :workflow, task_queue: @task_queue, sticky?: true}},
                     15_000
    end
  end

  describe "eager dispatch" do
    test "reserves a Workflow slot, and releases an undispatched reservation as completed" do
      start_worker(workflow_pollers: 0, sticky_execution: false)

      assert {:ok, entry} = EagerDispatch.reserve("default", @task_queue)
      assert_received {:reserve, %{type: :workflow, task_queue: @task_queue, sticky?: false}}

      assert :ok = EagerDispatch.release(entry)
      assert_receive {:release, :completed}, 15_000
    end

    test "an eagerly dispatched task that crashes is released as failed" do
      capture_log(fn ->
        start_worker(workflow_pollers: 0, sticky_execution: false)

        assert {:ok, entry} = EagerDispatch.reserve("default", @task_queue)
        assert_received {:reserve, %{type: :workflow}}

        assert :ok =
                 EagerDispatch.dispatch(entry, %WS.PollWorkflowTaskQueueResponse{
                   task_token: "eager-token"
                 })

        assert_receive {:release, :failed}, 15_000
      end)
    end
  end

  describe "local activities" do
    test "take local Activity slots, not Activity slots" do
      supplier = start_supplier()

      hooks =
        LocalActivity.hooks(nil,
          local_activity_slots: supplier,
          task_queue: @task_queue
        )

      assert :ok = hooks.acquire.()

      assert_received {:reserve,
                       %{type: :local_activity, task_queue: @task_queue, sticky?: false}}
    end
  end

  defp start_supplier do
    name = :"slot_wiring_#{System.unique_integer([:positive])}"

    start_supervised!(
      Supervisor.child_spec(
        {SlotSupplier, name: name, policy: {RecordingPolicy, owner: self()}},
        id: name
      )
    )

    name
  end

  defp start_worker(options) do
    id = "slot-wiring-#{System.unique_integer([:positive])}"
    owner = self()
    agent = start_supervised!({Agent, fn -> 0 end}, id: {:polls, id})

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{PollInterceptor, {owner, agent}}]
    }

    defaults = [
      id: id,
      connection: connection,
      task_queue: @task_queue,
      workflows: [TestWorkflow],
      activity_pollers: 0,
      nexus_pollers: 0,
      tuner: [workflow: {RecordingPolicy, owner: owner}]
    ]

    start_supervised!(
      Supervisor.child_spec({WorkerSupervisor, Keyword.merge(defaults, options)}, id: id)
    )

    id
  end
end
