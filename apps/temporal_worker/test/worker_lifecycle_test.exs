defmodule Temporal.Worker.LifecycleTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Client.Connection
  alias Temporal.Worker.{ConnectionOwner, EagerDispatch, Poller}
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  defmodule TestWorkflow do
    use Temporal.Workflow, name: "worker-lifecycle-workflow"

    def execute(_args), do: :ok
  end

  test "starts, reports status, and promptly shuts down a Worker without pollers" do
    {:ok, worker} =
      Temporal.Worker.start_link(
        id: worker_id(),
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        max_cached_workflows: 0
      )

    assert %{alive?: true, children: children} = Temporal.Worker.status(worker)
    assert Enum.any?(children, &(&1.id == :task_supervisor))
    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
    refute Process.alive?(worker)
    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
  end

  test "reports poller counts, slot usage, and cache size an operator can act on" do
    id = worker_id()

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: id,
        connection: connection(),
        task_queue: "queue",
        workflows: [TestWorkflow],
        workflow_pollers: 1,
        sticky_workflow_pollers: 1,
        activity_pollers: 0,
        nexus_pollers: 0,
        max_concurrent_workflow_tasks: 0,
        max_cached_workflows: 3
      )

    assert_eventually(fn -> Temporal.Worker.status(worker).slots.workflow.waiting == 2 end)
    status = Temporal.Worker.status(worker)

    assert status.alive?
    assert status.run_state == :running
    assert status.pollers == %{workflow: 1, workflow_sticky: 1, total: 2}
    assert status.slots.workflow == %{limit: 0, reserved: 0, used: 0, waiting: 2}
    assert status.slots.activity.limit == 100
    assert status.cached_workflows == 0
    assert status.workflow_cache.max_size == 3
    assert Enum.any?(status.children, &(&1.id == :task_supervisor))

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)

    assert %{alive?: false, run_state: :stopped, pollers: %{total: 0}, workflow_cache: nil} =
             Temporal.Worker.status(worker)
  end

  test "reports a draining Worker as shutting down rather than running" do
    id = worker_id()

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: id,
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        sticky_execution: false
      )

    assert Temporal.Worker.status(worker).run_state == :running

    test = self()
    task_ref = make_ref()

    {:ok, task} =
      Task.Supervisor.start_child(WorkerSupervisor.via(id, :tasks), fn ->
        send(test, {task_ref, :started})

        receive do
          {^task_ref, :finish} -> :ok
        end
      end)

    assert_receive {^task_ref, :started}
    Process.unlink(worker)
    shutdown = Task.async(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    assert_eventually(fn -> Temporal.Worker.status(worker).run_state == :shutting_down end)

    send(task, {task_ref, :finish})
    assert :ok = Task.await(shutdown, 1_000)
    assert Temporal.Worker.status(worker).run_state == :stopped
  end

  test "supports an infinite graceful-shutdown budget" do
    {:ok, worker} =
      Temporal.Worker.start_link(
        id: worker_id(),
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        sticky_execution: false
      )

    assert :ok = Temporal.Worker.shutdown(worker, :infinity)
    refute Process.alive?(worker)
  end

  test "run exits when its Worker terminates normally" do
    task_supervisor = start_supervised!(Task.Supervisor)

    runner =
      Task.Supervisor.async_nolink(task_supervisor, fn ->
        Temporal.Worker.run(
          id: worker_id(),
          connection: connection(),
          task_queue: "queue",
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false
        )
      end)

    worker = await_linked_supervisor(runner.pid, 3_000)
    runner_ref = Process.monitor(runner.pid)
    assert :ok = Supervisor.stop(worker, :normal)
    assert_receive {:DOWN, ^runner_ref, :process, _runner, :normal}, 15_000
  end

  test "starts a dynamically supervised Worker child" do
    {:ok, worker} =
      Temporal.Worker.start_child(
        id: worker_id(),
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        sticky_execution: false
      )

    assert Process.alive?(worker)
    assert :ok = Temporal.Worker.shutdown(worker, 5_000)
  end

  test "stops all pollers before allowing an in-flight task to finish during drain" do
    id = worker_id()

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: id,
        connection: connection(),
        task_queue: "queue",
        workflows: [TestWorkflow],
        workflow_pollers: 1,
        sticky_workflow_pollers: 1,
        activity_pollers: 0,
        nexus_pollers: 0,
        max_concurrent_workflow_tasks: 0
      )

    pollers = poller_children(worker)

    assert MapSet.new(Enum.map(pollers, &elem(&1, 0))) ==
             MapSet.new([{Poller, :workflow, 1}, {Poller, :workflow_sticky, 1}])

    assert Enum.all?(pollers, fn {_id, pid, _type, _modules} -> is_pid(pid) end)

    poller_monitors =
      Enum.map(pollers, fn {_id, pid, _type, _modules} -> {pid, Process.monitor(pid)} end)

    test = self()
    task_ref = make_ref()

    {:ok, task} =
      Task.Supervisor.start_child(WorkerSupervisor.via(id, :tasks), fn ->
        send(test, {task_ref, :started, self()})

        receive do
          {^task_ref, :finish} -> send(test, {task_ref, :finished})
        end
      end)

    assert_receive {^task_ref, :started, ^task}
    Process.unlink(worker)
    shutdown = Task.async(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    Enum.each(poller_monitors, fn {poller, monitor} ->
      assert_receive {:DOWN, ^monitor, :process, ^poller, _reason}, 1_000
    end)

    assert Process.alive?(worker)
    assert Process.alive?(task)

    refute Enum.any?(poller_children(worker), fn {_id, pid, _type, _modules} ->
             is_pid(pid) and Process.alive?(pid)
           end)

    assert Task.yield(shutdown, 0) == nil

    send(task, {task_ref, :finish})
    assert_receive {^task_ref, :finished}
    assert :ok = Task.await(shutdown, 1_000)
    refute Process.alive?(worker)
  end

  describe "the drain closes every intake path, not just the pollers" do
    test "a draining Worker stops advertising itself for eager dispatch" do
      id = worker_id()

      {:ok, worker} =
        Temporal.Worker.start_link(
          id: id,
          connection: connection(),
          namespace: "default",
          task_queue: "eager-drain-#{id}",
          workflows: [TestWorkflow],
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false
        )

      queue = "eager-drain-#{id}"
      assert {:ok, _entry} = EagerDispatch.reserve("default", queue)

      task = block_task(id)
      Process.unlink(worker)
      shutdown = Task.async(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

      assert_eventually(fn -> Temporal.Worker.status(worker).run_state == :shutting_down end)

      assert_eventually(fn -> EagerDispatch.reserve("default", queue) == :error end)
      assert Registry.lookup(EagerDispatch.registry(), {"default", queue}) == []

      send(task, :finish)
      assert :ok = Task.await(shutdown, 2_000)
    end

    test "a draining Worker stops its poller scaler before sweeping the pollers" do
      id = worker_id()

      {:ok, worker} =
        Temporal.Worker.start_link(
          id: id,
          connection: connection(),
          task_queue: "scaler-drain",
          workflows: [TestWorkflow],
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false,
          poller_autoscaling: true
        )

      assert Enum.any?(Supervisor.which_children(worker), &match?({:poller_scaler, _, _, _}, &1))

      task = block_task(id)
      Process.unlink(worker)
      shutdown = Task.async(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

      assert_eventually(fn -> Temporal.Worker.status(worker).run_state == :shutting_down end)

      assert_eventually(fn ->
        Registry.lookup(Temporal.Worker.Registry, {id, :poller_scaler}) == []
      end)

      refute Enum.any?(
               Supervisor.which_children(worker),
               &match?({:poller_scaler, pid, _, _} when is_pid(pid), &1)
             )

      send(task, :finish)
      assert :ok = Task.await(shutdown, 2_000)
    end
  end

  defp block_task(id) do
    test = self()

    {:ok, task} =
      Task.Supervisor.start_child(WorkerSupervisor.via(id, :tasks), fn ->
        send(test, {:blocking, self()})

        receive do
          :finish -> :ok
        end
      end)

    assert_receive {:blocking, ^task}
    task
  end

  test "forces in-flight tasks and the Worker down when the drain timeout expires" do
    id = worker_id()

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: id,
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        sticky_execution: false
      )

    test = self()
    task_ref = make_ref()

    {:ok, task} =
      Task.Supervisor.start_child(WorkerSupervisor.via(id, :tasks), fn ->
        Process.flag(:trap_exit, true)
        send(test, {task_ref, :started, self()})

        receive do
          {^task_ref, :finish} -> send(test, {task_ref, :finished})
        end
      end)

    assert_receive {^task_ref, :started, ^task}
    task_monitor = Process.monitor(task)

    capture_log(fn ->
      assert :ok = Temporal.Worker.shutdown(worker, 50)
      assert_receive {:DOWN, ^task_monitor, :process, ^task, :killed}
    end)

    refute Process.alive?(worker)
    refute_receive {^task_ref, :finished}
  end

  test "a timed-out dynamically supervised Worker is removed without restarting" do
    id = worker_id()

    {:ok, worker} =
      Temporal.Worker.start_child(
        id: id,
        connection: connection(),
        task_queue: "queue",
        workflow_pollers: 0,
        activity_pollers: 0,
        nexus_pollers: 0,
        sticky_execution: false
      )

    test = self()
    task_ref = make_ref()

    {:ok, task} =
      Task.Supervisor.start_child(WorkerSupervisor.via(id, :tasks), fn ->
        Process.flag(:trap_exit, true)
        send(test, {task_ref, :started, self()})

        receive do
          {^task_ref, :finish} -> send(test, {task_ref, :finished})
        end
      end)

    assert_receive {^task_ref, :started, ^task}
    task_monitor = Process.monitor(task)
    worker_monitor = Process.monitor(worker)

    assert :ok = Temporal.Worker.shutdown(worker, 50)
    assert_receive {:DOWN, ^task_monitor, :process, ^task, :killed}
    assert_receive {:DOWN, ^worker_monitor, :process, ^worker, :shutdown}

    # A Registry unregisters a dead process in its own process, so the entry can outlive the
    # monitor message by a scheduling quantum. Waiting is the assertion; the entry must clear.
    assert_eventually(fn -> Registry.lookup(Temporal.Worker.Registry, {id, :tasks}) == [] end)

    restart_window = make_ref()
    Process.send_after(self(), {:restart_window_elapsed, restart_window}, 100)
    assert_receive {:restart_window_elapsed, ^restart_window}, 500

    # Still gone: the Worker must not have been restarted by its supervisor.
    assert Registry.lookup(Temporal.Worker.Registry, {id, :tasks}) == []
    refute_receive {^task_ref, :finished}
  end

  test "the connection owner closes its connection on termination" do
    owner = self()
    connection = connection()

    {:ok, process} =
      ConnectionOwner.start_link(
        connection: connection,
        close: fn received -> send(owner, {:connection_closed, received}) end
      )

    assert :ok = GenServer.stop(process)
    assert_receive {:connection_closed, ^connection}
  end

  defp poller_children(worker) do
    Enum.filter(Supervisor.which_children(worker), fn
      {{Poller, _, _}, _pid, _type, _modules} -> true
      _child -> false
    end)
  end

  defp await_linked_supervisor(_runner, 0), do: flunk("Worker.run/1 did not start its Worker")

  defp await_linked_supervisor(runner, attempts) do
    {:links, links} = Process.info(runner, :links)

    case Enum.find(links, &worker_supervisor?/1) do
      nil ->
        Process.sleep(5)
        await_linked_supervisor(runner, attempts - 1)

      worker ->
        worker
    end
  end

  defp worker_supervisor?(pid) when is_pid(pid) do
    Supervisor.which_children(pid)
    |> Enum.any?(fn {id, _child, _type, _modules} -> id == :task_supervisor end)
  catch
    :exit, _reason -> false
  end

  defp worker_supervisor?(_other), do: false

  defp connection do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker"
    }
  end

  defp worker_id, do: "worker-lifecycle-#{System.unique_integer([:positive])}"

  defp assert_eventually(condition, attempts \\ 100) do
    if condition.() do
      :ok
    else
      if attempts > 0 do
        Process.sleep(5)
        assert_eventually(condition, attempts - 1)
      else
        flunk("condition never became true")
      end
    end
  end
end
