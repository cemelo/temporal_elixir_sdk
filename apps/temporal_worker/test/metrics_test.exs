defmodule Temporal.Worker.MetricsTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.DataConverter
  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor
  alias Temporal.Worker.Metrics.Collector
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor
  alias Temporal.Worker.{Poller, RateLimiter, SlotSupplier, WorkflowCache}
  alias Temporal.Worker.WorkflowCache.Entry

  defp attach(events) do
    :telemetry_test.attach_event_handlers(self(), events)
    on_exit(fn -> :telemetry.detach({:telemetry_test, events, self()}) end)
  end

  defp unique(prefix), do: "#{prefix}-#{System.unique_integer([:positive])}"

  describe "slot supplier: reserved is not used" do
    test "acquiring reserves without occupying, and occupy is what marks a slot used" do
      name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
      start_supervised!({SlotSupplier, name: name, slots: 3})

      assert :ok = SlotSupplier.acquire(name)
      assert :ok = SlotSupplier.acquire(name)

      assert %{limit: 3, reserved: 2, used: 0} = SlotSupplier.status(name)

      SlotSupplier.occupy(name)
      assert %{limit: 3, reserved: 2, used: 1} = SlotSupplier.status(name)

      SlotSupplier.release(name, :completed, occupied?: true)
      assert %{limit: 3, reserved: 1, used: 0} = SlotSupplier.status(name)
    end

    test "the sampled gauges report available = limit - reserved and used = occupied" do
      id = unique("collector")
      attach([[:temporal, :worker, :slots]])

      start_supervised!(
        {SlotSupplier, name: WorkerSupervisor.via(id, :activity_slots), slots: 3},
        id: :activity_slots
      )

      assert :ok = SlotSupplier.acquire(WorkerSupervisor.via(id, :activity_slots))
      assert :ok = SlotSupplier.acquire(WorkerSupervisor.via(id, :activity_slots))

      {:ok, state} =
        Collector.init(id: id, namespace: "ns", task_queue: "queue", metrics_interval_ms: 60_000)

      Collector.sample(state)

      assert_received {[:temporal, :worker, :slots], _ref, %{available: 1, used: 0},
                       %{worker_type: "ActivityWorker", namespace: "ns", task_queue: "queue"}}

      SlotSupplier.occupy(WorkerSupervisor.via(id, :activity_slots))
      Collector.sample(state)

      assert_received {[:temporal, :worker, :slots], _ref, %{available: 1, used: 1},
                       %{worker_type: "ActivityWorker"}}
    end

    test "sampling is on by default and `metrics: false` turns it off" do
      assert Collector.enabled?([])
      assert Collector.enabled?(metrics: true)
      refute Collector.enabled?(metrics: false)
    end

    test "a slot supplier that is not running is skipped rather than crashing the collector" do
      attach([[:temporal, :worker, :slots]])

      {:ok, state} =
        Collector.init(
          id: unique("absent"),
          namespace: "ns",
          task_queue: "queue",
          metrics_interval_ms: 60_000
        )

      assert :ok = Collector.sample(state)
      refute_received {[:temporal, :worker, :slots], _ref, _measurements, _metadata}
    end

    test "terminating emits a final zero sample so a dead Worker's gauges do not linger" do
      attach([[:temporal, :worker, :slots], [:temporal, :worker, :pollers]])
      id = unique("zero")

      start_supervised!(
        {SlotSupplier, name: WorkerSupervisor.via(id, :workflow_slots), slots: 3},
        id: :workflow_slots
      )

      supervisor = start_supervised!({Task.Supervisor, []}, id: :children)

      collector =
        start_supervised!(
          {Collector,
           id: id,
           namespace: "ns",
           task_queue: "queue",
           supervisor: supervisor,
           metrics_interval_ms: 10}
        )

      assert_receive {[:temporal, :worker, :slots], _ref, %{available: 3, used: 0},
                      %{worker_type: "WorkflowWorker"}},
                     1_000

      assert_receive {[:temporal, :worker, :pollers], _ref, %{count: 0},
                      %{poller_type: "sticky_workflow_task"}},
                     1_000

      :ok = stop_supervised(Collector)
      refute Process.alive?(collector)

      assert_receive {[:temporal, :worker, :slots], _ref, %{available: 0, used: 0},
                      %{worker_type: "WorkflowWorker"}},
                     1_000

      assert_receive {[:temporal, :worker, :pollers], _ref, %{count: 0},
                      %{poller_type: "sticky_workflow_task"}},
                     1_000
    end

    test "the final sample does not invent series for slot types that never existed" do
      attach([[:temporal, :worker, :slots], [:temporal, :worker, :pollers]])
      id = unique("zero-absent")

      start_supervised!(
        {SlotSupplier, name: WorkerSupervisor.via(id, :workflow_slots), slots: 3},
        id: :workflow_slots
      )

      collector =
        start_supervised!(
          {Collector, id: id, namespace: "ns", task_queue: "queue", metrics_interval_ms: 10}
        )

      assert_receive {[:temporal, :worker, :slots], _ref, _measurements,
                      %{worker_type: "WorkflowWorker"}},
                     1_000

      :ok = stop_supervised(Collector)
      refute Process.alive?(collector)

      assert_receive {[:temporal, :worker, :slots], _ref, %{available: 0, used: 0},
                      %{worker_type: "WorkflowWorker"}},
                     1_000

      for absent <- ["ActivityWorker", "LocalActivityWorker", "NexusWorker"] do
        refute_received {[:temporal, :worker, :slots], _ref, _measurements,
                         %{worker_type: ^absent}}
      end

      refute_received {[:temporal, :worker, :pollers], _ref, _measurements, _metadata}
    end

    test "a collector that never sampled leaves nothing to zero" do
      attach([[:temporal, :worker, :slots], [:temporal, :worker, :pollers]])

      {:ok, state} =
        Collector.init(
          id: unique("never"),
          namespace: "ns",
          task_queue: "queue",
          metrics_interval_ms: 60_000
        )

      assert :ok = Collector.terminate(:shutdown, state)

      refute_received {[:temporal, :worker, :slots], _ref, _measurements, _metadata}
      refute_received {[:temporal, :worker, :pollers], _ref, _measurements, _metadata}
    end
  end

  describe "poller" do
    defmodule PollInterceptor do
      @moduledoc false
      def intercept(:client_rpc, input, _next, {owner, responses}) do
        send(owner, {:poll_rpc, input.rpc})
        Agent.get_and_update(responses, fn [response | rest] -> {response, rest} end)
      end
    end

    defp poller_options(id, responses, extra \\ []) do
      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "poll-ns",
        identity: "worker",
        interceptors: [{PollInterceptor, {self(), responses}}],
        long_poll_timeout: 10
      }

      Keyword.merge(
        [
          type: :workflow,
          id: id,
          poller_id: 1,
          connection: connection,
          namespace: "poll-ns",
          task_queue: "poll-queue",
          sticky_task_queue: "sticky-queue"
        ],
        extra
      )
    end

    defp start_slots(id, type) do
      start_supervised!(
        {SlotSupplier, name: WorkerSupervisor.via(id, :"#{type}_slots"), slots: 2},
        id: :"#{type}_slots"
      )

      start_supervised!(
        {RateLimiter, name: WorkerSupervisor.via(id, :"#{type}_rate"), rate: :infinity},
        id: :"#{type}_rate"
      )
    end

    test "starting a poller is reported, tagged with its poller type" do
      attach([[:temporal, :worker, :poller, :start]])
      id = unique("poller")
      responses = start_supervised!({Agent, fn -> [] end})

      {:ok, _state} = Poller.init(poller_options(id, responses, sticky_poller?: true))

      assert_received {[:temporal, :worker, :poller, :start], _ref, %{count: 1}, metadata}
      assert metadata.poller_type == "sticky_workflow_task"
      assert metadata.worker_type == "WorkflowWorker"
      assert metadata.task_queue == "poll-queue"
      assert metadata.namespace == "poll-ns"
    end

    test "an empty task token is reported as an empty poll" do
      attach([[:temporal, :worker, :poll, :outcome]])
      id = unique("poller")
      start_slots(id, :workflow)

      responses =
        start_supervised!(
          {Agent, fn -> [{:ok, %WS.PollWorkflowTaskQueueResponse{task_token: <<>>}}] end}
        )

      {:ok, state} = Poller.init(poller_options(id, responses))
      assert {:noreply, _state} = Poller.handle_info(:poll, state)

      assert_received {[:temporal, :worker, :poll, :outcome], _ref, %{count: 1},
                       %{outcome: :empty, task_type: :workflow, task_queue: "poll-queue"}}
    end

    test "a returned task is reported as a successful poll, with its queue wait" do
      attach([
        [:temporal, :worker, :poll, :outcome],
        [:temporal, :worker, :task, :schedule_to_start]
      ])

      id = unique("poller")
      start_slots(id, :workflow)
      start_supervised!({Task.Supervisor, name: WorkerSupervisor.via(id, :tasks)}, id: :tasks)

      task = %WS.PollWorkflowTaskQueueResponse{
        task_token: "token",
        workflow_type: %WorkflowType{name: "OrderWorkflow"},
        workflow_execution: %WorkflowExecution{workflow_id: "wf", run_id: "run"},
        scheduled_time: %Google.Protobuf.Timestamp{seconds: 100, nanos: 0},
        started_time: %Google.Protobuf.Timestamp{seconds: 100, nanos: 250_000_000}
      }

      responses =
        start_supervised!({Agent, fn -> [{:ok, task}, {:ok, %{}}] end})

      options = poller_options(id, responses, workflows: %{})

      capture_log(fn ->
        {:ok, state} = Poller.init(options)
        assert {:noreply, _state} = Poller.handle_info(:poll, state)
        Process.sleep(50)
      end)

      assert_received {[:temporal, :worker, :poll, :outcome], _ref, %{count: 1},
                       %{outcome: :task, task_type: :workflow}}

      assert_received {[:temporal, :worker, :task, :schedule_to_start], _ref,
                       %{duration: duration}, metadata}

      assert System.convert_time_unit(duration, :native, :millisecond) == 250
      assert metadata.workflow_type == "OrderWorkflow"
      assert metadata.task_type == :workflow
    end

    test "a failed poll reports a bounded failure reason, never the message" do
      attach([[:temporal, :worker, :poll, :outcome]])
      id = unique("poller")
      start_slots(id, :workflow)

      responses =
        start_supervised!(
          {Agent,
           fn -> [{:error, %GRPC.RPCError{status: 14, message: "connection refused to host"}}] end}
        )

      capture_log(fn ->
        {:ok, state} = Poller.init(poller_options(id, responses))
        assert {:noreply, _state} = Poller.handle_info(:poll, state)
      end)

      assert_received {[:temporal, :worker, :poll, :outcome], _ref, %{count: 1}, metadata}
      assert metadata.outcome == :error
      assert metadata.failure_reason == :unavailable
      refute Enum.any?(Map.values(metadata), &(is_binary(&1) and &1 =~ "connection refused"))
    end
  end

  describe "sticky cache" do
    test "hits, misses and forced evictions are tagged with the Worker's Namespace and queue" do
      attach([[:temporal, :worker, :cache]])

      cache =
        start_supervised!(
          {WorkflowCache, max_size: 1, namespace: "cache-ns", task_queue: "cache-queue"}
        )

      assert :miss = WorkflowCache.take(cache, "absent")

      assert_received {[:temporal, :worker, :cache], _ref, %{count: 1},
                       %{outcome: :miss, namespace: "cache-ns", task_queue: "cache-queue"}}

      :ok = WorkflowCache.put(cache, "run-1", %Entry{index: :index, previous_started_event_id: 1})
      assert {:ok, _entry} = WorkflowCache.take(cache, "run-1")

      assert_received {[:temporal, :worker, :cache], _ref, %{count: 1}, %{outcome: :hit}}

      :ok = WorkflowCache.put(cache, "run-2", %Entry{index: :index, previous_started_event_id: 1})
      :ok = WorkflowCache.put(cache, "run-3", %Entry{index: :index, previous_started_event_id: 1})

      assert_received {[:temporal, :worker, :cache], _ref, %{count: 1},
                       %{outcome: :forced_eviction, task_queue: "cache-queue"}}
    end

    test "the collector samples the cache size" do
      attach([[:temporal, :worker, :cache, :size]])
      id = unique("cache")

      start_supervised!(
        {WorkflowCache,
         name: WorkerSupervisor.via(id, :workflow_cache),
         max_size: 10,
         namespace: "ns",
         task_queue: "queue"}
      )

      :ok =
        WorkflowCache.put(WorkerSupervisor.via(id, :workflow_cache), "run-1", %Entry{
          index: :index,
          previous_started_event_id: 1
        })

      {:ok, state} =
        Collector.init(
          id: id,
          namespace: "ns",
          task_queue: "queue",
          sticky_execution: true,
          metrics_interval_ms: 60_000
        )

      Collector.sample(state)

      assert_received {[:temporal, :worker, :cache, :size], _ref, %{size: 1},
                       %{namespace: "ns", task_queue: "queue"}}
    end
  end

  describe "activities" do
    defmodule RpcInterceptor do
      @moduledoc false
      def intercept(:client_rpc, input, _next, owner) do
        send(owner, {:rpc, input.rpc})
        {:ok, %{operation: input.rpc}}
      end
    end

    defp activity_connection do
      %Connection{
        channel: nil,
        target: "test",
        namespace: "act-ns",
        identity: "worker",
        data_converter: DataConverter.Default,
        interceptors: [{RpcInterceptor, self()}]
      }
    end

    defp activity_task(connection, type) do
      %WS.PollActivityTaskQueueResponse{
        task_token: "task-token",
        workflow_namespace: "act-ns",
        workflow_type: %WorkflowType{name: "OrderWorkflow"},
        workflow_execution: %WorkflowExecution{workflow_id: "wf", run_id: "run"},
        activity_type: %ActivityType{name: type},
        activity_id: "activity-id",
        input: Connection.encode(connection, []),
        attempt: 1
      }
    end

    test "an Activity Task for an unregistered type is counted" do
      attach([[:temporal, :activity, :unregistered]])
      connection = activity_connection()

      ActivityExecutor.execute(activity_task(connection, "NotRegistered"),
        connection: connection,
        namespace: "act-ns",
        task_queue: "act-queue",
        activities: %{}
      )

      assert_received {[:temporal, :activity, :unregistered], _ref, %{count: 1}, metadata}
      assert metadata.activity_type == "NotRegistered"
      assert metadata.namespace == "act-ns"
      assert metadata.task_queue == "act-queue"
      refute Map.has_key?(metadata, :workflow_id)
      refute Map.has_key?(metadata, :activity_id)
    end

    test "the execution span carries a bounded outcome and failure reason" do
      attach([[:temporal, :activity, :execute, :stop]])
      connection = activity_connection()

      ActivityExecutor.execute(activity_task(connection, "NotRegistered"),
        connection: connection,
        namespace: "act-ns",
        task_queue: "act-queue",
        activities: %{}
      )

      assert_received {[:temporal, :activity, :execute, :stop], _ref, %{duration: _}, metadata}
      assert metadata.outcome == :failed
      assert metadata.failure_reason == :unregistered
      assert metadata.workflow_id == "wf"
      assert metadata.run_id == "run"
    end
  end

  describe "worker start" do
    defmodule IdleActivity do
      @moduledoc false
      use Temporal.Activity, name: "idle"
      def execute(_args), do: :ok
    end

    defmodule EmptyPollInterceptor do
      @moduledoc false
      def intercept(:client_rpc, _input, _next, _config),
        do: {:ok, %WS.PollActivityTaskQueueResponse{task_token: <<>>}}
    end

    test "a Worker reports itself once per task type it actually polls for" do
      attach([[:temporal, :worker, :start]])

      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "start-ns",
        identity: "worker",
        interceptors: [{EmptyPollInterceptor, nil}],
        long_poll_timeout: 10
      }

      worker =
        start_supervised!(
          {Temporal.Worker.Supervisor,
           id: unique("worker-start"),
           connection: connection,
           task_queue: "start-queue",
           sticky_execution: false,
           activities: [IdleActivity],
           workflow_pollers: 0,
           activity_pollers: 1,
           nexus_pollers: 0}
        )

      assert_received {[:temporal, :worker, :start], _ref, %{count: 1}, metadata}
      assert metadata.worker_type == "ActivityWorker"
      assert metadata.namespace == "start-ns"
      assert metadata.task_queue == "start-queue"
      refute_received {[:temporal, :worker, :start], _ref, _measurements, _metadata}

      stop_supervised!(Temporal.Worker.Supervisor)
      refute Process.alive?(worker)
    end

    test "worker_type values are stable, because dashboards group by them" do
      assert Temporal.Worker.Metrics.worker_type(:workflow) == "WorkflowWorker"
      assert Temporal.Worker.Metrics.worker_type(:activity) == "ActivityWorker"
      assert Temporal.Worker.Metrics.worker_type(:local_activity) == "LocalActivityWorker"
      assert Temporal.Worker.Metrics.worker_type(:nexus) == "NexusWorker"
    end

    test "poller_type distinguishes sticky from normal Workflow polling" do
      assert Temporal.Worker.Metrics.poller_type(:workflow, false) == "workflow_task"
      assert Temporal.Worker.Metrics.poller_type(:workflow, true) == "sticky_workflow_task"
      assert Temporal.Worker.Metrics.poller_type(:activity, false) == "activity_task"
      assert Temporal.Worker.Metrics.poller_type(:nexus, false) == "nexus_task"
    end
  end
end
