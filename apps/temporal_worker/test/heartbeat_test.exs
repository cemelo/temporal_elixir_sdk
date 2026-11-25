defmodule Temporal.Worker.HeartbeatTest do
  @moduledoc """
  The Namespace probe, Worker heartbeats, ShutdownWorker, and autoscaling auto-enrolment.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Namespace.V1.NamespaceInfo, as: NamespaceInfoProto
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{Heartbeat, NamespaceInfo, PollerScaler}

  defmodule Echo do
    use Temporal.Activity, name: "heartbeat-echo"

    @impl true
    def execute([value]), do: value
  end

  defmodule Server do
    @moduledoc false
    # Answers the RPCs a Worker makes with no pollers running, and reports each to the test.
    def intercept(:client_rpc, input, _next, {owner, capabilities, heartbeat_reply}) do
      send(owner, {:rpc, input.rpc, input.request})

      case input.rpc do
        :describe_namespace ->
          {:ok,
           %WS.DescribeNamespaceResponse{
             namespace_info: %NamespaceInfoProto{
               capabilities: struct(NamespaceInfoProto.Capabilities, capabilities),
               limits: %NamespaceInfoProto.Limits{
                 blob_size_limit_error: 2_097_152,
                 memo_size_limit_error: 0
               }
             }
           }}

        :record_worker_heartbeat ->
          heartbeat_reply

        :poll_activity_task_queue ->
          # An empty long poll, slowed so an idle poller does not spin.
          Process.sleep(50)
          {:ok, %WS.PollActivityTaskQueueResponse{}}

        _other ->
          {:ok, %{}}
      end
    end
  end

  defp start_worker(capabilities, options \\ [], heartbeat_reply \\ {:ok, %{}}) do
    id = "heartbeat-#{System.unique_integer([:positive])}"

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker-identity",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Server, {self(), capabilities, heartbeat_reply}}]
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        [
          id: id,
          connection: connection,
          namespace: "default",
          task_queue: "queue-#{id}",
          activities: [Echo],
          sticky_execution: false
        ] ++ options
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker, 1_000) end)
    {id, worker}
  end

  @no_pollers [workflow_pollers: 0, activity_pollers: 0, nexus_pollers: 0]

  test "the Namespace is described once and its capabilities and limits are published" do
    {id, _worker} = start_worker([worker_heartbeats: false], @no_pollers)

    assert_receive {:rpc, :describe_namespace, %{namespace: "default"}}, 15_000
    assert_eventually(fn -> NamespaceInfo.get(id) != nil end)

    info = NamespaceInfo.get(id)
    assert info.blob_size_limit == 2_097_152
    # Zero means the server set no limit, which is not the same as a limit of zero bytes.
    assert info.memo_size_limit == nil
    refute NamespaceInfo.capability?(info, :worker_heartbeats)

    refute_receive {:rpc, :record_worker_heartbeat, _request}, 100
  end

  test "heartbeats start when the Namespace advertises them, and describe the Worker" do
    {id, _worker} =
      start_worker([worker_heartbeats: true], @no_pollers ++ [max_concurrent_activities: 7])

    assert_receive {:rpc, :record_worker_heartbeat, request}, 15_000

    assert request.namespace == "default"
    assert request.identity == "worker-identity"
    assert request.resource_id == "worker:" <> Heartbeat.grouping_key()
    assert [heartbeat] = request.worker_heartbeat

    assert heartbeat.worker_instance_key == id
    assert heartbeat.worker_identity == "worker-identity"
    assert heartbeat.task_queue == "queue-#{id}"
    assert heartbeat.sdk_name == "temporal-elixir"
    assert heartbeat.status == :WORKER_STATUS_RUNNING
    assert heartbeat.host_info.worker_grouping_key == Heartbeat.grouping_key()
    assert heartbeat.host_info.process_id == System.pid()
    assert heartbeat.start_time.seconds > 0
    assert heartbeat.elapsed_since_last_heartbeat == nil

    assert heartbeat.activity_task_slots_info.current_available_slots == 7
    assert heartbeat.activity_task_slots_info.current_used_slots == 0
    assert heartbeat.activity_task_slots_info.slot_supplier_kind == "Fixed"
    assert heartbeat.activity_poller_info.current_pollers == 0
    refute heartbeat.activity_poller_info.is_autoscaling

    assert [%{type: :RUNTIME_TYPE_NATIVE, version: version}] = heartbeat.environment.runtimes
    assert version =~ "elixir-"
    assert heartbeat.environment.platform != nil
  end

  test "task totals and the change since the last heartbeat are reported" do
    {id, _worker} =
      start_worker([worker_heartbeats: true], @no_pollers ++ [worker_heartbeat_interval: 1_000])

    assert_receive {:rpc, :record_worker_heartbeat, %{worker_heartbeat: [first]}}, 15_000
    assert first.activity_task_slots_info.total_processed_tasks == 0

    slots = Temporal.Worker.Supervisor.via(id, :activity_slots)

    for outcome <- [:completed, :completed, :failed] do
      :ok =
        Temporal.Worker.SlotSupplier.acquire(slots, %{
          type: :activity,
          task_queue: "q",
          sticky?: false
        })

      Temporal.Worker.SlotSupplier.occupy(slots)
      Temporal.Worker.SlotSupplier.release(slots, outcome, occupied?: true)
    end

    # A slot a poller reserved and returned without a task is not a processed task.
    :ok =
      Temporal.Worker.SlotSupplier.acquire(slots, %{
        type: :activity,
        task_queue: "q",
        sticky?: false
      })

    Temporal.Worker.SlotSupplier.release(slots, :completed)

    assert_receive {:rpc, :record_worker_heartbeat, %{worker_heartbeat: [second]}}, 15_000
    info = second.activity_task_slots_info
    assert info.total_processed_tasks == 3
    assert info.total_failed_tasks == 1
    assert info.last_interval_processed_tasks == 3
    assert info.last_interval_failure_tasks == 1

    assert_receive {:rpc, :record_worker_heartbeat, %{worker_heartbeat: [third]}}, 15_000
    assert third.activity_task_slots_info.total_processed_tasks == 3
    assert third.activity_task_slots_info.last_interval_processed_tasks == 0
  end

  test "host usage is a pair of fractions, zero when :os_mon is not running" do
    {cpu, memory} = Heartbeat.host_usage()

    assert cpu >= 0.0 and cpu <= 1.0
    assert memory >= 0.0 and memory <= 1.0

    unless Process.whereis(:os_mon_sup), do: assert({cpu, memory} == {0.0, 0.0})
  end

  test "the interval is honoured and the environment is sent only once" do
    start_worker([worker_heartbeats: true], @no_pollers ++ [worker_heartbeat_interval: 1_000])

    assert_receive {:rpc, :record_worker_heartbeat, %{worker_heartbeat: [first]}}, 15_000
    assert_receive {:rpc, :record_worker_heartbeat, %{worker_heartbeat: [second]}}, 15_000

    assert first.environment != nil
    assert second.environment == nil
    assert second.elapsed_since_last_heartbeat != nil
  end

  test "heartbeats can be turned off without losing the Namespace probe" do
    {id, _worker} =
      start_worker([worker_heartbeats: true], @no_pollers ++ [worker_heartbeat_interval: false])

    assert_eventually(fn -> NamespaceInfo.get(id) != nil end)
    refute_receive {:rpc, :record_worker_heartbeat, _request}, 100
  end

  test "an interval outside 1 to 60 seconds fails Worker start" do
    Process.flag(:trap_exit, true)

    assert {:error, _reason} =
             Temporal.Worker.start_link(
               id: "heartbeat-bad-interval",
               connection: %Connection{
                 channel: nil,
                 target: "test",
                 namespace: "default",
                 identity: "w"
               },
               task_queue: "queue",
               activities: [Echo],
               activity_pollers: 0,
               worker_heartbeat_interval: 100
             )
  end

  test "a server that answers Unimplemented is not asked again" do
    start_worker(
      [worker_heartbeats: true],
      @no_pollers ++ [worker_heartbeat_interval: 1_000],
      {:error, %GRPC.RPCError{status: 12, message: "unknown method"}}
    )

    assert_receive {:rpc, :record_worker_heartbeat, _request}, 15_000
    refute_receive {:rpc, :record_worker_heartbeat, _request}, 1_500
  end

  test "shutdown tells the server, with a final SHUTTING_DOWN heartbeat when heartbeating" do
    {id, worker} = start_worker([worker_heartbeats: true], @no_pollers)
    assert_receive {:rpc, :record_worker_heartbeat, _request}, 15_000

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)

    assert_receive {:rpc, :shutdown_worker, request}, 15_000
    assert request.reason == "graceful shutdown"
    assert request.worker_instance_key == id
    assert request.task_queue == "queue-#{id}"
    assert request.sticky_task_queue == ""
    assert request.worker_heartbeat.status == :WORKER_STATUS_SHUTTING_DOWN
  end

  test "shutdown still tells a server that does not take heartbeats" do
    {_id, worker} =
      start_worker([worker_heartbeats: false], activity_pollers: 0, workflow_pollers: 0)

    assert_receive {:rpc, :describe_namespace, _request}, 15_000
    assert :ok = Temporal.Worker.shutdown(worker, 1_000)

    assert_receive {:rpc, :shutdown_worker, request}, 15_000
    assert request.worker_heartbeat == nil
    assert request.task_queue_types == []
  end

  describe "poller autoscaling auto-enrolment" do
    test "a Worker with unconfigured pollers enrols when the Namespace asks for it" do
      {id, _worker} = start_worker(poller_autoscaling_auto_enroll: true)
      scaler = Temporal.Worker.Supervisor.via(id, :poller_scaler)

      assert_eventually(fn -> PollerScaler.targets(scaler) != %{} end)
      assert %{activity: 2} = PollerScaler.targets(scaler)

      # The pollers now report the live target on each poll.
      assert_receive {:rpc, :poll_activity_task_queue, %{poller_pool_info: %{target_pollers: 2}}},
                     15_000
    end

    test "it stays on fixed pollers when the Namespace does not ask" do
      {id, _worker} = start_worker(poller_autoscaling_auto_enroll: false)
      scaler = Temporal.Worker.Supervisor.via(id, :poller_scaler)

      assert_eventually(fn -> NamespaceInfo.get(id) != nil end)
      assert PollerScaler.targets(scaler) == %{}

      GenServer.cast(scaler, {:decision, :activity, 3})
      assert PollerScaler.status(scaler)[:activity] == 2
    end

    test "a Worker that set a poller count is left alone" do
      {id, worker} = start_worker([poller_autoscaling_auto_enroll: true], activity_pollers: 1)

      assert_eventually(fn -> NamespaceInfo.get(id) != nil end)

      refute Enum.any?(Supervisor.which_children(worker), fn {child, _pid, _type, _modules} ->
               child == :poller_scaler
             end)

      assert_receive {:rpc, :poll_activity_task_queue, %{poller_pool_info: %{target_pollers: 1}}},
                     15_000
    end

    test "poller_autoscaling: false opts out" do
      {_id, worker} =
        start_worker([poller_autoscaling_auto_enroll: true], poller_autoscaling: false)

      refute Enum.any?(Supervisor.which_children(worker), fn {child, _pid, _type, _modules} ->
               child == :poller_scaler
             end)
    end
  end

  defp assert_eventually(condition, attempts \\ 1_500) do
    cond do
      condition.() -> :ok
      attempts == 0 -> flunk("condition never became true")
      true -> Process.sleep(10) && assert_eventually(condition, attempts - 1)
    end
  end
end
