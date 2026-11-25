defmodule Temporal.Worker.PollerTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{Poller, RateLimiter, SlotSupplier}
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responses}) do
      send(owner, {:poll_rpc, input.rpc, input.request, input.options})
      Agent.get_and_update(responses, fn [response | rest] -> {response, rest} end)
    end
  end

  test "releases empty polls, uses the sticky queue, and backs off after errors" do
    id = "poller-test-#{System.unique_integer([:positive])}"
    slots = WorkerSupervisor.via(id, :workflow_slots)
    rate = WorkerSupervisor.via(id, :workflow_rate)
    start_supervised!({SlotSupplier, name: slots, slots: 1})
    start_supervised!({RateLimiter, name: rate, rate: :infinity})

    responses =
      start_supervised!(
        {Agent,
         fn ->
           [
             {:ok, %WS.PollWorkflowTaskQueueResponse{task_token: <<>>}},
             {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}
           ]
         end}
      )

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{RpcInterceptor, {self(), responses}}],
      long_poll_timeout: 123
    }

    options = [
      type: :workflow,
      id: id,
      poller_id: 1,
      connection: connection,
      namespace: "default",
      task_queue: "normal-queue",
      sticky_task_queue: "sticky-queue",
      sticky_poller?: true
    ]

    assert {:ok, state} = Poller.init(options)
    assert_receive :poll

    assert {:noreply, after_empty} = Poller.handle_info(:poll, state)
    assert after_empty.backoff == 100

    assert_receive {:poll_rpc, :poll_workflow_task_queue, request, rpc_options}
    assert request.task_queue.name == "sticky-queue"
    assert request.task_queue.normal_name == "normal-queue"
    assert request.task_queue.kind == :TASK_QUEUE_KIND_STICKY
    assert rpc_options[:timeout] == 123

    assert_receive :poll

    log =
      capture_log(fn ->
        assert {:noreply, after_error} = Poller.handle_info(:poll, after_empty)
        assert after_error.backoff == 200
      end)

    assert log =~ "workflow poll failed"
    assert_receive {:poll_rpc, :poll_workflow_task_queue, _request, _options}
    assert_receive :poll, 15_000
  end

  defmodule InFlightInterceptor do
    alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}

    def intercept(:client_rpc, %{rpc: :poll_activity_task_queue}, _next, {owner, polls}) do
      case Agent.get_and_update(polls, fn taken -> {taken, taken + 1} end) do
        0 -> {:ok, task(owner)}
        _later -> Process.sleep(:infinity)
      end
    end

    def intercept(:client_rpc, _input, _next, _config),
      do: {:ok, %WS.RespondActivityTaskCompletedResponse{}}

    defp task(owner) do
      %WS.PollActivityTaskQueueResponse{
        task_token: "in-flight-token",
        workflow_namespace: "default",
        workflow_type: %WorkflowType{name: "wf"},
        workflow_execution: %WorkflowExecution{workflow_id: "wf", run_id: "run"},
        activity_type: %ActivityType{name: "poller-test-blocking"},
        activity_id: "activity-id",
        input:
          Connection.encode(
            %Connection{
              channel: nil,
              target: "test",
              namespace: "default",
              identity: "worker",
              data_converter: Temporal.Common.DataConverter.Default
            },
            [owner]
          ),
        attempt: 1
      }
    end
  end

  defmodule BlockingActivity do
    use Temporal.Activity, name: "poller-test-blocking"

    def execute([owner]) do
      send(owner, {:activity_running, self()})

      receive do
        :finish -> :ok
      end
    end
  end

  describe "a slot in flight" do
    test "is used while the task runs and returned when it finishes" do
      {slots, poller} = start_activity_poller()

      assert_receive {:activity_running, activity}, 15_000

      assert %{reserved: 2, used: 1} =
               eventually(slots, &(&1.used == 1 and &1.reserved == 2))

      send(activity, :finish)

      assert %{used: 0} = eventually(slots, &(&1.used == 0))
      assert Process.alive?(poller)
    end

    test "is returned when the task running in it is killed" do
      {slots, _poller} = start_activity_poller()

      assert_receive {:activity_running, activity}, 15_000
      assert %{used: 1} = eventually(slots, &(&1.used == 1))

      Process.exit(activity, :kill)

      assert %{reserved: 1, used: 0} = eventually(slots, &(&1.reserved == 1 and &1.used == 0))
    end
  end

  describe "a task that cannot be started" do
    test "returns its slot when the task supervisor is saturated" do
      {slots, state} = poller_with_task(max_children: 0)

      log = capture_log(fn -> assert {:noreply, _state} = Poller.handle_info(:poll, state) end)

      assert log =~ "could not be started and its slot was returned"
      assert %{reserved: 0, used: 0} = eventually(slots, &(&1.reserved == 0))
    end

    test "returns its slot when there is no task supervisor at all" do
      {slots, state} = poller_with_task(:none)

      log = capture_log(fn -> assert {:noreply, _state} = Poller.handle_info(:poll, state) end)

      assert log =~ "could not be started and its slot was returned"
      assert %{reserved: 0, used: 0} = eventually(slots, &(&1.reserved == 0))
    end
  end

  defp start_activity_poller do
    id = "poller-inflight-#{System.unique_integer([:positive])}"
    owner = self()
    slots = WorkerSupervisor.via(id, :activity_slots)

    start_supervised!(Supervisor.child_spec({SlotSupplier, name: slots, slots: 2}, id: {:s, id}))

    start_supervised!(
      Supervisor.child_spec(
        {RateLimiter, name: WorkerSupervisor.via(id, :activity_rate), rate: :infinity},
        id: {:r, id}
      )
    )

    start_supervised!(
      Supervisor.child_spec({Task.Supervisor, name: WorkerSupervisor.via(id, :tasks)},
        id: {:t, id}
      )
    )

    polls = start_supervised!({Agent, fn -> 0 end}, id: {:a, id})

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{InFlightInterceptor, {owner, polls}}]
    }

    poller =
      start_supervised!(
        Supervisor.child_spec(
          {Poller,
           [
             type: :activity,
             id: id,
             poller_id: 1,
             connection: connection,
             namespace: "default",
             task_queue: "queue",
             activities: %{"poller-test-blocking" => BlockingActivity}
           ]},
          id: {:p, id},
          shutdown: :brutal_kill
        )
      )

    {slots, poller}
  end

  defp poller_with_task(task_supervisor) do
    id = "poller-leak-#{System.unique_integer([:positive])}"
    slots = WorkerSupervisor.via(id, :workflow_slots)
    rate = WorkerSupervisor.via(id, :workflow_rate)

    start_supervised!(Supervisor.child_spec({SlotSupplier, name: slots, slots: 1}, id: {:s, id}))

    start_supervised!(
      Supervisor.child_spec({RateLimiter, name: rate, rate: :infinity}, id: {:r, id})
    )

    case task_supervisor do
      :none ->
        :ok

      options ->
        start_supervised!(
          Supervisor.child_spec(
            {Task.Supervisor, [name: WorkerSupervisor.via(id, :tasks)] ++ options},
            id: {:t, id}
          )
        )
    end

    responses =
      start_supervised!(
        {Agent, fn -> [{:ok, %WS.PollWorkflowTaskQueueResponse{task_token: "token"}}] end},
        id: {:a, id}
      )

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{RpcInterceptor, {self(), responses}}],
      long_poll_timeout: 10
    }

    {:ok, state} =
      Poller.init(
        type: :workflow,
        id: id,
        poller_id: 1,
        connection: connection,
        namespace: "default",
        task_queue: "normal-queue",
        workflows: %{}
      )

    {slots, state}
  end

  defp eventually(slots, predicate, attempts \\ 3_000) do
    status = SlotSupplier.status(slots)

    cond do
      predicate.(status) -> status
      attempts > 0 -> Process.sleep(5) && eventually(slots, predicate, attempts - 1)
      true -> flunk("condition never became true, last status: #{inspect(status)}")
    end
  end
end
