defmodule Temporal.Worker.PollerExecutionTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.Duration
  alias Temporal.Worker.{Poller, RateLimiter, SlotSupplier}
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  @identity "poller-execution-worker"

  defmodule TestActivity do
    use Temporal.Activity, name: "poller-execution-activity"

    def execute([owner]) do
      send(owner, :activity_user_code_executed)
      :completed
    end
  end

  defmodule RpcInterceptor do
    def intercept(:client_rpc, %{rpc: :poll_activity_task_queue}, _next, transport) do
      case Agent.get_and_update(transport, fn
             %{task: nil, owner: owner} = state -> {{:wait, owner}, state}
             %{task: task} = state -> {{:task, task}, %{state | task: nil}}
           end) do
        {:task, task} ->
          {:ok, task}

        {:wait, owner} ->
          send(owner, {:poll_blocked, self()})

          receive do
            :finish_poll -> {:ok, %WS.PollActivityTaskQueueResponse{}}
          end
      end
    end

    def intercept(
          :client_rpc,
          %{rpc: :respond_activity_task_completed} = input,
          _next,
          transport
        ) do
      {owner, response} =
        Agent.get_and_update(transport, fn
          %{owner: owner, responses: [response | remaining]} = state ->
            {{owner, response}, %{state | responses: remaining}}

          %{responses: []} ->
            raise "unexpected extra response attempt"
        end)

      send(owner, {:response_attempt, self(), input.request})
      response
    end

    def intercept(:client_rpc, input, _next, _transport) do
      raise "unexpected RPC: #{inspect(input.rpc)}"
    end
  end

  test "logs an exhausted response error with task type and worker identity" do
    first_error = %GRPC.RPCError{status: 14, message: "first response failure"}
    final_error = %GRPC.RPCError{status: 14, message: "final response failure"}

    log =
      capture_log(fn ->
        slot_supplier =
          start_activity_poller([{:error, first_error}, {:error, final_error}])

        await_execution(slot_supplier, 2)
        Logger.flush()
      end)

    assert log =~ "Temporal activity task execution failed"
    assert log =~ "worker identity \"#{@identity}\""
    assert log =~ "final response failure"
    refute log =~ "first response failure"
  end

  test "does not log successful response delivery as an execution error" do
    log =
      capture_log(fn ->
        slot_supplier =
          start_activity_poller([{:ok, %WS.RespondActivityTaskCompletedResponse{}}])

        await_execution(slot_supplier, 1)
        Logger.flush()
      end)

    refute log =~ "task execution failed"
  end

  defp start_activity_poller(responses) do
    id = "poller-execution-#{System.unique_integer([:positive])}"
    owner = self()

    transport =
      start_supervised!(
        {Agent, fn -> %{owner: owner, responses: responses, task: nil} end},
        id: {:transport, id}
      )

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: @identity,
      interceptors: [{RpcInterceptor, transport}]
    }

    Agent.update(transport, fn state ->
      %{state | task: activity_task(connection, owner)}
    end)

    task_supervisor = WorkerSupervisor.via(id, :tasks)
    slot_supplier = WorkerSupervisor.via(id, :activity_slots)
    rate_limiter = WorkerSupervisor.via(id, :activity_rate)

    start_supervised!(
      Supervisor.child_spec({Task.Supervisor, name: task_supervisor}, id: {:tasks, id})
    )

    start_supervised!(
      Supervisor.child_spec(
        {SlotSupplier, name: slot_supplier, slots: 2},
        id: {:activity_slots, id}
      )
    )

    start_supervised!(
      Supervisor.child_spec(
        {RateLimiter, name: rate_limiter, rate: :infinity},
        id: {:activity_rate, id}
      )
    )

    options = [
      type: :activity,
      id: id,
      poller_id: 1,
      connection: connection,
      namespace: "default",
      task_queue: "queue",
      activities: %{"poller-execution-activity" => TestActivity},
      task_response_retry: [max_attempts: 2, initial_backoff_ms: 1, max_backoff_ms: 1]
    ]

    start_supervised!(
      Supervisor.child_spec({Poller, options},
        id: {:poller, id},
        shutdown: :brutal_kill
      )
    )

    slot_supplier
  end

  defp await_execution(slot_supplier, response_attempts) do
    assert_receive :activity_user_code_executed, 1_000
    refute_receive :activity_user_code_executed

    for _ <- 1..response_attempts do
      assert_receive {:response_attempt, _task, %{task_token: "activity-task-token"}}, 1_000
    end

    refute_receive {:response_attempt, _task, _request}
    assert_receive {:poll_blocked, _poller}, 1_000
    await_slot_reservations(slot_supplier, 1, 100)
  end

  defp await_slot_reservations(slot_supplier, expected, attempts_left) do
    case SlotSupplier.status(slot_supplier) do
      %{reserved: ^expected, used: 0} ->
        :ok

      _status when attempts_left > 0 ->
        Process.sleep(5)
        await_slot_reservations(slot_supplier, expected, attempts_left - 1)

      status ->
        flunk("expected #{expected} reserved slot(s) and none used, got: #{inspect(status)}")
    end
  end

  defp activity_task(connection, owner) do
    %WS.PollActivityTaskQueueResponse{
      task_token: "activity-task-token",
      workflow_namespace: "default",
      workflow_type: %WorkflowType{name: "workflow-type"},
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      activity_type: %ActivityType{name: "poller-execution-activity"},
      activity_id: "activity-id",
      input: Connection.encode(connection, [owner]),
      heartbeat_details: Connection.encode(connection, []),
      attempt: 1,
      start_to_close_timeout: Duration.to_proto({10, :second})
    }
  end
end
