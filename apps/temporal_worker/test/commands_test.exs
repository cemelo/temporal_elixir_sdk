defmodule Temporal.Worker.CommandsTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, Payload}
  alias Temporal.Api.Namespace.V1.NamespaceInfo, as: NamespaceInfoProto
  alias Temporal.Api.Nexus.V1, as: Nexus

  alias Temporal.Api.Nexusservices.Workerservice.V1.{
    ExecuteCommandsRequest,
    ExecuteCommandsResponse
  }

  alias Temporal.Api.Worker.V1, as: W
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{Commands, Heartbeat}
  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor

  defp cancel(token),
    do: %W.WorkerCommand{type: {:cancel_activity, %W.CancelActivityCommand{task_token: token}}}

  defp request(commands),
    do: ExecuteCommandsRequest.encode(%ExecuteCommandsRequest{commands: commands})

  test "the control queue is shared by the VM and scoped to the Namespace" do
    assert Commands.control_queue("orders") ==
             "temporal-sys/worker-commands/orders/" <> Heartbeat.grouping_key()

    # A Worker whose Namespace has not advertised commands names no queue.
    assert Commands.control_queue_for("no-such-worker", "orders") == ""
    assert Commands.control_queue_for(nil, "orders") == ""
  end

  test "a cancel command reaches the process holding the token, and answers one result per command" do
    token = "token-#{System.unique_integer([:positive])}"
    :ok = Commands.track_activity(token)

    response =
      [cancel(token), cancel("nobody-holds-this")]
      |> request()
      |> Commands.execute()
      |> ExecuteCommandsResponse.decode()

    assert_received {:temporal_activity_cancel, :cancel_requested}

    # A token nobody holds is still a success: the Activity is simply no longer running.
    assert [
             %W.WorkerCommandResult{type: {:cancel_activity, %W.CancelActivityResult{}}},
             %W.WorkerCommandResult{type: {:cancel_activity, %W.CancelActivityResult{}}}
           ] = response.results

    Commands.untrack_activity(token)
    refute Commands.cancel_activity(token)
  end

  test "a command of a kind this SDK does not know gets an empty result, keeping the order" do
    response =
      [%W.WorkerCommand{}, cancel("x")]
      |> request()
      |> Commands.execute()
      |> ExecuteCommandsResponse.decode()

    assert [
             %W.WorkerCommandResult{type: nil},
             %W.WorkerCommandResult{type: {:cancel_activity, _}}
           ] =
             response.results
  end

  describe "a running Activity" do
    defmodule Waiting do
      use Temporal.Activity, name: "commands-waiting"

      @impl true
      def execute([owner]) do
        send(owner, {:running, self()})
        # Returns when cancelled, as an Activity that honours cancellation does.
        Temporal.Activity.Context.sleep(30_000)
      end
    end

    defmodule Rpc do
      @moduledoc false
      def intercept(:client_rpc, input, _next, owner) do
        send(owner, {:rpc, input.rpc, input.request})

        case input.rpc do
          :record_activity_task_heartbeat -> {:ok, %WS.RecordActivityTaskHeartbeatResponse{}}
          _other -> {:ok, %{}}
        end
      end
    end

    test "is cancelled by a pushed command without waiting for a heartbeat" do
      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: Temporal.Common.DataConverter.Default,
        interceptors: [{Rpc, self()}]
      }

      token = "running-#{System.unique_integer([:positive])}"

      task = %WS.PollActivityTaskQueueResponse{
        task_token: token,
        activity_id: "activity-1",
        activity_type: %ActivityType{name: "commands-waiting"},
        input: Connection.encode(connection, [self()]),
        attempt: 1
      }

      runner =
        Task.async(fn ->
          ActivityExecutor.execute(task,
            connection: connection,
            task_queue: "queue",
            activities: %{"commands-waiting" => Waiting}
          )
        end)

      assert_receive {:running, _activity}, 15_000

      [cancel(token)] |> request() |> Commands.execute()

      Task.await(runner, 30_000)
      assert_receive {:rpc, :respond_activity_task_canceled, canceled}, 15_000
      assert canceled.task_token == token

      # The record is gone once the task is done.
      refute Commands.cancel_activity(token)
    end
  end

  describe "the poller" do
    defmodule Server do
      @moduledoc false
      def intercept(:client_rpc, input, _next, {owner, agent}) do
        send(owner, {:rpc, input.rpc, input.request})

        case input.rpc do
          :describe_namespace ->
            {:ok,
             %WS.DescribeNamespaceResponse{
               namespace_info: %NamespaceInfoProto{
                 capabilities: %NamespaceInfoProto.Capabilities{worker_commands: true}
               }
             }}

          :poll_nexus_task_queue ->
            case Agent.get_and_update(agent, fn tasks ->
                   {List.first(tasks), Enum.drop(tasks, 1)}
                 end) do
              nil ->
                Process.sleep(50)
                {:ok, %WS.PollNexusTaskQueueResponse{}}

              task ->
                {:ok, task}
            end

          _other ->
            {:ok, %{}}
        end
      end
    end

    test "a Worker in a Namespace that sends commands polls the control queue and answers" do
      token = "polled-#{System.unique_integer([:positive])}"
      :ok = Commands.track_activity(token)

      task = %WS.PollNexusTaskQueueResponse{
        task_token: "nexus-task",
        request: %Nexus.Request{
          variant:
            {:start_operation,
             %Nexus.StartOperationRequest{
               service: "temporal.api.nexusservices.workerservice.v1.WorkerService",
               operation: "ExecuteCommands",
               payload: %Payload{data: request([cancel(token)])}
             }}
        }
      }

      {:ok, agent} = Agent.start_link(fn -> [task] end)
      id = "commands-#{System.unique_integer([:positive])}"

      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: Temporal.Common.DataConverter.Default,
        long_poll_timeout: 1_000,
        interceptors: [{Server, {self(), agent}}]
      }

      {:ok, worker} =
        Temporal.Worker.start_link(
          id: id,
          connection: connection,
          namespace: "default",
          task_queue: "queue-#{id}",
          activities: [Waiting],
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false
        )

      on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker, 1_000) end)

      assert_receive {:rpc, :poll_nexus_task_queue, poll}, 15_000
      assert poll.task_queue.name == Commands.control_queue("default")
      assert poll.task_queue.kind == :TASK_QUEUE_KIND_WORKER_COMMANDS
      assert poll.worker_instance_key == id
      assert poll.deployment_options == nil

      assert_receive {:temporal_activity_cancel, :cancel_requested}, 15_000

      assert_receive {:rpc, :respond_nexus_task_completed, completed}, 15_000
      assert completed.task_token == "nexus-task"
      assert {:start_operation, %{variant: {:sync_success, sync}}} = completed.response.variant

      assert [%{type: {:cancel_activity, _}}] =
               ExecuteCommandsResponse.decode(sync.payload.data).results

      # Once the Namespace is known to send commands, requests name the control queue.
      assert Commands.control_queue_for(id, "default") == Commands.control_queue("default")
    end
  end
end
