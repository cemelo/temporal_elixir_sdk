defmodule Temporal.Worker.TaskQueueRateLimitTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.{Poller, RateLimiter, SlotSupplier}
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:poll_rpc, input.rpc, input.request})
      {:ok, empty_response(input.rpc)}
    end

    defp empty_response(:poll_activity_task_queue),
      do: %WS.PollActivityTaskQueueResponse{task_token: <<>>}

    defp empty_response(:poll_workflow_task_queue),
      do: %WS.PollWorkflowTaskQueueResponse{task_token: <<>>}
  end

  describe "wire representation" do
    test "the declared limit reaches the Activity poll request" do
      poll(:activity, max_task_queue_activities_per_second: 7.5)

      assert_receive {:poll_rpc, :poll_activity_task_queue, request}
      assert request.task_queue_metadata.max_tasks_per_second.value == 7.5
    end

    test "an integer is sent as the double the field is declared as" do
      poll(:activity, max_task_queue_activities_per_second: 10)

      assert_receive {:poll_rpc, :poll_activity_task_queue, request}
      assert request.task_queue_metadata.max_tasks_per_second.value === 10.0
    end

    test "an unset limit sends nil, not an unlimited-looking zero" do
      poll(:activity, [])

      assert_receive {:poll_rpc, :poll_activity_task_queue, request}
      assert request.task_queue_metadata == nil
    end

    test "the Workflow poll carries no Activity rate limit" do
      poll(:workflow, max_task_queue_activities_per_second: 7.5)

      assert_receive {:poll_rpc, :poll_workflow_task_queue, request}
      refute Map.has_key?(request, :task_queue_metadata)
    end
  end

  describe "supervisor validation" do
    test "a non-positive or non-numeric limit is rejected before the first poll" do
      for value <- [0, -1, "5", :fast] do
        assert_raise ArgumentError,
                     ~r/max_task_queue_activities_per_second must be a positive number/,
                     fn -> init(max_task_queue_activities_per_second: value) end
      end
    end

    test "a positive limit is accepted" do
      assert {:ok, {_flags, _children}} = init(max_task_queue_activities_per_second: 5)
    end
  end

  defp poll(type, options) do
    id = "task-queue-rate-#{System.unique_integer([:positive])}"
    start_supervised!({SlotSupplier, name: WorkerSupervisor.via(id, :"#{type}_slots"), slots: 1})

    start_supervised!(
      {RateLimiter, name: WorkerSupervisor.via(id, :"#{type}_rate"), rate: :infinity}
    )

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      interceptors: [{RpcInterceptor, self()}]
    }

    poller_options =
      Keyword.merge(options,
        type: type,
        id: id,
        poller_id: 1,
        connection: connection,
        namespace: "default",
        task_queue: "rate-limited-queue"
      )

    {:ok, state} = Poller.init(poller_options)
    assert {:noreply, _state} = Poller.handle_info(:poll, state)
  end

  defp init(options) do
    WorkerSupervisor.init(
      Keyword.merge(
        [id: "task-queue-rate-supervisor", task_queue: "rate-limited-queue"],
        options
      )
    )
  end
end
