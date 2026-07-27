defmodule Temporal.LiveServer.InterceptorReachabilityTest do
  @moduledoc """
  LS-4 — every declared interceptor stage must actually fire.

  The generic form of the OTel-Nexus-handler defect: `:execute_nexus_operation` and
  `:cancel_nexus_operation` were declared in the interceptor and listed in its moduledoc, but the
  Nexus executor had no interceptor pipeline at all, so nothing ever invoked them. Declaring a
  stage is not evidence it is reachable; only running a real execution and observing it is.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 240_000

  defmodule Observed do
    @moduledoc false
    def start, do: Agent.start_link(fn -> MapSet.new() end, name: __MODULE__)
    def saw(stage), do: Agent.update(__MODULE__, &MapSet.put(&1, stage))
    def all, do: Agent.get(__MODULE__, & &1)
  end

  defmodule StageInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, _config) do
      Observed.saw(operation)
      next.(input)
    end
  end

  defmodule EchoActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls4-echo"

    def execute([value]), do: "echo:#{value}"
  end

  defmodule ChildWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls4-child"

    def execute([value]), do: "child:#{value}"
  end

  defmodule BroadWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls4-broad"

    def execute([value]) do
      Workflow.set_signal_handler("ping", fn _ -> Workflow.put_state(:pinged) end)
      Workflow.set_query_handler("state", fn _ -> Workflow.get_state() end)
      Workflow.set_update_handler("bump", fn _ -> :bumped end)

      Workflow.execute_activity(EchoActivity, [value], start_to_close_timeout: {10, :second})

      Workflow.execute_local_activity(EchoActivity, [value],
        start_to_close_timeout: {10, :second},
        retry_policy: [maximum_attempts: 1]
      )

      Workflow.sleep({1, :millisecond})
      Workflow.execute_child(ChildWorkflow, [value], id: "ls4-child-#{Workflow.uuid4()}")

      Workflow.condition(fn -> Workflow.get_state() == :pinged end)
      "done:#{value}"
    end
  end

  setup_all do
    {:ok, _} = Observed.start()
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls4-#{System.unique_integer([:positive])}"

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        interceptors: [{StageInterceptor, nil}]
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls4-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [BroadWorkflow, ChildWorkflow],
        activities: [EchoActivity]
      )

    client = WorkflowClient.new(connection)

    {:ok, handle} =
      WorkflowClient.start(client, BroadWorkflow, ["v"],
        id: "ls4-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    {:ok, _} = WorkflowHandle.query(handle, "state")
    {:ok, _} = WorkflowHandle.signal(handle, "ping")
    {:ok, result} = WorkflowHandle.result(handle, timeout: 90_000)

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, observed: Observed.all(), result: result}
  end

  test "the Workflow actually ran", context do
    assert context.result == "done:v"
  end

  test "client-side stages fire", context do
    for stage <- [:client_rpc, :start_workflow, :query_workflow, :signal_workflow] do
      assert stage in context.observed, "client stage #{inspect(stage)} never fired"
    end
  end

  test "Workflow inbound stages fire", context do
    for stage <- [:execute_workflow, :handle_signal, :handle_query] do
      assert stage in context.observed, "Workflow stage #{inspect(stage)} never fired"
    end
  end

  test "Workflow outbound stages fire, including the three added late", context do
    for stage <- [:start_activity, :start_local_activity, :start_timer, :start_child_workflow] do
      assert stage in context.observed, "outbound stage #{inspect(stage)} never fired"
    end
  end

  test "the Activity inbound stage fires", context do
    assert :execute_activity in context.observed
  end

  test "no declared stage is silently unreachable in this execution", context do
    exercised = [
      :client_rpc,
      :start_workflow,
      :execute_workflow,
      :execute_activity,
      :start_activity,
      :start_local_activity,
      :start_timer,
      :start_child_workflow,
      :handle_signal,
      :handle_query,
      :signal_workflow,
      :query_workflow
    ]

    missing = Enum.reject(exercised, &(&1 in context.observed))

    assert missing == [],
           "declared but unreachable during a real execution: #{inspect(missing)}"
  end
end
