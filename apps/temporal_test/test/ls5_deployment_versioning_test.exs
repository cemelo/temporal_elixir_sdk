defmodule Temporal.LiveServer.DeploymentVersioningTest do
  @moduledoc """
  LS-5 — Worker Deployment versioning against a real server.

  This decides which build of Workflow code the server routes traffic to. None of it is observable
  without a server: a misconfigured Worker starts, polls happily, and takes work it should not.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Deployment
  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule V1Workflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls5-versioned", versioning_behavior: :pinned

    def execute(_args), do: "v1"
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    connection = %{environment.client.connection | long_poll_timeout: 5_000}

    {:ok, environment: environment, connection: connection}
  end

  defp start_versioned_worker(context, deployment_name, build_id, task_queue) do
    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls5-#{build_id}-#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: task_queue,
        workflows: [V1Workflow],
        deployment_options: [
          deployment_name: deployment_name,
          build_id: build_id,
          use_worker_versioning: true,
          default_versioning_behavior: :pinned
        ]
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)
    worker
  end

  test "a versioned Worker registers its deployment version with the server", context do
    name = "ls5-dep-#{System.unique_integer([:positive])}"
    build_id = "build-1"
    task_queue = "ls5-#{System.unique_integer([:positive])}"

    start_versioned_worker(context, name, build_id, task_queue)

    client = Deployment.new(context.connection)

    assert eventually(fn ->
             match?({:ok, _}, Deployment.describe_version(client, name, build_id))
           end),
           "the server never saw deployment version #{name}/#{build_id}"
  end

  test "set_current_version routes new Workflows to that version", context do
    name = "ls5-current-#{System.unique_integer([:positive])}"
    build_id = "build-current"
    task_queue = "ls5-#{System.unique_integer([:positive])}"

    start_versioned_worker(context, name, build_id, task_queue)

    client = Deployment.new(context.connection)

    assert eventually(fn ->
             match?({:ok, _}, Deployment.describe_version(client, name, build_id))
           end)

    assert {:ok, _} = Deployment.set_current_version(client, name, build_id)
    assert {:ok, described} = Deployment.describe(client, name)
    assert described

    workflow_client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(workflow_client, V1Workflow, [],
        id: "ls5-routed-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    assert {:ok, "v1"} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "a versioned Worker receives no tasks until its version is current", context do
    name = "ls5-uncurrent-#{System.unique_integer([:positive])}"
    task_queue = "ls5-#{System.unique_integer([:positive])}"

    start_versioned_worker(context, name, "build-uncurrent", task_queue)

    workflow_client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(workflow_client, V1Workflow, [],
        id: "ls5-uncurrent-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    assert {:error, %GRPC.RPCError{status: 4}} =
             WorkflowHandle.result(handle, timeout: 5_000)

    client = Deployment.new(context.connection)

    assert eventually(fn ->
             match?({:ok, _}, Deployment.describe_version(client, name, "build-uncurrent"))
           end)

    assert {:ok, _} = Deployment.set_current_version(client, name, "build-uncurrent")
    assert {:ok, "v1"} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "an atom Worker id is coerced, not left to fail on every poll", context do
    task_queue = "ls5-atom-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: :"ls5_atom_#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: task_queue,
        workflows: [V1Workflow]
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    workflow_client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(workflow_client, V1Workflow, [],
        id: "ls5-atom-run-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    assert {:ok, "v1"} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "a malformed deployment configuration fails Worker start, not the first poll", context do
    Process.flag(:trap_exit, true)

    result =
      Temporal.Worker.start_link(
        id: "ls5-bad-#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: "ls5-bad",
        workflows: [V1Workflow],
        deployment_options: [use_worker_versioning: true]
      )

    assert {:error, {%ArgumentError{message: message}, _stacktrace}} = result
    assert message =~ "requires both :deployment_name and :build_id"

    Process.flag(:trap_exit, false)
  end

  defp eventually(fun, attempts \\ 40) do
    Enum.reduce_while(1..attempts, false, fn _, _ ->
      if fun.() do
        {:halt, true}
      else
        Process.sleep(250)
        {:cont, false}
      end
    end)
  end
end
