defmodule Temporal.SandboxWorkflowTest do
  use ExUnit.Case, async: false

  @moduletag :sandbox
  @moduletag timeout: 120_000

  defmodule GreetingActivity do
    use Temporal.Activity, name: "greeting"
    def execute([name]), do: "Hello, #{name}!"
  end

  defmodule GreetingWorkflow do
    use Temporal.Workflow, name: "greeting-workflow"

    def execute([name]) do
      Temporal.Workflow.execute_activity(GreetingActivity, [name],
        start_to_close_timeout: {10, :second}
      )
    end
  end

  setup do
    {:ok, environment} =
      Temporal.Testing.TestWorkflowEnvironment.create_sandbox(
        image:
          System.get_env("TEMPORAL_DOCKER_IMAGE") ||
            Temporal.Testing.Downloader.default_docker_image()
      )

    task_queue = "elixir-sdk-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        connection: environment.client.connection,
        namespace: "default",
        task_queue: task_queue,
        workflows: [GreetingWorkflow],
        activities: [GreetingActivity],
        workflow_pollers: 1,
        activity_pollers: 1
      )

    on_exit(fn ->
      Temporal.Testing.TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      if Process.alive?(worker), do: Temporal.Worker.shutdown(worker)
    end)

    %{environment: environment, task_queue: task_queue}
  end

  test "executes a Workflow and Activity against the Temporal sandbox", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, GreetingWorkflow, ["Elixir"],
               id: "greeting-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue,
               task_timeout: {10, :second}
             )

    assert {:ok, "Hello, Elixir!"} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 60_000)
  end
end
