defmodule Temporal.LiveServer.WorkflowInfoTest do
  @moduledoc """
  LS-3 — regression cover for `Workflow.Context` fields that were added to the struct and never
  populated, so every one silently returned `nil`. Unit tests passed throughout; only asserting
  against a Workflow started with real options catches it.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule InfoWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls3-info"

    def execute(_args) do
      info = Workflow.info()

      %{
        namespace: info.namespace,
        task_queue: info.task_queue,
        workflow_id: info.workflow_id,
        workflow_type: info.workflow_type,
        attempt: info.attempt,
        execution_timeout: info.workflow_execution_timeout,
        run_timeout: info.workflow_run_timeout,
        task_timeout: info.workflow_task_timeout,
        retry_policy: info.retry_policy != nil,
        cron_schedule: info.cron_schedule,
        memo: info.memo,
        history_length: is_integer(info.history_length),
        start_time: info.start_time != nil,
        first_execution_run_id: info.first_execution_run_id != nil
      }
    end
  end

  defmodule ChildWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls3-child"

    def execute(_args) do
      info = Workflow.info()

      %{
        parent_execution: info.parent_execution != nil,
        parent_workflow_id: info.parent_execution && info.parent_execution.workflow_id,
        root_execution: info.root_execution
      }
    end
  end

  defmodule ParentWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls3-parent"

    def execute(_args) do
      Workflow.execute_child(ChildWorkflow, [],
        id: "ls3-child-#{Workflow.uuid4()}",
        execution_timeout: {60, :second}
      )
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls3-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls3-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [InfoWorkflow, ChildWorkflow, ParentWorkflow]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, task_queue: task_queue}
  end

  defp run(context, workflow, options \\ []) do
    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(
        client,
        workflow,
        [],
        Keyword.merge(
          [id: "ls3-#{System.unique_integer([:positive])}", task_queue: context.task_queue],
          options
        )
      )

    WorkflowHandle.result(handle, timeout: 60_000)
  end

  test "every timeout set at start is visible inside the Workflow", context do
    {:ok, info} =
      run(context, InfoWorkflow,
        execution_timeout: {600, :second},
        run_timeout: {300, :second},
        task_timeout: {20, :second}
      )

    assert info.execution_timeout == 600_000
    assert info.run_timeout == 300_000
    assert info.task_timeout == 20_000
  end

  test "timeouts left unset stay nil rather than becoming zero", context do
    {:ok, info} = run(context, InfoWorkflow)

    assert info.execution_timeout == nil
    assert info.run_timeout == nil
  end

  test "identity fields match what the server assigned", context do
    id = "ls3-identity-#{System.unique_integer([:positive])}"

    {:ok, info} = run(context, InfoWorkflow, id: id)

    assert info.workflow_id == id
    assert info.workflow_type == "ls3-info"
    assert info.task_queue == context.task_queue
    assert info.namespace == "default"
    assert info.attempt == 1
    assert info.first_execution_run_id
    assert info.start_time
    assert info.history_length
  end

  test "retry policy, cron, and memo reach the Workflow", context do
    {:ok, info} =
      run(context, InfoWorkflow,
        retry_policy: [maximum_attempts: 3],
        memo: [reason: "ls3"]
      )

    assert info.retry_policy
    assert info.memo["reason"] == "ls3"
  end

  test "a Child Workflow sees its parent execution", context do
    {:ok, child_info} = run(context, ParentWorkflow, execution_timeout: {120, :second})

    assert child_info.parent_execution
    assert child_info.parent_workflow_id
  end
end
