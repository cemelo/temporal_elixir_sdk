defmodule Temporal.LiveServer.ClientErrorsTest do
  @moduledoc """
  LS-12 — real server status codes mapped to Elixir errors.

  A mock asserts our own assumptions about what the server returns. Only the server settles what it
  actually returns, and the retry classification depends on getting this right: a status wrongly
  treated as transient turns a clear error into a timeout.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment

  @moduletag :integration
  @moduletag timeout: 240_000

  defmodule Simple do
    @moduledoc false
    use Temporal.Workflow, name: "ls12-simple"

    def execute(_args), do: :ok
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    connection = %{environment.client.connection | long_poll_timeout: 5_000}
    task_queue = "ls12-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls12-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [Simple]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, connection: connection, task_queue: task_queue}
  end

  defp client(context), do: WorkflowClient.new(context.connection)

  test "describing a Workflow that does not exist returns promptly, not after retries", context do
    handle =
      WorkflowHandle.new(context.connection,
        workflow_id: "ls12-missing-#{System.unique_integer([:positive])}",
        run_id: ""
      )

    started = System.monotonic_time(:millisecond)
    assert {:error, _reason} = WorkflowHandle.describe(handle)
    elapsed = System.monotonic_time(:millisecond) - started

    assert elapsed < 5_000, "NOT_FOUND appears to be retried; took #{elapsed}ms"
  end

  test "starting a Workflow twice with the same id is refused, not retried", context do
    id = "ls12-dupe-#{System.unique_integer([:positive])}"

    {:ok, handle} =
      WorkflowClient.start(client(context), Simple, [],
        id: id,
        task_queue: context.task_queue,
        execution_timeout: {60, :second}
      )

    assert {:ok, :ok} = WorkflowHandle.result(handle, timeout: 60_000)

    started = System.monotonic_time(:millisecond)

    result =
      WorkflowClient.start(client(context), Simple, [],
        id: id,
        task_queue: context.task_queue,
        id_reuse_policy: :WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        execution_timeout: {60, :second}
      )

    elapsed = System.monotonic_time(:millisecond) - started

    assert {:error, _reason} = result

    assert elapsed < 5_000, "ALREADY_EXISTS appears to be retried; took #{elapsed}ms"
  end

  test "an unknown namespace is refused promptly", context do
    handle =
      WorkflowHandle.new(context.connection,
        workflow_id: "ls12-ns-#{System.unique_integer([:positive])}",
        run_id: ""
      )

    started = System.monotonic_time(:millisecond)
    assert {:error, _} = WorkflowHandle.describe(handle, namespace: "does-not-exist")
    elapsed = System.monotonic_time(:millisecond) - started

    assert elapsed < 5_000
  end

  test "querying a Workflow that does not exist is refused", context do
    handle =
      WorkflowHandle.new(context.connection,
        workflow_id: "ls12-query-#{System.unique_integer([:positive])}",
        run_id: ""
      )

    assert {:error, _} = WorkflowHandle.query(handle, "anything")
  end

  test "signalling a Workflow that does not exist is refused", context do
    handle =
      WorkflowHandle.new(context.connection,
        workflow_id: "ls12-signal-#{System.unique_integer([:positive])}",
        run_id: ""
      )

    assert {:error, _} = WorkflowHandle.signal(handle, "nope")
  end

  test "an invalid argument is refused rather than retried", context do
    started = System.monotonic_time(:millisecond)

    result =
      WorkflowClient.start(client(context), Simple, [],
        id: "ls12-invalid-#{System.unique_integer([:positive])}",
        task_queue: "",
        execution_timeout: {60, :second}
      )

    elapsed = System.monotonic_time(:millisecond) - started

    assert {:error, _} = result
    assert elapsed < 5_000, "INVALID_ARGUMENT appears to be retried; took #{elapsed}ms"
  end
end
