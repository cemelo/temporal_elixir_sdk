defmodule Temporal.Client.InterceptionCoverageTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{Connection, Workflow, WorkflowHandle}

  defmodule StageInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:stage, operation, input})
      next.(input)
    end
  end

  defmodule LegacyInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:legacy, operation})
      next.(input)
    end
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns",
      identity: "client",
      interceptors: [
        {StageInterceptor, self()},
        {LegacyInterceptor, self()},
        {__MODULE__.Terminal, self()}
      ]
    }
  end

  defmodule Terminal do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, _owner) do
      case input.rpc do
        :signal_with_start_workflow_execution ->
          {:ok, %{run_id: "run-1", started: true}}

        :describe_workflow_execution ->
          {:ok, %{}}

        _other ->
          {:ok, %{run_id: "run-1", started: true}}
      end
    end
  end

  test "signal_with_start routes through its semantic stage" do
    client = Workflow.new(connection())

    Workflow.signal_with_start(client, "MyWorkflow", [1], "sig", [2],
      id: "wf-1",
      task_queue: "tq"
    )

    assert_received {:stage, :signal_with_start, input}
    assert input.workflow_type == "MyWorkflow"
    assert input.args == [1]
    assert input.signal_name == "sig"
    assert input.signal_args == [2]
  end

  test "describe routes through its semantic stage" do
    handle = WorkflowHandle.new(connection(), workflow_id: "wf-1", run_id: "run-1")

    WorkflowHandle.describe(handle)

    assert_received {:stage, :describe_workflow, input}
    assert input.workflow_id == "wf-1"
    assert input.run_id == "run-1"
  end

  test "an interceptor declaring only :client_rpc never sees the new stages" do
    client = Workflow.new(connection())

    Workflow.signal_with_start(client, "MyWorkflow", [1], "sig", [2],
      id: "wf-1",
      task_queue: "tq"
    )

    assert_received {:legacy, :client_rpc}
    refute_received {:legacy, :signal_with_start}
  end

  test "a stage interceptor can rewrite what is sent" do
    defmodule Rewriter do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def operations, do: [:signal_with_start]

      @impl true
      def intercept(:signal_with_start, input, next, _config) do
        next.(%{input | signal_name: "rewritten"})
      end
    end

    connection = %{
      connection()
      | interceptors: [{Rewriter, nil}, {StageInterceptor, self()}, {Terminal, self()}]
    }

    Workflow.signal_with_start(Workflow.new(connection), "MyWorkflow", [1], "sig", [2],
      id: "wf-1",
      task_queue: "tq"
    )

    assert_received {:stage, :signal_with_start, input}
    assert input.signal_name == "rewritten"
  end
end
