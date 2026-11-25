defmodule Temporal.LiveServer.CodecHeadersTest do
  @moduledoc """
  LS-16 — the Worker's `:codec_headers` option, end to end.

  With the option on, headers a Workflow emits are written to Event History through the payload
  codec chain, and headers arriving at a Workflow or an Activity are decoded before user code sees
  them. Headers a client supplies are never encoded, and still have to be readable.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Common.PayloadCodec.Zlib
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule HeaderActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls16-headers"

    def execute(_args), do: Temporal.Activity.info().headers
  end

  defmodule HeaderWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls16-codec-headers"

    def execute(_args) do
      seen_by_activity =
        Workflow.execute_activity(HeaderActivity, [],
          start_to_close_timeout: {10, :second},
          headers: %{"from-workflow" => "secret"}
        )

      %{workflow: Workflow.info().headers, activity: seen_by_activity}
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls16-#{System.unique_integer([:positive])}"

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        payload_codecs: [Zlib]
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls16-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [HeaderWorkflow],
        activities: [HeaderActivity],
        codec_headers: true
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    {:ok, connection: connection, task_queue: task_queue}
  end

  test "Workflow-emitted headers are encoded in history and decoded on arrival", context do
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, HeaderWorkflow, [],
        id: "ls16-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        headers: %{"from-client" => "plain"}
      )

    assert {:ok, result} = WorkflowHandle.result(handle, timeout: 60_000)

    # The client's header was not encoded and the Workflow still reads it.
    assert result.workflow["from-client"] == "plain"
    # The Activity sees the decoded value of the header the Workflow emitted.
    assert result.activity["from-workflow"] == "secret"

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    events = if is_list(history), do: history, else: history.events

    started =
      Enum.find_value(events, fn
        %{attributes: {:workflow_execution_started_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    scheduled =
      Enum.find_value(events, fn
        %{attributes: {:activity_task_scheduled_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    assert started.header.fields["from-client"].metadata["encoding"] == "json/plain"
    assert scheduled.header.fields["from-workflow"].metadata["encoding"] == "binary/zlib"
  end
end
