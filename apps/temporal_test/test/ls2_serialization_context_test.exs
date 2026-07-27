defmodule Temporal.LiveServer.SerializationContextTest do
  @moduledoc """
  LS-2 — what the payload codec is actually handed, end to end.

  Two known problems live here. Headers were codec-encoded, which silently breaks trace
  propagation under an encryption codec. And `Connection.with_serialization_context/2` has no
  production call sites, so client- and Activity-side codec calls carry only `namespace`.

  The context-threading tests below are expected to FAIL on the client and Activity paths. That
  failure is the point: it pins the unfinished half of data-conversion DC-2 rather than leaving it
  invisible.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule Recorder do
    @moduledoc false
    def start,
      do:
        Agent.start_link(fn -> [] end,
          name: Temporal.LiveServer.SerializationContextTest.Recorder
        )

    def record(entry), do: Agent.update(__MODULE__, &[entry | &1])
    def all, do: Agent.get(__MODULE__, &Enum.reverse(&1))
    def reset, do: Agent.update(__MODULE__, fn _ -> [] end)
  end

  defmodule TaggingCodec do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    alias Temporal.Api.Common.V1.Payload

    @encoding "binary/ls2-tagged"

    @impl true
    def encode(payloads, context) do
      Recorder.record({:encode, context})
      {:ok, Enum.map(payloads, &wrap/1)}
    end

    @impl true
    def decode(payloads, context) do
      Recorder.record({:decode, context})
      {:ok, Enum.map(payloads, &unwrap/1)}
    end

    defp wrap(%Payload{} = payload) do
      %Payload{
        metadata: %{"encoding" => @encoding},
        data: payload |> Protobuf.encode() |> Base.encode64()
      }
    end

    defp unwrap(%Payload{metadata: %{"encoding" => @encoding}, data: data}),
      do: data |> Base.decode64!() |> Payload.decode()

    defp unwrap(payload), do: payload

    def encoding, do: @encoding
  end

  defmodule EchoActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls2-echo"

    def execute([value]), do: "echoed:#{value}"
  end

  defmodule CodecWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls2-codec"

    def execute([value]) do
      Workflow.execute_activity(EchoActivity, [value], start_to_close_timeout: {10, :second})
    end
  end

  setup_all do
    {:ok, _} = Recorder.start()
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls2-#{System.unique_integer([:positive])}"

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        payload_codecs: [TaggingCodec]
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls2-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [CodecWorkflow],
        activities: [EchoActivity]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, connection: connection, task_queue: task_queue}
  end

  defp started_attributes(history) do
    events = if is_list(history), do: history, else: history.events

    Enum.find_value(events, fn
      %{attributes: {:workflow_execution_started_event_attributes, attrs}} -> attrs
      _ -> nil
    end)
  end

  defp run(context, options \\ []) do
    Recorder.reset()
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(
        client,
        CodecWorkflow,
        ["payload"],
        Keyword.merge(
          [id: "ls2-#{System.unique_integer([:positive])}", task_queue: context.task_queue],
          options
        )
      )

    {handle, WorkflowHandle.result(handle, timeout: 60_000)}
  end

  test "the codec runs on a real round trip at all", context do
    {_handle, result} = run(context)

    assert {:ok, "echoed:payload"} = result
    assert Recorder.all() != [], "the codec was never invoked"
  end

  test "every recorded context carries the namespace", context do
    {_handle, _} = run(context)

    contexts = for {_direction, ctx} <- Recorder.all(), do: ctx

    assert contexts != []

    assert Enum.all?(contexts, &(&1.namespace == "default")),
           "some codec call had no namespace: #{inspect(contexts)}"
  end

  test "Workflow-side codec calls are scoped to the execution", context do
    {handle, _} = run(context)

    contexts = for {_direction, ctx} <- Recorder.all(), do: ctx

    assert Enum.any?(contexts, &(&1.workflow_id == handle.workflow_id)),
           "no codec call carried workflow_id"
  end

  test "Activity-side codec calls are scoped to the Activity", context do
    run(context)

    contexts = for {_direction, ctx} <- Recorder.all(), do: ctx
    activity_scoped = Enum.filter(contexts, &(&1.activity_id != nil))

    assert activity_scoped != [],
           "no codec call carried activity_id -- a codec cannot select a key per Activity"

    scoped = hd(activity_scoped)
    assert scoped.activity_type == "ls2-echo"
    assert scoped.workflow_id
    assert scoped.task_queue == context.task_queue
  end

  test "Header is NOT codec-encoded, so trace context stays readable", context do
    {handle, _} = run(context, headers: %{"_tracer-data" => "trace-value"})

    {:ok, description} = WorkflowHandle.describe(handle)
    {:ok, history} = WorkflowHandle.fetch_history(handle)

    started = started_attributes(history)

    assert description
    header_fields = (started.header && started.header.fields) || %{}

    for {name, payload} <- header_fields do
      refute payload.metadata["encoding"] == TaggingCodec.encoding(),
             "header #{inspect(name)} went through the payload codec -- this breaks OpenTelemetry " <>
               "propagation, because interceptors read headers before they have a codec key"
    end
  end

  test "Memo IS codec-encoded, asserted against the same codec in the same run", context do
    {handle, _} = run(context, memo: [reason: "ls2"])

    {:ok, history} = WorkflowHandle.fetch_history(handle)

    started = started_attributes(history)

    memo_fields = (started.memo && started.memo.fields) || %{}
    assert memo_fields != %{}

    for {_name, payload} <- memo_fields do
      assert payload.metadata["encoding"] == TaggingCodec.encoding(),
             "Memo bypassed the codec chain -- an encryption codec would not protect it"
    end
  end

  test "Workflow arguments and results round-trip through the codec", context do
    {handle, result} = run(context)

    assert {:ok, "echoed:payload"} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)

    started = started_attributes(history)

    for payload <- started.input.payloads do
      assert payload.metadata["encoding"] == TaggingCodec.encoding()
    end
  end
end
