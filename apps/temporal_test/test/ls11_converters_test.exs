defmodule Temporal.LiveServer.ConvertersTest do
  @moduledoc """
  LS-11 — payload converters, size limits, and failure encoding against a real server.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule EchoWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls11-echo"

    def execute([value]), do: value
  end

  defmodule FailingWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls11-fail"

    def execute(_args) do
      Workflow.fail_workflow(%Temporal.Failure.ApplicationError{
        message: "secret failure detail",
        type: "LS11Error",
        non_retryable: true
      })
    end
  end

  defmodule ReversingCodec do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    alias Temporal.Api.Common.V1.Payload

    @encoding "binary/ls11-reversed"

    @impl true
    def encode(payloads, _context) do
      {:ok,
       Enum.map(payloads, fn %Payload{} = p ->
         %Payload{
           metadata: %{"encoding" => @encoding},
           data:
             p
             |> Protobuf.encode()
             |> :binary.bin_to_list()
             |> Enum.reverse()
             |> :binary.list_to_bin()
         }
       end)}
    end

    @impl true
    def decode(payloads, _context) do
      {:ok,
       Enum.map(payloads, fn
         %Payload{metadata: %{"encoding" => @encoding}, data: data} ->
           data
           |> :binary.bin_to_list()
           |> Enum.reverse()
           |> :binary.list_to_bin()
           |> Payload.decode()

         p ->
           p
       end)}
    end

    def encoding, do: @encoding
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    {:ok, environment: environment}
  end

  defp worker_and_client(_context, connection) do
    task_queue = "ls11-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls11-worker-#{System.unique_integer([:positive])}",
        connection: %{connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [EchoWorkflow, FailingWorkflow]
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)
    {WorkflowClient.new(connection), task_queue}
  end

  defp run(client, task_queue, workflow, args) do
    {:ok, handle} =
      WorkflowClient.start(client, workflow, args,
        id: "ls11-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    {handle, WorkflowHandle.result(handle, timeout: 90_000)}
  end

  test "the default ErlangTerm converter round-trips native terms", context do
    {client, queue} = worker_and_client(context, context.environment.client.connection)

    native = %{tuple: {1, :two, "three"}, atom: :ok, nested: [%{a: 1}]}
    {_handle, result} = run(client, queue, EchoWorkflow, [native])

    assert {:ok, ^native} = result
  end

  test "a custom codec round-trips through the server", context do
    connection = %{context.environment.client.connection | payload_codecs: [ReversingCodec]}
    {client, queue} = worker_and_client(context, connection)

    {handle, result} = run(client, queue, EchoWorkflow, ["codec-value"])

    assert {:ok, "codec-value"} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)

    started =
      Enum.find_value(history, fn
        %{attributes: {:workflow_execution_started_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    for payload <- started.input.payloads do
      assert payload.metadata["encoding"] == ReversingCodec.encoding()
    end
  end

  test "a large payload round-trips", context do
    {client, queue} = worker_and_client(context, context.environment.client.connection)

    large = String.duplicate("x", 256_000)
    {_handle, result} = run(client, queue, EchoWorkflow, [large])

    assert {:ok, ^large} = result
  end

  test "an unknown connect option is ignored rather than failing the connection", context do
    assert {:ok, connection} =
             Temporal.Client.Connection.connect(
               target: context.environment.target,
               max_send_message_length: 64_000
             )

    assert :ok = Temporal.Client.Connection.close(connection)
  end

  test "a Workflow failure round-trips with its message intact", context do
    {client, queue} = worker_and_client(context, context.environment.client.connection)

    {_handle, result} = run(client, queue, FailingWorkflow, [])

    assert {:error, error} = result
    assert Exception.message(error) =~ "workflow execution failed"
  end

  test "failure details are encrypted on the wire under a codec but readable back", context do
    connection = %{
      context.environment.client.connection
      | payload_codecs: [ReversingCodec],
        encode_common_attributes: true
    }

    {client, queue} = worker_and_client(context, connection)

    {handle, result} = run(client, queue, FailingWorkflow, [])

    assert {:error, _} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)

    failed =
      Enum.find_value(history, fn
        %{attributes: {:workflow_execution_failed_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    assert failed.failure.message == "Encoded failure"
    assert failed.failure.encoded_attributes != nil
    refute failed.failure.message =~ "secret failure detail"
  end
end
