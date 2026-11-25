defmodule Temporal.Test.LS15NexusClientTest do
  @moduledoc """
  LS-15: the client-side Nexus operation API against a live server.

  Standalone Nexus Operations are a pre-release feature from server 1.32 (CLI 1.9.1 and later);
  server 1.31.2 (CLI 1.8.1) declared the RPCs without implementing them. This probes once and
  branches, printing which branch it took, so the suite still runs against an older server:

    * unsupported — asserts `UNIMPLEMENTED` rather than `INVALID_ARGUMENT`, covering the RPC names
      and request encoding up to the server's method dispatcher.
    * supported — runs the full lifecycle.
  """

  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag timeout: 240_000

  alias Temporal.Client.{Nexus, NexusOperationHandle}
  alias Temporal.Testing.TestWorkflowEnvironment

  @standalone_args [
    "--dynamic-config-value",
    "nexusoperation.enableStandalone=true",
    "--dynamic-config-value",
    "system.refreshNexusEndpointsMinWait=\"0s\"",
    "--dynamic-config-value",
    "history.enableChasmCallbacks=true"
  ]

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local(extra_args: @standalone_args)
    task_queue = "ls15-#{System.unique_integer([:positive])}"

    {:ok, endpoint} =
      TestWorkflowEnvironment.create_nexus_endpoint(environment, task_queue: task_queue)

    nexus = Temporal.Client.nexus(environment.client)
    supported? = supported?(nexus, endpoint.name)

    IO.puts(
      if supported? do
        "\nLS-15: server implements Standalone Nexus Operations -- running the lifecycle."
      else
        "\nLS-15: server does not implement Standalone Nexus Operations (needs server 1.32 or " <>
          "later) -- asserting the RPCs reach its dispatcher instead."
      end
    )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      TestWorkflowEnvironment.delete_nexus_endpoint(environment, endpoint.id)
    end)

    {:ok, nexus: nexus, endpoint: endpoint.name, supported?: supported?}
  end

  defp supported?(nexus, endpoint) do
    case Nexus.start(nexus, endpoint, "probe", "probe", %{},
           id: "ls15-probe",
           schedule_to_close_timeout: {5, :second}
         ) do
      {:error, error} -> Temporal.Client.Error.grpc_status(error) != 12
      _other -> true
    end
  end

  defp operation_id, do: "ls15-op-#{System.unique_integer([:positive])}"

  test "starting an operation", context do
    if context.supported?, do: assert_start(context), else: assert_refused(context, :start)
  end

  test "reading an operation's outcome", context do
    if context.supported?, do: assert_result(context), else: assert_refused(context, :result)
  end

  test "describing, cancelling, and terminating an operation", context do
    if context.supported?,
      do: assert_handle_operations(context),
      else: assert_refused(context, :handle_operations)
  end

  test "listing and counting operations", context do
    if context.supported?, do: assert_visibility(context), else: assert_refused(context, :list)
  end

  defp assert_start(context) do
    id = operation_id()

    assert {:ok, handle} =
             Nexus.start(context.nexus, context.endpoint, "ls15-service", "ls15-op", %{a: 1},
               id: id,
               schedule_to_close_timeout: {60, :second}
             )

    assert handle.operation_id == id
    assert handle.endpoint == context.endpoint
  end

  defp assert_result(context) do
    id = operation_id()

    assert {:ok, handle} =
             Nexus.start(context.nexus, context.endpoint, "ls15-service", "ls15-op", %{},
               id: id,
               schedule_to_close_timeout: {2, :second}
             )

    assert {:error, %Temporal.Failure.NexusOperationError{} = error} =
             NexusOperationHandle.result(handle, deadline: 120_000)

    assert error.operation_token == id
    assert error.endpoint == context.endpoint
  end

  defp assert_handle_operations(context) do
    id = operation_id()

    assert {:ok, handle} =
             Nexus.start(context.nexus, context.endpoint, "ls15-service", "ls15-op", %{},
               id: id,
               schedule_to_close_timeout: {60, :second}
             )

    assert {:ok, description} = NexusOperationHandle.describe(handle)
    assert description.operation_id == id

    assert {:ok, _} = NexusOperationHandle.cancel(handle, "ls15 cancel")
    assert {:ok, _} = NexusOperationHandle.terminate(handle, "ls15 terminate")
  end

  defp assert_visibility(context) do
    id = operation_id()

    assert {:ok, _handle} =
             Nexus.start(context.nexus, context.endpoint, "ls15-service", "ls15-op", %{},
               id: id,
               schedule_to_close_timeout: {60, :second}
             )

    assert {:ok, %{count: count}} = Nexus.count(context.nexus)
    assert count >= 1

    assert context.nexus |> Nexus.stream() |> Enum.any?(&(&1.operation_id == id))
  end

  defp assert_refused(context, group) do
    for {name, call} <- calls(context, group) do
      assert {:error, error} = call.(), "#{name} unexpectedly succeeded"

      assert Temporal.Client.Error.grpc_status(error) == 12,
             "#{name} did not reach the server's dispatcher, got #{inspect(error)}"

      assert Exception.message(error) =~ "unknown method",
             "#{name}: expected an unknown-method refusal, got #{inspect(error)}"
    end
  end

  defp calls(context, :start) do
    [
      {"start",
       fn ->
         Nexus.start(context.nexus, context.endpoint, "s", "o", %{}, id: operation_id())
       end}
    ]
  end

  defp calls(context, :result) do
    handle = Nexus.get_handle(context.nexus, operation_id())
    [{"result", fn -> NexusOperationHandle.result(handle, deadline: 10_000) end}]
  end

  defp calls(context, :handle_operations) do
    handle = Nexus.get_handle(context.nexus, operation_id())

    [
      {"describe", fn -> NexusOperationHandle.describe(handle) end},
      {"cancel", fn -> NexusOperationHandle.cancel(handle, "because") end},
      {"terminate", fn -> NexusOperationHandle.terminate(handle, "because") end},
      {"delete", fn -> NexusOperationHandle.delete(handle) end}
    ]
  end

  defp calls(context, :list) do
    [
      {"list", fn -> Nexus.list(context.nexus) end},
      {"count", fn -> Nexus.count(context.nexus) end}
    ]
  end
end
