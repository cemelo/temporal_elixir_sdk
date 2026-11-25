defmodule Temporal.LiveServer.PlanCoverageTest do
  @moduledoc """
  LS-22 — the remaining pieces of the API upgrade, each against a real server.

  Standalone Activity operator commands carrying request ids, versioning overrides on client and
  Child Workflow starts, resource ids on real task completions, and Namespace soft delete and
  restore. Where a server may not implement something, the test says which way it went.
  """
  use ExUnit.Case, async: false

  alias Temporal.Api.Activity.V1.ActivityOptions
  alias Temporal.Client.{Activity, ActivityHandle, Operator, WorkflowHandle}
  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 240_000

  @flags [
    "history.enableStandaloneActivityOperatorCommands=true",
    "frontend.enableBatchOperationsForStandaloneActivities=true"
  ]

  defmodule Spy do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @watched [
      :respond_workflow_task_completed,
      :respond_activity_task_completed,
      :record_activity_task_heartbeat,
      :pause_activity_execution,
      :unpause_activity_execution,
      :reset_activity_execution,
      :update_activity_execution_options
    ]

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, next, owner) do
      result = next.(input)
      if input.rpc in @watched, do: send(owner, {:rpc, input.rpc, input.request, result})
      result
    end
  end

  defmodule SlowActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls22-slow"

    def execute(_args) do
      Temporal.Activity.heartbeat(:started)
      Temporal.Activity.Context.sleep(120_000)
    end
  end

  defmodule QuickActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls22-quick"

    def execute([value]) do
      Temporal.Activity.heartbeat(:working)
      value
    end
  end

  defmodule ChildWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls22-child"

    def execute([value]), do: {:child, value}
  end

  defmodule ParentWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls22-parent"

    def execute([child_id]) do
      child =
        Workflow.execute_child(ChildWorkflow, [1],
          id: child_id,
          versioning_override: :auto_upgrade
        )

      activity =
        Workflow.execute_activity(QuickActivity, [2], start_to_close_timeout: {30, :second})

      {child, activity}
    end
  end

  setup_all do
    {:ok, environment} =
      TestWorkflowEnvironment.create_local(
        extra_args: Enum.flat_map(@flags, &["--dynamic-config-value", &1])
      )

    task_queue = "ls22-#{System.unique_integer([:positive])}"
    connection = %{environment.client.connection | long_poll_timeout: 5_000}

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    {:ok, environment: environment, connection: connection, task_queue: task_queue}
  end

  defp spied(context), do: %{context.connection | interceptors: [{Spy, self()}]}

  defp start_worker(context, options) do
    {:ok, worker} =
      Temporal.Worker.start_link(
        [
          id: "ls22-worker-#{System.unique_integer([:positive])}",
          connection: spied(context),
          task_queue: context.task_queue
        ] ++ options
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker, 5_000) end)
    worker
  end

  defp events(handle) do
    {:ok, history} = WorkflowHandle.fetch_history(handle)
    if is_list(history), do: history, else: history.events
  end

  defp started(handle) do
    %{attributes: {:workflow_execution_started_event_attributes, attributes}} = hd(events(handle))
    attributes
  end

  test "a standalone Activity is paused, unpaused, reset and re-optioned with request ids",
       context do
    start_worker(context, activities: [SlowActivity])
    activities = Activity.new(spied(context))
    id = "ls22-operator-#{System.unique_integer([:positive])}"

    {:ok, handle} =
      Activity.start(activities, SlowActivity, [],
        id: id,
        task_queue: context.task_queue,
        start_to_close_timeout: {120, :second},
        heartbeat_timeout: {60, :second}
      )

    # Wait until it is running, so the commands act on a live attempt.
    assert_receive {:rpc, :record_activity_task_heartbeat, heartbeat, {:ok, _}}, 30_000
    assert heartbeat.resource_id == "activity:" <> id

    assert {:ok, _} = ActivityHandle.pause(handle, "ls22 pause", request_id: "pause-1")
    assert_receive {:rpc, :pause_activity_execution, pause, {:ok, _}}, 5_000
    assert pause.request_id == "pause-1"
    assert pause.resource_id == "activity:" <> id

    # The same request id again is the same request, not a second pause.
    assert {:ok, _} = ActivityHandle.pause(handle, "ls22 pause", request_id: "pause-1")

    assert {:ok, _} =
             ActivityHandle.unpause(handle, reason: "ls22 resume", request_id: "unpause-1")

    assert_receive {:rpc, :unpause_activity_execution, unpause, {:ok, _}}, 5_000
    assert unpause.request_id == "unpause-1"

    assert {:ok, _} =
             ActivityHandle.update_options(
               handle,
               %ActivityOptions{heartbeat_timeout: %Google.Protobuf.Duration{seconds: 90}},
               %Google.Protobuf.FieldMask{paths: ["heartbeat_timeout"]},
               request_id: "options-1"
             )

    assert_receive {:rpc, :update_activity_execution_options, options, {:ok, _}}, 5_000
    assert options.request_id == "options-1"

    assert {:ok, _} = ActivityHandle.reset(handle, reset_heartbeat: true, request_id: "reset-1")
    assert_receive {:rpc, :reset_activity_execution, reset, {:ok, _}}, 5_000
    assert reset.request_id == "reset-1"
    assert reset.reset_heartbeat

    assert {:ok, _} = ActivityHandle.terminate(handle, "ls22 done")
  end

  test "task completions and heartbeats carry the resource id of what they belong to", context do
    start_worker(context, workflows: [ParentWorkflow, ChildWorkflow], activities: [QuickActivity])
    id = "ls22-parent-#{System.unique_integer([:positive])}"

    {:ok, handle} =
      WorkflowClient.start(
        WorkflowClient.new(context.connection),
        ParentWorkflow,
        ["#{id}-child"],
        id: id,
        task_queue: context.task_queue
      )

    assert {:ok, {{:child, 1}, 2}} = WorkflowHandle.result(handle, timeout: 60_000)

    assert_receive {:rpc, :respond_workflow_task_completed,
                    %{resource_id: "workflow:" <> _} = task, {:ok, _}},
                   5_000

    assert task.resource_id in ["workflow:" <> id, "workflow:" <> id <> "-child"]

    # An Activity a Workflow scheduled is routed by its Workflow, not by its own id.
    assert_receive {:rpc, :record_activity_task_heartbeat, heartbeat, {:ok, _}}, 5_000
    assert heartbeat.resource_id == "workflow:" <> id
    assert_receive {:rpc, :respond_activity_task_completed, completed, {:ok, _}}, 5_000
    assert completed.resource_id == "workflow:" <> id
  end

  test "a Child Workflow started with a versioning override records it", context do
    start_worker(context, workflows: [ParentWorkflow, ChildWorkflow], activities: [QuickActivity])
    id = "ls22-override-#{System.unique_integer([:positive])}"

    {:ok, parent} =
      WorkflowClient.start(
        WorkflowClient.new(context.connection),
        ParentWorkflow,
        ["#{id}-child"],
        id: id,
        task_queue: context.task_queue
      )

    assert {:ok, {{:child, 1}, 2}} = WorkflowHandle.result(parent, timeout: 60_000)

    initiated =
      Enum.find_value(events(parent), fn
        %{attributes: {:start_child_workflow_execution_initiated_event_attributes, attrs}} ->
          attrs

        _ ->
          nil
      end)

    child = WorkflowHandle.new(context.connection, workflow_id: "#{id}-child")
    recorded = Map.get(initiated, :versioning_override) || started(child).versioning_override

    assert recorded, "the server kept no versioning override for the child"
    assert recorded.override == {:auto_upgrade, true}
  end

  test "a client start accepts each form of versioning override", context do
    start_worker(context, workflows: [ChildWorkflow])
    client = WorkflowClient.new(context.connection)

    {:ok, auto} =
      WorkflowClient.start(client, ChildWorkflow, [3],
        id: "ls22-auto-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        versioning_override: :auto_upgrade
      )

    assert started(auto).versioning_override.override == {:auto_upgrade, true}
    assert {:ok, {:child, 3}} = WorkflowHandle.result(auto, timeout: 60_000)

    # Pinned and one-time overrides name a Deployment Version, which has to exist: a versioned
    # Worker on its own Task Queue registers one, and then serves what is routed to it.
    name = "ls22-deployment-#{System.unique_integer([:positive])}"
    versioned_queue = "ls22-versioned-#{System.unique_integer([:positive])}"

    {:ok, versioned} =
      Temporal.Worker.start_link(
        id: "ls22-versioned-#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: versioned_queue,
        workflows: [ChildWorkflow],
        deployment_options: [
          deployment_name: name,
          build_id: "v1",
          use_worker_versioning: true,
          default_versioning_behavior: :pinned
        ]
      )

    on_exit(fn ->
      if Process.alive?(versioned), do: Temporal.Worker.shutdown(versioned, 5_000)
    end)

    deployments = Temporal.Client.Deployment.new(context.connection)

    assert Enum.any?(1..80, fn _attempt ->
             match?(
               {:ok, _},
               Temporal.Client.Deployment.describe_version(deployments, name, "v1")
             ) or
               (Process.sleep(250) && false)
           end),
           "the server never saw Deployment Version #{name}/v1"

    for form <- [:pinned, :one_time] do
      {:ok, handle} =
        WorkflowClient.start(client, ChildWorkflow, [4],
          id: "ls22-#{form}-#{System.unique_integer([:positive])}",
          task_queue: versioned_queue,
          versioning_override: {form, deployment_name: name, build_id: "v1"}
        )

      assert {^form, body} = started(handle).versioning_override.override
      recorded = Map.get(body, :version) || Map.get(body, :target_deployment_version)
      assert recorded.deployment_name == name
      assert recorded.build_id == "v1"

      # Routed to the Version the override names, and run there.
      assert {:ok, {:child, 4}} = WorkflowHandle.result(handle, timeout: 60_000)
    end
  end

  test "a Namespace is soft-deleted and restored", context do
    operator = Operator.new(context.connection)
    workflow = Temporal.Client.Service
    namespace = "ls22-ns-#{System.unique_integer([:positive])}"

    {:ok, _} =
      workflow.rpc(
        context.connection,
        :workflow,
        :register_namespace,
        %Temporal.Api.Workflowservice.V1.RegisterNamespaceRequest{
          namespace: namespace,
          workflow_execution_retention_period: %Google.Protobuf.Duration{seconds: 86_400}
        },
        []
      )

    request = %Temporal.Api.Operatorservice.V1.SoftDeleteNamespaceRequest{namespace: namespace}

    case Operator.soft_delete_namespace(operator, request) do
      {:ok, _response} ->
        IO.puts("\nLS-22: server soft-deleted the Namespace -- restoring it.")

        assert {:ok, _} =
                 Operator.restore_namespace(
                   operator,
                   %Temporal.Api.Operatorservice.V1.RestoreNamespaceRequest{namespace: namespace}
                 )

        assert {:ok, progress} =
                 Operator.describe_namespace_restore(
                   operator,
                   %Temporal.Api.Operatorservice.V1.DescribeNamespaceRestoreRequest{
                     namespace: namespace
                   }
                 )

        assert progress.state != :NAMESPACE_RESTORE_STATE_UNSPECIFIED

      {:error, reason} ->
        IO.puts(
          "\nLS-22: server does not implement Namespace soft delete (" <>
            "#{Exception.message(reason)}) -- deleting it outright instead."
        )

        assert Temporal.Client.Error.grpc_status(reason) == 12

        assert {:ok, _} =
                 Operator.delete_namespace(
                   operator,
                   %Temporal.Api.Operatorservice.V1.DeleteNamespaceRequest{namespace: namespace}
                 )
    end
  end
end
