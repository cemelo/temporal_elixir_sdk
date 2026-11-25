defmodule Temporal.Client.PublicApiTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{
    AsyncActivity,
    Batch,
    Connection,
    Operator,
    Schedule,
    ScheduleHandle,
    TaskQueue,
    Versioning,
    Workflow
  }

  defmodule NoWorkerDispatcher do
    @behaviour Temporal.Client.EagerDispatch

    @impl true
    def reserve(_namespace, _task_queue), do: :error
    @impl true
    def dispatch(_reservation, _task), do: :ok
    @impl true
    def release(_reservation), do: :ok
  end

  defmodule RecordingDispatcher do
    @behaviour Temporal.Client.EagerDispatch

    @impl true
    def reserve(namespace, task_queue) do
      send(self(), {:eager_reserved, namespace, task_queue})
      {:ok, :reservation}
    end

    @impl true
    def dispatch(_reservation, task) do
      send(self(), {:eager_dispatched, task})
      :ok
    end

    @impl true
    def release(_reservation) do
      send(self(), {:eager_released, :no_task})
      :ok
    end
  end

  defmodule OperationInterceptor do
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:start_workflow, :signal_workflow, :cancel_workflow]

    @impl true
    def intercept(:start_workflow, input, next, owner) do
      send(owner, {:stage, :start_workflow, input.workflow_type, input.args})
      next.(%{input | args: input.args ++ [:appended]})
    end

    def intercept(:signal_workflow, input, next, owner) do
      send(owner, {:stage, :signal_workflow, input.signal_name, input.args})
      next.(input)
    end

    def intercept(:cancel_workflow, input, next, owner) do
      send(owner, {:stage, :cancel_workflow, input.workflow_id})
      next.(input)
    end
  end

  defmodule CaptureInterceptor do
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.service, input.rpc, input.request})

      response =
        case input.rpc do
          :start_workflow_execution -> %{operation: input.rpc, run_id: "run-id"}
          _ -> %{operation: input.rpc}
        end

      {:ok, response}
    end
  end

  setup do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{CaptureInterceptor, self()}]
    }

    %{connection: connection}
  end

  test "operation stages see semantic input before conversion", context do
    owner = self()

    connection = %{
      context.connection
      | interceptors: [{OperationInterceptor, owner}] ++ context.connection.interceptors
    }

    client = Workflow.new(connection)

    assert {:ok, handle} =
             Workflow.start(client, "workflow", [:first],
               id: "workflow-id",
               task_queue: "task-queue"
             )

    assert_receive {:stage, :start_workflow, "workflow", [:first]}

    assert_receive {:rpc, :workflow, :start_workflow_execution, request}
    assert Connection.decode(connection, request.input) == [:first, :appended]

    assert {:ok, _} = Temporal.Client.WorkflowHandle.signal(handle, "go", [:payload])
    assert_receive {:stage, :signal_workflow, "go", [:payload]}

    assert {:ok, _} = Temporal.Client.WorkflowHandle.cancel(handle)
    assert_receive {:stage, :cancel_workflow, "workflow-id"}
  end

  test "Workflow drops an eager start request when no local Worker can serve it", context do
    client = Workflow.new(context.connection)

    assert {:ok, %Temporal.Client.WorkflowHandle{run_id: "run-id"}} =
             Workflow.start(client, "workflow", [],
               id: "workflow-id",
               task_queue: "task-queue",
               request_eager_execution: true,
               eager_dispatcher: NoWorkerDispatcher
             )

    assert_receive {:rpc, :workflow, :start_workflow_execution, request}
    refute request.request_eager_execution
  end

  test "Workflow requests an eager start and dispatches the returned task", context do
    client = Workflow.new(context.connection)

    assert {:ok, %Temporal.Client.WorkflowHandle{run_id: "run-id"}} =
             Workflow.start(client, "workflow", [],
               id: "workflow-id",
               task_queue: "task-queue",
               request_eager_execution: true,
               eager_dispatcher: RecordingDispatcher
             )

    assert_receive {:rpc, :workflow, :start_workflow_execution, request}
    assert request.request_eager_execution
    assert_receive {:eager_reserved, "default", "task-queue"}
    assert_receive {:eager_released, :no_task}
  end

  test "Workflow starts when eager execution is explicitly disabled", context do
    client = Workflow.new(context.connection)

    assert {:ok, %Temporal.Client.WorkflowHandle{run_id: "run-id"}} =
             Workflow.start(client, "workflow", [],
               id: "workflow-id",
               task_queue: "task-queue",
               request_id: "request-id",
               request_eager_execution: false
             )

    assert_receive {:rpc, :workflow, :start_workflow_execution, request}
    refute request.request_eager_execution
  end

  test "Workflow encodes start options and routes list, count, and raw RPC", context do
    client = Workflow.new(context.connection)
    search_key = Temporal.Common.SearchAttributes.key("CustomKeywordField", :keyword)

    assert {:ok, %Temporal.Client.WorkflowHandle{run_id: "run-id"}} =
             Workflow.start(client, "workflow-type", [42],
               id: "workflow-id",
               task_queue: "queue",
               request_id: "request-id",
               memo: %{phase: "test"},
               headers: %{trace: "header"},
               search_attributes: %{search_key => "value"},
               retry_policy: [maximum_attempts: 3],
               task_timeout: {7, :second}
             )

    assert_receive {:rpc, :workflow, :start_workflow_execution, start}
    assert start.workflow_type.name == "workflow-type"
    assert Connection.decode(context.connection, start.input) == [42]
    assert Connection.decode_one(context.connection, start.memo.fields["phase"]) == "test"
    assert Connection.decode_one(context.connection, start.header.fields["trace"]) == "header"
    assert start.search_attributes.indexed_fields["CustomKeywordField"]
    assert start.retry_policy.maximum_attempts == 3
    assert start.workflow_task_timeout.seconds == 7

    assert {:ok, _} = Workflow.list(client, "WorkflowType = 'workflow-type'", page_size: 9)
    assert_receive {:rpc, :workflow, :list_workflow_executions, list}
    assert list.query == "WorkflowType = 'workflow-type'"
    assert list.page_size == 9

    assert {:ok, _} = Workflow.count(client, "ExecutionStatus = 'Running'")
    assert_receive {:rpc, :workflow, :count_workflow_executions, count}
    assert count.query == "ExecutionStatus = 'Running'"

    request = %{namespace: "default"}

    assert {:ok, %{operation: :describe_workflow_execution}} =
             Workflow.rpc(client, :describe_workflow_execution, request)

    assert_receive {:rpc, :workflow, :describe_workflow_execution, ^request}
  end

  test "Schedule creates a handle and applies namespace, identity, and trigger options",
       context do
    client = Schedule.new(context.connection)
    schedule = %Temporal.Api.Schedule.V1.Schedule{}

    assert {:ok, %Temporal.Client.ScheduleHandle{schedule_id: "schedule-id"}} =
             Schedule.create(client, "schedule-id", schedule,
               namespace: "other-namespace",
               request_id: "request-id",
               trigger_immediately: true
             )

    assert_receive {:rpc, :workflow, :create_schedule, request}
    assert request.namespace == "other-namespace"
    assert request.schedule_id == "schedule-id"
    assert request.schedule == schedule
    assert request.identity == "client-id"
    assert request.request_id == "request-id"
    assert request.initial_patch.trigger_immediately
  end

  test "Schedule routes supplied patches, matching times, raw RPC, and handle lookup", context do
    client = Schedule.new(context.connection)
    patch = %Temporal.Api.Schedule.V1.SchedulePatch{pause: "initial pause"}

    assert {:ok, %ScheduleHandle{schedule_id: "schedule-id"}} =
             Schedule.create(client, "schedule-id", %Temporal.Api.Schedule.V1.Schedule{},
               initial_patch: patch
             )

    assert_receive {:rpc, :workflow, :create_schedule, create}
    assert create.initial_patch == patch

    assert %ScheduleHandle{schedule_id: "schedule-id"} =
             Schedule.get_handle(client, "schedule-id")

    request = %{schedule_id: "schedule-id"}

    assert {:ok, %{operation: :list_schedule_matching_times}} =
             Schedule.matching_times(client, request)

    assert_receive {:rpc, :workflow, :list_schedule_matching_times, ^request}

    assert {:ok, %{operation: :describe_schedule}} =
             Schedule.rpc(client, :describe_schedule, request)

    assert_receive {:rpc, :workflow, :describe_schedule, ^request}
  end

  test "Schedule handles route patches, updates, descriptions, and deletion", context do
    handle = ScheduleHandle.new(context.connection, "schedule-id")
    schedule = %Temporal.Api.Schedule.V1.Schedule{}
    backfill = %Temporal.Api.Schedule.V1.BackfillRequest{}

    assert {:ok, _} = ScheduleHandle.describe(handle)
    assert_receive {:rpc, :workflow, :describe_schedule, %{schedule_id: "schedule-id"}}

    assert {:ok, _} = ScheduleHandle.pause(handle, "pause-note")
    assert_receive {:rpc, :workflow, :patch_schedule, %{patch: %{pause: "pause-note"}}}

    assert {:ok, _} = ScheduleHandle.unpause(handle, "unpause-note")
    assert_receive {:rpc, :workflow, :patch_schedule, %{patch: %{unpause: "unpause-note"}}}

    assert {:ok, _} =
             ScheduleHandle.trigger(handle,
               overlap_policy: :SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
             )

    assert_receive {:rpc, :workflow, :patch_schedule, %{patch: %{trigger_immediately: trigger}}}

    assert trigger.overlap_policy == :SCHEDULE_OVERLAP_POLICY_ALLOW_ALL

    assert {:ok, _} = ScheduleHandle.backfill(handle, backfill)
    assert_receive {:rpc, :workflow, :patch_schedule, %{patch: %{backfill_request: [^backfill]}}}

    assert {:ok, _} = ScheduleHandle.update(handle, schedule, request_id: "update-id")
    assert_receive {:rpc, :workflow, :update_schedule, update}
    assert update.schedule == schedule
    assert update.request_id == "update-id"

    assert {:ok, _} = ScheduleHandle.delete(handle)
    assert_receive {:rpc, :workflow, :delete_schedule, delete}
    assert delete.schedule_id == "schedule-id"
    assert delete.identity == "client-id"
  end

  test "Task Queue convenience API constructs the expected typed request", context do
    client = TaskQueue.new(context.connection)

    assert {:ok, %{operation: :describe_task_queue}} =
             TaskQueue.describe(client, "queue",
               type: :TASK_QUEUE_TYPE_ACTIVITY,
               include_status: false,
               report_task_reachability: true
             )

    assert_receive {:rpc, :workflow, :describe_task_queue, request}
    assert request.namespace == "default"
    assert request.task_queue.name == "queue"
    assert request.task_queue.kind == :TASK_QUEUE_KIND_NORMAL
    assert request.task_queue_type == :TASK_QUEUE_TYPE_ACTIVITY
    refute request.include_task_queue_status
    assert request.report_task_reachability
  end

  test "Task Queue routes partition, configuration, and Worker operations", context do
    client = TaskQueue.new(context.connection)

    assert {:ok, _} = TaskQueue.list_partitions(client, "queue", namespace: "other")
    assert_receive {:rpc, :workflow, :list_task_queue_partitions, partitions}
    assert partitions.namespace == "other"
    assert partitions.task_queue.name == "queue"

    request = %{task_queue: "queue"}

    for {operation, function} <- [
          update_task_queue_config: :update_config,
          fetch_worker_config: :fetch_worker_config,
          update_worker_config: :update_worker_config,
          list_workers: :list_workers,
          describe_worker: :describe_worker
        ] do
      assert {:ok, %{operation: ^operation}} = apply(TaskQueue, function, [client, request])
      assert_receive {:rpc, :workflow, ^operation, ^request}
    end
  end

  test "Async Activity token and by-ID APIs encode values and route every operation", context do
    client = AsyncActivity.new(context.connection)

    assert {:ok, _} = AsyncActivity.complete(client, "token", {:ok, 42})
    assert_receive {:rpc, :workflow, :respond_activity_task_completed, complete}
    assert complete.task_token == "token"
    assert Connection.decode(context.connection, complete.result) == [ok: 42]

    assert {:ok, _} = AsyncActivity.heartbeat(client, "token", [:token_progress])
    assert_receive {:rpc, :workflow, :record_activity_task_heartbeat, token_heartbeat}
    assert Connection.decode(context.connection, token_heartbeat.details) == [:token_progress]

    assert {:ok, _} =
             AsyncActivity.heartbeat_by_id(client, "activity", [:progress],
               workflow_id: "workflow"
             )

    assert_receive {:rpc, :workflow, :record_activity_task_heartbeat_by_id, heartbeat}
    assert heartbeat.workflow_id == "workflow"
    assert heartbeat.activity_id == "activity"
    assert Connection.decode(context.connection, heartbeat.details) == [:progress]

    assert {:ok, _} = AsyncActivity.fail(client, "token", "failure")
    assert_receive {:rpc, :workflow, :respond_activity_task_failed, failed}
    assert failed.failure.message =~ "failure"

    assert {:ok, _} =
             AsyncActivity.fail_by_id(client, "activity", "failure", workflow_id: "workflow")

    assert_receive {:rpc, :workflow, :respond_activity_task_failed_by_id, failed_by_id}
    assert failed_by_id.activity_id == "activity"

    assert {:ok, _} = AsyncActivity.cancel(client, "token", [:cancelled])
    assert_receive {:rpc, :workflow, :respond_activity_task_canceled, token_cancelled}
    assert Connection.decode(context.connection, token_cancelled.details) == [:cancelled]

    assert {:ok, _} =
             AsyncActivity.cancel_by_id(client, "activity", [:cancelled], workflow_id: "workflow")

    assert_receive {:rpc, :workflow, :respond_activity_task_canceled_by_id, cancelled}
    assert Connection.decode(context.connection, cancelled.details) == [:cancelled]
  end

  test "Async Activity completions encode list results as one payload", context do
    client = AsyncActivity.new(context.connection)

    for result <- [[], ["first", "second"]] do
      assert {:ok, _} = AsyncActivity.complete(client, "token", result)
      assert_receive {:rpc, :workflow, :respond_activity_task_completed, complete}
      assert_single_result(context.connection, complete.result, result)

      assert {:ok, _} =
               AsyncActivity.complete_by_id(client, "activity", result, workflow_id: "workflow")

      assert_receive {:rpc, :workflow, :respond_activity_task_completed_by_id, complete_by_id}
      assert_single_result(context.connection, complete_by_id.result, result)
    end
  end

  test "Batch forwards all supported operations", context do
    client = Batch.new(context.connection)
    request = %{job_id: "batch-id"}

    for {operation, function} <- [
          start_batch_operation: :start,
          stop_batch_operation: :stop,
          describe_batch_operation: :describe,
          list_batch_operations: :list
        ] do
      assert {:ok, %{operation: ^operation}} = apply(Batch, function, [client, request])
      assert_receive {:rpc, :workflow, ^operation, ^request}
    end
  end

  test "Operator routes every administrative request to OperatorService", context do
    client = Operator.new(context.connection)
    request = %{namespace: "default"}

    for {operation, function} <- [
          add_search_attributes: :add_search_attributes,
          remove_search_attributes: :remove_search_attributes,
          list_search_attributes: :list_search_attributes,
          create_nexus_endpoint: :create_nexus_endpoint,
          update_nexus_endpoint: :update_nexus_endpoint,
          delete_nexus_endpoint: :delete_nexus_endpoint,
          list_nexus_endpoints: :list_nexus_endpoints,
          soft_delete_namespace: :soft_delete_namespace,
          restore_namespace: :restore_namespace,
          describe_namespace_restore: :describe_namespace_restore,
          delete_namespace: :delete_namespace
        ] do
      assert {:ok, %{operation: ^operation}} = apply(Operator, function, [client, request])
      assert_receive {:rpc, :operator, ^operation, ^request}
    end
  end

  test "Versioning exposes and restricts its raw operation surface", context do
    assert :get_worker_versioning_rules in Versioning.operations()
    assert :create_worker_deployment_version in Versioning.operations()

    request = %{task_queue: "queue"}

    assert {:ok, %{operation: :get_worker_versioning_rules}} =
             Versioning.rpc(context.connection, :get_worker_versioning_rules, request)

    assert_receive {:rpc, :workflow, :get_worker_versioning_rules, ^request}
  end

  defp assert_single_result(connection, payloads, expected) do
    assert length(payloads.payloads) == 1
    assert Connection.decode(connection, payloads) == [expected]
  end
end
