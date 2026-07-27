defmodule Temporal.LocalWorkflowTest do
  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}

  alias Temporal.Api.Schedule.V1.{
    IntervalSpec,
    Schedule,
    ScheduleAction,
    ScheduleSpec,
    ScheduleState
  }

  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflow.V1.NewWorkflowExecutionInfo
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Common.Duration

  @moduletag :integration
  @moduletag timeout: 120_000

  defmodule EchoActivity do
    use Temporal.Activity, name: "echo"
    def execute([value]), do: String.upcase(value)
  end

  defmodule EchoWorkflow do
    use Temporal.Workflow, name: "echo-workflow"

    def execute([value]) do
      Temporal.Workflow.execute_activity(EchoActivity, [value],
        start_to_close_timeout: {10, :second}
      )
    end
  end

  defmodule ImmediateWorkflow do
    use Temporal.Workflow, name: "immediate-workflow"

    def execute([value]), do: "immediate:#{value}"
  end

  defmodule EagerActivityWorkflow do
    use Temporal.Workflow, name: "eager-activity-workflow"

    def execute([value]) do
      Temporal.Workflow.execute_activity(EchoActivity, [value],
        eager: true,
        start_to_close_timeout: {10, :second}
      )
    end
  end

  defmodule FlakyLocalActivity do
    use Temporal.Activity, name: "flaky-local"

    def execute([value]) do
      attempt = Temporal.Workflow.LocalActivity.Context.attempt()

      if attempt < 3,
        do: raise(%Temporal.Failure.ApplicationError{message: "attempt #{attempt}"}),
        else: "local:#{value}:#{attempt}"
    end
  end

  defmodule LocalActivityWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([value]) do
      first =
        Temporal.Workflow.execute_local_activity(EchoActivity, [value],
          start_to_close_timeout: {5, :second}
        )

      retried =
        Temporal.Workflow.execute_local_activity(FlakyLocalActivity, [value],
          start_to_close_timeout: {5, :second},
          retry_policy: %{initial_interval: 10, maximum_interval: 20}
        )

      # A durable timer forces a second Workflow Task, so the markers above must replay from
      # history rather than re-executing.
      Temporal.Workflow.sleep(100)

      "#{first}|#{retried}"
    end
  end

  defmodule AsyncCompletionActivity do
    use Temporal.Activity, name: "async-completion"

    def execute([owner]) do
      send(owner, {:async_activity_token, Temporal.Activity.info().task.task_token})
      Temporal.Activity.do_not_complete_on_return()
    end
  end

  defmodule AsyncCompletionWorkflow do
    use Temporal.Workflow, name: "async-completion-workflow"

    def execute([owner]) do
      Temporal.Workflow.execute_activity(AsyncCompletionActivity, [owner],
        start_to_close_timeout: {30, :second}
      )
    end
  end

  defmodule EchoNexusService do
    use Temporal.Nexus, service: "echo-service"

    def execute("echo", input, context) do
      {:ok, "#{context.endpoint}:#{input}"}
    end
  end

  defmodule NexusWorkflow do
    use Temporal.Workflow, name: "nexus-workflow"

    def execute([endpoint, value]) do
      endpoint
      |> Temporal.Workflow.start_nexus("echo-service", "echo", value,
        schedule_to_close_timeout: {30, :second}
      )
      |> Temporal.Workflow.await()
    end
  end

  defmodule UpdateWorkflow do
    use Temporal.Workflow, name: "update-workflow"

    def execute(_args) do
      Temporal.Workflow.put_state(0)

      Temporal.Workflow.set_update_handler(
        "add",
        fn [value] -> Temporal.Workflow.update_state(&(&1 + value)) end,
        validator: fn [value] -> value > 0 end
      )

      Temporal.Workflow.set_update_handler("invalid-command", fn -> :unexpected end,
        validator: fn -> Temporal.Workflow.start_timer({1, :second}) end
      )

      Temporal.Workflow.set_query_handler("value", fn -> Temporal.Workflow.get_state() end)
      Temporal.Workflow.set_query_handler("mutate", fn -> Temporal.Workflow.put_state(99) end)
      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() > 0 end)
      Temporal.Workflow.get_state()
    end
  end

  defmodule ContinueAsNewWorkflow do
    use Temporal.Workflow, name: "continue-as-new-workflow"

    def execute([remaining, value]) when remaining > 0 do
      Temporal.Workflow.continue_as_new([remaining - 1, value])
    end

    def execute([0, value]), do: "continued:#{value}"
  end

  defmodule ChildWorkflow do
    use Temporal.Workflow, name: "child-workflow"

    def execute([value]) do
      Temporal.Workflow.sleep(10)
      "child:#{value}"
    end
  end

  defmodule ParentWorkflow do
    use Temporal.Workflow, name: "parent-workflow"

    def execute([value]) do
      Temporal.Workflow.sleep(50)

      Temporal.Workflow.execute_child(ChildWorkflow, [value],
        id: "child-1",
        task_queue: Temporal.Workflow.info().task_queue
      )
    end
  end

  defmodule SignalWorkflow do
    use Temporal.Workflow, name: "signal-workflow"

    def execute(_args) do
      Temporal.Workflow.put_state("waiting")

      Temporal.Workflow.set_signal_handler("finish", fn [value] ->
        Temporal.Workflow.put_state(value)
      end)

      Temporal.Workflow.set_query_handler("state", fn -> Temporal.Workflow.get_state() end)
      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() != "waiting" end)
      Temporal.Workflow.get_state()
    end
  end

  defmodule CancellableWorkflow do
    use Temporal.Workflow, name: "cancellable-workflow"
    def execute(_args), do: Temporal.Workflow.sleep({1, :hour})
  end

  defmodule CancellableChildWorkflow do
    use Temporal.Workflow, name: "cancellable-child-workflow"

    def execute(_args) do
      Temporal.Workflow.set_query_handler("status", fn -> "running" end)
      Temporal.Workflow.sleep({1, :hour})
    end
  end

  defmodule CancellableParentWorkflow do
    use Temporal.Workflow, name: "cancellable-parent-workflow"

    def execute([child_id]) do
      Temporal.Workflow.execute_child(CancellableChildWorkflow, [],
        id: child_id,
        task_queue: Temporal.Workflow.info().task_queue
      )
    end
  end

  setup do
    {:ok, environment} = Temporal.Testing.TestWorkflowEnvironment.create_local()
    task_queue = "elixir-local-#{System.unique_integer([:positive])}"
    worker_id = "worker-#{System.unique_integer([:positive])}"
    sticky_task_queue = "#{task_queue}/sticky"
    worker_connection = %{environment.client.connection | long_poll_timeout: 5_000}

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: worker_id,
        connection: worker_connection,
        task_queue: task_queue,
        workflows: [
          EchoWorkflow,
          AsyncCompletionWorkflow,
          NexusWorkflow,
          UpdateWorkflow,
          ContinueAsNewWorkflow,
          ChildWorkflow,
          ParentWorkflow,
          LocalActivityWorkflow,
          EagerActivityWorkflow,
          SignalWorkflow,
          CancellableWorkflow,
          CancellableChildWorkflow,
          CancellableParentWorkflow
        ],
        activities: [EchoActivity, AsyncCompletionActivity],
        nexus: [EchoNexusService],
        max_cached_workflows: 1,
        sticky_task_queue: sticky_task_queue,
        sticky_queue_schedule_to_start_timeout: {1, :second},
        workflow_pollers: 1,
        activity_pollers: 1,
        nexus_pollers: 1
      )

    on_exit(fn ->
      Temporal.Testing.TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      if Process.alive?(worker), do: Temporal.Worker.shutdown(worker)
    end)

    %{
      environment: environment,
      task_queue: task_queue,
      worker: worker,
      worker_id: worker_id,
      worker_connection: worker_connection,
      sticky_task_queue: sticky_task_queue
    }
  end

  test "propagates cancellation through the root cancellation scope", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, CancellableWorkflow, [],
               id: "cancel-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, _} = Temporal.Client.WorkflowHandle.cancel(handle)

    assert {:error, %Temporal.Failure.WorkflowFailedError{status: :cancelled}} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  # `request_eager_execution` is request-only: the server never persists it, so history cannot
  # prove eager dispatch happened. Disabling the poller that would otherwise deliver the task does:
  # if the Workflow still completes, the only path left was the eager hand-off.
  test "runs the first Workflow Task eagerly with no Workflow poller", context do
    task_queue = "eager-wf-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "eager-wf-worker-#{System.unique_integer([:positive])}",
        connection: %{context.environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [ImmediateWorkflow],
        workflow_pollers: 0,
        sticky_workflow_pollers: 0
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker) end)

    workflow_client = Temporal.Client.workflow(context.environment.client)

    # ImmediateWorkflow finishes inside its first Workflow Task, which is the only one the eager
    # hand-off can deliver.
    assert {:ok, "immediate:eager"} =
             workflow_client
             |> Temporal.Client.Workflow.start(ImmediateWorkflow, ["eager"],
               id: "eager-wf-#{System.unique_integer([:positive])}",
               task_queue: task_queue,
               request_eager_execution: true
             )
             |> then(fn {:ok, handle} ->
               Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
             end)
  end

  test "runs an eagerly scheduled Activity with no Activity poller" do
    # Eager Activity dispatch is off by default in the server; the Workflow would otherwise wait
    # for an Activity poller that this Worker does not run.
    {:ok, environment} =
      Temporal.Testing.TestWorkflowEnvironment.create_local(
        extra_args: ["--dynamic-config-value", "system.enableActivityEagerExecution=true"]
      )

    on_exit(fn -> Temporal.Testing.TestWorkflowEnvironment.teardown(environment) end)

    task_queue = "eager-act-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "eager-act-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [EagerActivityWorkflow],
        activities: [EchoActivity],
        activity_pollers: 0
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker) end)

    workflow_client = Temporal.Client.workflow(environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, EagerActivityWorkflow, ["eager"],
               id: "eager-act-#{System.unique_integer([:positive])}",
               task_queue: task_queue
             )

    assert {:ok, "EAGER"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "runs local Activities, retries them, and replays their markers", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, LocalActivityWorkflow, ["v"],
               id: "local-activity-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "V|local:v:3"} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)

    {:ok, events} = Temporal.Client.WorkflowHandle.fetch_history(handle)

    markers =
      for %{attributes: {:marker_recorded_event_attributes, attrs}} <- events,
          do: attrs.marker_name

    assert markers == ["LocalActivity", "LocalActivity"]
  end

  test "waits for Child Workflow cancellation before cancelling its parent", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)
    child_id = "cancel-child-#{System.unique_integer([:positive])}"

    assert {:ok, parent} =
             Temporal.Client.Workflow.start(
               workflow_client,
               CancellableParentWorkflow,
               [child_id],
               id: "cancel-parent-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    child = Temporal.Client.Workflow.get_handle(workflow_client, child_id)
    assert {:ok, "running"} = await_workflow_query(child, "status", 50)
    assert {:ok, _} = Temporal.Client.WorkflowHandle.cancel(parent)

    assert {:error, %Temporal.Failure.WorkflowFailedError{status: :cancelled}} =
             Temporal.Client.WorkflowHandle.result(parent, timeout: 30_000)

    assert {:error, %Temporal.Failure.WorkflowFailedError{status: :cancelled}} =
             Temporal.Client.WorkflowHandle.result(child, timeout: 30_000)
  end

  test "completes an Activity asynchronously by task token", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, AsyncCompletionWorkflow, [self()],
               id: "async-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert_receive {:async_activity_token, task_token}, 10_000

    completion_client = Temporal.Client.activity_completion(context.environment.client)

    assert {:ok, _response} =
             Temporal.Client.AsyncActivity.complete(completion_client, task_token, "done")

    assert {:ok, "done"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "heartbeats and cooperatively cancels an asynchronously completed Activity", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, AsyncCompletionWorkflow, [self()],
               id: "async-cancel-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert_receive {:async_activity_token, task_token}, 10_000
    completion_client = Temporal.Client.activity_completion(context.environment.client)

    assert {:ok, %{cancel_requested: false}} =
             Temporal.Client.AsyncActivity.heartbeat(completion_client, task_token, progress: 1)

    assert {:ok, _} = Temporal.Client.WorkflowHandle.cancel(handle)
    assert :ok = await_activity_cancellation(completion_client, task_token, 50)

    assert {:ok, _} =
             Temporal.Client.AsyncActivity.cancel(completion_client, task_token, ["cancelled"])

    assert {:error, %Temporal.Failure.WorkflowFailedError{status: :cancelled}} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "executes standalone Activities", context do
    activity_client = Temporal.Client.activity(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Activity.start(activity_client, EchoActivity, ["standalone"],
               id: "activity-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "STANDALONE"} = Temporal.Client.ActivityHandle.result(handle, timeout: 30_000)
  end

  test "falls back to full history after sticky cache eviction", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)
    owner = self()
    handler_id = {__MODULE__, make_ref()}

    :ok =
      :telemetry.attach(
        handler_id,
        [:temporal, :client, :rpc, :start],
        &__MODULE__.handle_history_rpc/4,
        owner
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, ParentWorkflow, ["ok"],
               id: "parent-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "child:ok"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
    assert_receive :full_history_fetched
  end

  test "recovers a sticky Workflow after its Worker restarts", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, SignalWorkflow, [],
               id: "restart-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "waiting"} = Temporal.Client.WorkflowHandle.query(handle, "state")
    shutdown_started_at = System.monotonic_time(:millisecond)
    assert :ok = Temporal.Worker.shutdown(context.worker)
    shutdown_elapsed = System.monotonic_time(:millisecond) - shutdown_started_at
    assert shutdown_elapsed < 2_000

    assert {:ok, replacement} =
             Temporal.Worker.start_link(
               id: context.worker_id,
               connection: context.worker_connection,
               task_queue: context.task_queue,
               sticky_task_queue: context.sticky_task_queue,
               workflows: [SignalWorkflow],
               workflow_pollers: 1,
               activity_pollers: 0,
               nexus_pollers: 0
             )

    on_exit(fn ->
      if Process.alive?(replacement), do: Temporal.Worker.shutdown(replacement)
    end)

    assert {:ok, _} = Temporal.Client.WorkflowHandle.signal(handle, "finish", ["recovered"])
    assert {:ok, "recovered"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "delivers Signals and serves Queries", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, SignalWorkflow, [],
               id: "signal-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "waiting"} = Temporal.Client.WorkflowHandle.query(handle, "state")
    assert {:ok, _} = Temporal.Client.WorkflowHandle.signal(handle, "finish", ["done"])
    assert {:ok, "done"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "handles Workflow Updates and Queries", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, UpdateWorkflow, [],
               id: "update-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:error, _reason} = Temporal.Client.WorkflowHandle.query(handle, "mutate")
    assert {:ok, 0} = Temporal.Client.WorkflowHandle.query(handle, "value")

    assert {:error, _reason} =
             Temporal.Client.WorkflowHandle.execute_update(handle, "add", [-1], timeout: 30_000)

    assert {:error, _reason} =
             Temporal.Client.WorkflowHandle.execute_update(handle, "invalid-command", [],
               timeout: 30_000
             )

    assert {:ok, 0} = Temporal.Client.WorkflowHandle.query(handle, "value")

    assert {:ok, 5} =
             Temporal.Client.WorkflowHandle.execute_update(handle, "add", [5], timeout: 30_000)

    assert {:ok, 5} = Temporal.Client.WorkflowHandle.query(handle, "value")
    assert {:ok, 5} = Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "follows a continue-as-new chain across sticky run cache entries", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, ContinueAsNewWorkflow, [2, "value"],
               id: "continue-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "continued:value"} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)

    assert {:ok, history} = Temporal.Client.WorkflowHandle.fetch_history(handle)

    assert Enum.any?(history, fn event ->
             match?(
               %{attributes: {:workflow_execution_continued_as_new_event_attributes, _}},
               event
             )
           end)
  end

  test "creates, describes, patches, lists, counts, and deletes a Schedule", context do
    client = Temporal.Client.schedule(context.environment.client)
    schedule_id = "schedule-#{System.unique_integer([:positive])}"

    start_workflow = %NewWorkflowExecutionInfo{
      workflow_id: "scheduled-workflow-#{System.unique_integer([:positive])}",
      workflow_type: %WorkflowType{name: EchoWorkflow.__temporal_workflow_type__()},
      task_queue: %TaskQueue{name: context.task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      input:
        Temporal.Client.Connection.encode(context.environment.client.connection, ["scheduled"]),
      workflow_task_timeout: Duration.to_proto({10, :second})
    }

    schedule = %Schedule{
      spec: %ScheduleSpec{interval: [%IntervalSpec{interval: Duration.to_proto({1, :hour})}]},
      action: %ScheduleAction{action: {:start_workflow, start_workflow}},
      state: %ScheduleState{paused: true, notes: "integration test"}
    }

    assert {:ok, handle} = Temporal.Client.Schedule.create(client, schedule_id, schedule)
    assert {:ok, described} = Temporal.Client.ScheduleHandle.describe(handle)
    assert described.schedule.state.paused
    assert {:ok, _} = Temporal.Client.ScheduleHandle.pause(handle, "paused")
    assert {:ok, _} = Temporal.Client.ScheduleHandle.trigger(handle)
    assert {:ok, execution} = await_schedule_action(handle, 50)

    triggered_handle =
      context.environment.client
      |> Temporal.Client.workflow()
      |> Temporal.Client.Workflow.get_handle(execution.workflow_id, execution.run_id)

    assert {:ok, "SCHEDULED"} =
             Temporal.Client.WorkflowHandle.result(triggered_handle, timeout: 30_000)

    assert {:ok, _} = Temporal.Client.ScheduleHandle.unpause(handle, "unpaused")

    updated = %{schedule | state: %ScheduleState{paused: true, notes: "updated"}}
    assert {:ok, _} = Temporal.Client.ScheduleHandle.update(handle, updated)

    assert {:ok, %{schedule: %{state: %{paused: true, note: "updated"}}}} =
             Temporal.Client.ScheduleHandle.describe(handle)

    assert {:ok, listed} =
             Temporal.Client.Schedule.list(client, query: "ScheduleId = '#{schedule_id}'")

    assert Enum.any?(listed.schedules, &(&1.schedule_id == schedule_id))

    assert {:ok, counted} =
             Temporal.Client.Schedule.count(client, query: "ScheduleId = '#{schedule_id}'")

    assert counted.count >= 1

    assert {:error, %Temporal.Client.Error.ScheduleAlreadyRunningError{}} =
             Temporal.Client.Schedule.create(client, schedule_id, schedule)

    assert {:ok, _} = Temporal.Client.ScheduleHandle.delete(handle)
  end

  test "creates and updates a Schedule from idiomatic options", context do
    client = Temporal.Client.schedule(context.environment.client)
    schedule_id = "idiomatic-schedule-#{System.unique_integer([:positive])}"

    assert {:ok, handle} =
             Temporal.Client.Schedule.create(client, schedule_id,
               spec: [
                 intervals: [{1, :hour}],
                 timezone: "Europe/Lisbon",
                 jitter: {30, :second}
               ],
               action: [
                 workflow: EchoWorkflow,
                 args: ["scheduled"],
                 task_queue: context.task_queue,
                 task_timeout: {10, :second}
               ],
               policies: [overlap_policy: :SCHEDULE_OVERLAP_POLICY_SKIP],
               state: [paused: true, note: "idiomatic"]
             )

    assert {:ok, described} = Temporal.Client.ScheduleHandle.describe(handle)
    assert described.schedule.spec.timezone == "Europe/Lisbon"
    assert described.schedule.spec.jitter == 30_000
    assert described.schedule.policies.overlap_policy == :SCHEDULE_OVERLAP_POLICY_SKIP
    assert described.schedule.state.paused
    assert described.schedule.state.note == "idiomatic"

    # Read-modify-write against plain data, using the describe conflict token.
    assert {:ok, _} =
             Temporal.Client.ScheduleHandle.update(handle, fn %{schedule: schedule} ->
               schedule
               |> put_in([:state, :note], "rewritten")
               |> put_in([:spec, :timezone], "UTC")
             end)

    assert {:ok, reread} = Temporal.Client.ScheduleHandle.describe(handle)
    assert reread.schedule.state.note == "rewritten"
    assert reread.schedule.spec.timezone == "UTC"
    # The action survived a round trip through plain data.
    assert {:start_workflow, info} = reread.schedule.action.action
    assert info.task_queue.name == context.task_queue

    assert {:ok, :no_update} =
             Temporal.Client.ScheduleHandle.update(handle, fn _ -> :no_update end)

    ids =
      client
      |> Temporal.Client.Schedule.stream(query: "ScheduleId = '#{schedule_id}'", page_size: 1)
      |> Enum.map(& &1.schedule_id)

    assert ids == [schedule_id]

    assert {:ok, _} = Temporal.Client.ScheduleHandle.delete(handle)
  end

  test "administers a Nexus Endpoint and runs a synchronous operation through it", context do
    operator = Temporal.Client.operator(context.environment.client)
    endpoint_name = "elixir-nexus-#{System.unique_integer([:positive])}"

    assert {:ok, endpoint} =
             Temporal.Nexus.Endpoint.create(operator, endpoint_name,
               worker: [namespace: "default", task_queue: context.task_queue],
               description: "integration endpoint"
             )

    on_exit(fn -> Temporal.Nexus.Endpoint.delete(operator, endpoint.id) end)

    assert {:ok, fetched} = Temporal.Nexus.Endpoint.get(operator, endpoint.id)
    assert fetched.spec.name == endpoint_name
    assert {:worker, worker} = fetched.spec.target.variant
    assert worker.task_queue == context.task_queue

    assert %{id: id} = Temporal.Nexus.Endpoint.find_by_name(operator, endpoint_name)
    assert id == endpoint.id

    # An optimistic update carries the version that was read.
    assert {:ok, updated} =
             Temporal.Nexus.Endpoint.update(operator, endpoint.id, fn current ->
               assert current.version == endpoint.version
               [worker: [namespace: "default", task_queue: context.task_queue]]
             end)

    assert updated.version > endpoint.version

    assert {:ok, :no_update} =
             Temporal.Nexus.Endpoint.update(operator, endpoint.id, fn _ -> :no_update end)

    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(
               workflow_client,
               NexusWorkflow,
               [endpoint_name, "value"],
               id: "nexus-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    expected_result = "#{endpoint_name}:value"

    assert {:ok, ^expected_result} =
             Temporal.Client.WorkflowHandle.result(handle, timeout: 30_000)
  end

  test "rejects a Nexus Endpoint update whose version is stale", context do
    operator = Temporal.Client.operator(context.environment.client)
    endpoint_name = "elixir-nexus-stale-#{System.unique_integer([:positive])}"

    assert {:ok, endpoint} =
             Temporal.Nexus.Endpoint.create(operator, endpoint_name,
               worker: [namespace: "default", task_queue: context.task_queue]
             )

    on_exit(fn -> Temporal.Nexus.Endpoint.delete(operator, endpoint.id) end)

    # Move the Endpoint forward, then write again with the now-stale version.
    assert {:ok, _} =
             Temporal.Nexus.Endpoint.update(operator, endpoint.id,
               worker: [namespace: "default", task_queue: "#{context.task_queue}-v2"]
             )

    request = %Temporal.Api.Operatorservice.V1.UpdateNexusEndpointRequest{
      id: endpoint.id,
      version: endpoint.version,
      spec: endpoint.spec
    }

    assert {:error, error} = Temporal.Client.Operator.update_nexus_endpoint(operator, request)
    assert is_integer(Temporal.Client.Error.grpc_status(error))
  end

  test "lists and describes Worker Deployments through the high-level client", context do
    deployment = Temporal.Client.deployment(context.environment.client)

    # A fresh namespace has no Deployments; the stream must terminate rather than loop.
    assert deployment |> Temporal.Client.Deployment.stream(page_size: 1) |> Enum.to_list() == []

    # Describing an absent Deployment is an ordinary error, not a crash.
    assert {:error, error} =
             Temporal.Client.Deployment.describe(
               deployment,
               "absent-#{System.unique_integer([:positive])}"
             )

    assert Temporal.Client.Error.grpc_status(error) == 5

    # `get_worker_task_reachability` belongs to the deprecated rules-based versioning API, which
    # Temporal disables per namespace by default. Either outcome proves the request is well-formed
    # and reached the server.
    case Temporal.Client.Deployment.task_reachability(deployment, ["build-1"],
           task_queues: [context.task_queue]
         ) do
      {:ok, reachability} ->
        assert is_map(reachability)

      {:error, error} ->
        assert Exception.message(error) =~ "Worker versioning"
    end
  end

  test "calls Task Queue, batch, versioning, and Operator read APIs", context do
    client = context.environment.client

    assert {:ok, described} =
             client
             |> Temporal.Client.task_queue()
             |> Temporal.Client.TaskQueue.describe(context.task_queue)

    assert described.task_queue_status || described.pollers != []

    batch_request = %WS.ListBatchOperationsRequest{namespace: "default", page_size: 10}

    assert {:ok, _} =
             client |> Temporal.Client.batch() |> Temporal.Client.Batch.list(batch_request)

    versioning_request = %WS.ListWorkerDeploymentsRequest{
      namespace: "default",
      page_size: 10
    }

    assert {:ok, _} =
             Temporal.Client.Versioning.rpc(
               client.connection,
               :list_worker_deployments,
               versioning_request
             )

    operator_request = %Temporal.Api.Operatorservice.V1.ListSearchAttributesRequest{
      namespace: "default"
    }

    assert {:ok, _} =
             client
             |> Temporal.Client.operator()
             |> Temporal.Client.Operator.list_search_attributes(operator_request)
  end

  defp await_workflow_query(_handle, _query, 0), do: {:error, :query_timeout}

  defp await_workflow_query(handle, query, attempts) do
    case Temporal.Client.WorkflowHandle.query(handle, query) do
      {:ok, _result} = success ->
        success

      {:error, error} ->
        if Temporal.Client.Error.grpc_status(error) == 5 do
          Process.sleep(100)
          await_workflow_query(handle, query, attempts - 1)
        else
          {:error, error}
        end
    end
  end

  defp await_schedule_action(_handle, 0), do: {:error, :schedule_action_timeout}

  defp await_schedule_action(handle, attempts) do
    with {:ok, %{info: info}} when not is_nil(info) <-
           Temporal.Client.ScheduleHandle.describe(handle),
         %WorkflowExecution{} = execution <-
           info.recent_actions
           |> Enum.find_value(& &1.start_workflow_result) do
      {:ok, execution}
    else
      _other ->
        Process.sleep(100)
        await_schedule_action(handle, attempts - 1)
    end
  end

  defp await_activity_cancellation(_client, _task_token, 0),
    do: flunk("Activity cancellation was not requested")

  defp await_activity_cancellation(client, task_token, attempts) do
    case Temporal.Client.AsyncActivity.heartbeat(client, task_token, progress: attempts) do
      {:ok, %{cancel_requested: true}} ->
        :ok

      {:ok, %{cancel_requested: false}} ->
        Process.sleep(100)
        await_activity_cancellation(client, task_token, attempts - 1)

      {:error, reason} ->
        flunk("Activity heartbeat failed: #{inspect(reason)}")
    end
  end

  def handle_history_rpc(_event, _measurements, metadata, owner) do
    if metadata.rpc == :get_workflow_execution_history,
      do: send(owner, :full_history_fetched)
  end

  test "executes against an ephemeral Temporal CLI development server", context do
    workflow_client = Temporal.Client.workflow(context.environment.client)

    assert {:ok, handle} =
             Temporal.Client.Workflow.start(workflow_client, EchoWorkflow, ["native elixir"],
               id: "echo-#{System.unique_integer([:positive])}",
               task_queue: context.task_queue
             )

    assert {:ok, "NATIVE ELIXIR"} = Temporal.Client.WorkflowHandle.result(handle, timeout: 60_000)
  end
end
