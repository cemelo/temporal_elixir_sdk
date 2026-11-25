defmodule Temporal.LiveServer.GatedFeaturesTest do
  @moduledoc """
  LS-20 — features Temporal Server 1.32 ships behind dynamic config, exercised with it turned on.

  Paginated Workflow Task completions, Worker commands, poller autoscaling auto-enrolment and
  Workflow Update callbacks are each off by default. The dev server here is started with all of
  them enabled, so the Worker's side of each protocol is checked against the server's.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Nexus.Endpoint
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Worker.{Commands, NamespaceInfo, PollerScaler}
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 240_000

  @flags [
    "history.enableWorkflowTaskCompletionPagination=true",
    "history.enableUpdateCallbacks=true",
    "frontend.WorkerCommandsEnabled=true",
    "system.enableCancelActivityWorkerCommand=true",
    "frontend.WorkerHeartbeatsEnabled=true",
    "frontend.pollerAutoscalingAutoEnroll=true",
    "frontend.WorkflowTimeSkippingEnabled=true",
    # Names used by server builds newer than 1.32; a server that does not know a key ignores it.
    "system.workflowTimeSkippingEnabled=true",
    "activity.enableCallbacks=true",
    ~s(nexusoperation.enabledCallbackKinds=["nexusHandler"])
  ]

  defmodule Spy do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @watched [
      :respond_workflow_task_completed,
      :respond_nexus_task_completed,
      :poll_nexus_task_queue,
      :update_workflow_execution,
      :start_activity_execution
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

  defmodule BlobActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls20-blob"

    def execute([blob]), do: byte_size(blob)
  end

  defmodule WaitingActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls20-waiting"

    # Never heartbeats, so the only way it can learn of a cancellation is a pushed command.
    def execute(_args), do: Temporal.Activity.Context.sleep(120_000)
  end

  defmodule ManyCommandsWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-many-commands"

    # Deterministic bytes that do not compress, so each command really is this large.
    defp blob(index) do
      for n <- 1..600, into: <<>>, do: :crypto.hash(:sha256, <<index::32, n::32>>)
    end

    def execute([count]) do
      1..count
      |> Enum.map(fn index ->
        Workflow.start_activity(BlobActivity, [blob(index)],
          start_to_close_timeout: {30, :second}
        )
      end)
      |> Workflow.await_all()
    end
  end

  defmodule CancellingWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-cancelling"

    def execute(_args) do
      activity =
        Workflow.start_activity(WaitingActivity, [],
          start_to_close_timeout: {120, :second},
          retry_policy: [maximum_attempts: 1]
        )

      Workflow.sleep({2, :second})
      Workflow.cancel(activity)

      try do
        Workflow.await(activity)
        :completed
      rescue
        _cancelled -> :cancelled
      end
    end
  end

  defmodule OrderWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-order"

    def execute(_args) do
      Workflow.put_state(:open)

      Workflow.set_update_handler("approve", fn [input] ->
        # Still in flight when it is accepted, so the operation has to complete through its
        # callback rather than in the handler's answer.
        Workflow.sleep({3, :second})
        "approved by #{input.who}"
      end)

      Workflow.set_update_handler("approve-now", fn [input] ->
        "approved at once by #{input.who}"
      end)

      Workflow.set_signal_handler("close", fn _args -> Workflow.put_state(:closed) end)
      Workflow.condition(fn -> Workflow.get_state() == :closed end)
      :closed
    end
  end

  defmodule SleepyWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-sleepy"

    def execute(_args) do
      Workflow.sleep({6, :hour})
      :woke
    end
  end

  defmodule Inbox do
    @moduledoc false
    # Where the Nexus handlers, which run in Worker processes, leave what they were given.
    def start, do: Agent.start_link(fn -> [] end, name: __MODULE__)
    def put(entry), do: Agent.update(__MODULE__, &[entry | &1])
    def all, do: Agent.get(__MODULE__, &Enum.reverse/1)
  end

  defmodule EchoService do
    @moduledoc false
    use Temporal.Nexus, service: "ls20-echo"

    def execute("echo", input, _context), do: {:ok, {:echoed, input}}

    def execute("on-complete", completion, _context) do
      Inbox.put(completion)
      {:ok, :noted}
    end

    def cancel(_operation, _token, _context), do: :ok
  end

  defmodule ProvisionWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-provision"

    def execute([input]), do: {:provisioned, input}
  end

  defmodule ProvisionService do
    @moduledoc false
    use Temporal.Nexus, service: "ls20-provision"

    # Written out rather than declared, because the Task Queue is only known at run time.
    def execute("provision", input, context) do
      Temporal.Nexus.WorkflowRunOperation.start(
        %{
          workflow: ProvisionWorkflow,
          workflow_id: "ls20-provision-#{input.id}",
          task_queue: input.task_queue
        },
        input,
        context,
        client: context.client
      )
    end

    def cancel(_operation, token, context),
      do: Temporal.Nexus.WorkflowRunOperation.cancel(token, client: context.client)
  end

  defmodule ProvisionCaller do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-provision-caller"

    def execute([endpoint, input]) do
      endpoint
      |> Workflow.start_nexus("ls20-provision", "provision", input,
        schedule_to_close_timeout: {60, :second}
      )
      |> Workflow.await()
    end
  end

  defmodule OrderService do
    @moduledoc false
    use Temporal.Nexus.Service, service: "ls20-orders"

    operation("approve", update: "approve", workflow_id: & &1.order)
    operation("approve-now", update: "approve-now", workflow_id: & &1.order)
  end

  defmodule CallerWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls20-caller"

    def execute([endpoint, operation, input]) do
      endpoint
      |> Workflow.start_nexus("ls20-orders", operation, input,
        schedule_to_close_timeout: {90, :second}
      )
      |> Workflow.await()
    end
  end

  setup_all do
    {:ok, environment} =
      TestWorkflowEnvironment.create_local(
        extra_args: Enum.flat_map(@flags, &["--dynamic-config-value", &1])
      )

    task_queue = "ls20-#{System.unique_integer([:positive])}"
    connection = %{environment.client.connection | long_poll_timeout: 5_000}

    operator = Temporal.Client.operator(environment.client)
    endpoint_name = "ls20-endpoint-#{System.unique_integer([:positive])}"

    {:ok, endpoint} =
      Endpoint.create(operator, endpoint_name,
        worker: [namespace: "default", task_queue: task_queue]
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    on_exit(fn -> Endpoint.delete(operator, endpoint.id) end)

    {:ok, connection: connection, task_queue: task_queue, endpoint: endpoint_name}
  end

  defp start_worker(context, options) do
    id = "ls20-worker-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        [
          id: id,
          connection: %{context.connection | interceptors: [{Spy, self()}]},
          task_queue: context.task_queue
        ] ++ options
      )

    on_exit(fn -> if Process.alive?(worker), do: Temporal.Worker.shutdown(worker, 5_000) end)
    {id, worker}
  end

  defp info(id, attempts \\ 200) do
    case NamespaceInfo.get(id) do
      nil when attempts > 0 -> Process.sleep(25) && info(id, attempts - 1)
      info -> info
    end
  end

  defp client(context), do: WorkflowClient.new(context.connection)

  defp drain(rpc, acc \\ []) do
    receive do
      {:rpc, ^rpc, request, result} -> drain(rpc, [{request, result} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  test "the Namespace advertises what was enabled, and the Worker enrols in autoscaling",
       context do
    {id, _worker} =
      start_worker(context, workflows: [ManyCommandsWorkflow], activities: [BlobActivity])

    info = info(id)

    for capability <- [
          :workflow_task_completion_pagination,
          :worker_commands,
          :worker_heartbeats,
          :poller_autoscaling_auto_enroll,
          :workflow_update_callbacks
        ] do
      assert NamespaceInfo.capability?(info, capability), "#{capability} is not advertised"
    end

    scaler = Temporal.Worker.Supervisor.via(id, :poller_scaler)

    targets =
      Enum.find_value(1..100, fn _attempt ->
        case PollerScaler.targets(scaler) do
          empty when map_size(empty) == 0 -> Process.sleep(25) && nil
          targets -> targets
        end
      end)

    assert %{workflow: workflow, activity: activity} = targets
    assert workflow >= 1 and activity >= 1
  end

  test "a completion too large for one page is sent in several and accepted", context do
    {id, _worker} =
      start_worker(context,
        workflows: [ManyCommandsWorkflow],
        activities: [BlobActivity],
        # Small pages, so a handful of commands is enough to need several.
        max_completion_page_bytes: 45_000
      )

    assert NamespaceInfo.capability?(info(id), :workflow_task_completion_pagination)

    {:ok, handle} =
      WorkflowClient.start(client(context), ManyCommandsWorkflow, [6],
        id: "ls20-pages-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    assert {:ok, sizes} = WorkflowHandle.result(handle, timeout: 90_000)
    assert sizes == List.duplicate(600 * 32, 6)

    completions = drain(:respond_workflow_task_completed)

    {intermediate, rest} =
      Enum.split_with(completions, fn {request, _result} -> request.intermediate_page end)

    assert length(intermediate) >= 2, "the completion was not paginated"
    assert Enum.all?(intermediate, fn {_request, result} -> match?({:ok, _}, result) end)

    assert Enum.any?(rest, fn {request, result} ->
             request.page_number == length(intermediate) and match?({:ok, _}, result)
           end)

    # Every command arrived exactly once: the server scheduled all six Activities.
    {:ok, history} = WorkflowHandle.fetch_history(handle)
    events = if is_list(history), do: history, else: history.events

    assert Enum.count(
             events,
             &match?(%{attributes: {:activity_task_scheduled_event_attributes, _}}, &1)
           ) == 6
  end

  test "the server pushes an Activity cancellation to the Worker", context do
    {id, _worker} =
      start_worker(context, workflows: [CancellingWorkflow], activities: [WaitingActivity])

    assert NamespaceInfo.capability?(info(id), :worker_commands)

    {:ok, handle} =
      WorkflowClient.start(client(context), CancellingWorkflow, [],
        id: "ls20-cancel-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    started = System.monotonic_time(:millisecond)
    # The Activity sleeps for two minutes and never heartbeats; finishing well inside that is
    # only possible because the cancellation was pushed.
    assert {:ok, :cancelled} = WorkflowHandle.result(handle, timeout: 60_000)
    assert System.monotonic_time(:millisecond) - started < 60_000

    control_queue = Commands.control_queue("default")

    assert Enum.any?(drain(:poll_nexus_task_queue), fn {request, result} ->
             request.task_queue.name == control_queue and
               match?({:ok, %{task_token: token}} when token not in ["", nil], result)
           end),
           "no command arrived on the control queue"
  end

  describe "a Nexus operation backed by a Workflow Update" do
    setup context do
      start_worker(context, workflows: [OrderWorkflow, CallerWorkflow], nexus: [OrderService])
      order = "ls20-order-#{System.unique_integer([:positive])}"

      {:ok, target} =
        WorkflowClient.start(client(context), OrderWorkflow, [],
          id: order,
          task_queue: context.task_queue,
          execution_timeout: {180, :second}
        )

      on_exit(fn -> WorkflowHandle.terminate(target, "ls20 done") end)
      {:ok, order: order, target: target}
    end

    test "completes through the Update's callback when the Update finishes later", context do
      {:ok, caller} =
        WorkflowClient.start(
          client(context),
          CallerWorkflow,
          [context.endpoint, "approve", %{order: context.order, who: "nexus"}],
          id: "ls20-caller-#{System.unique_integer([:positive])}",
          task_queue: context.task_queue
        )

      # The handler has sent the Update and answered the Nexus start with a token.
      assert_receive {:rpc, :update_workflow_execution, request, {:ok, response}}, 30_000
      assert [callback] = request.request.completion_callbacks
      assert {:nexus, %{header: %{"nexus-operation-token" => _token}}} = callback.variant
      assert response.outcome == nil

      assert {:ok, "approved by nexus"} = WorkflowHandle.result(caller, timeout: 90_000)
    end

    test "completes synchronously when the Update has already finished", context do
      {:ok, caller} =
        WorkflowClient.start(
          client(context),
          CallerWorkflow,
          [context.endpoint, "approve-now", %{order: context.order, who: "nexus"}],
          id: "ls20-caller-sync-#{System.unique_integer([:positive])}",
          task_queue: context.task_queue
        )

      assert {:ok, "approved at once by nexus"} = WorkflowHandle.result(caller, timeout: 90_000)
    end
  end

  test "server-side time skipping carries a Workflow across a six-hour timer", context do
    start_worker(context, workflows: [SleepyWorkflow])

    started =
      WorkflowClient.start(client(context), SleepyWorkflow, [],
        id: "ls20-sleepy-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        time_skipping_config: [enabled: true]
      )

    case started do
      {:ok, handle} ->
        case WorkflowHandle.result(handle, timeout: 60_000) do
          {:ok, :woke} ->
            IO.puts("\nLS-20: server skipped time -- a six-hour timer fired within the test.")

          other ->
            WorkflowHandle.terminate(handle, "ls20 done")

            flunk(
              "the server accepted the time-skipping configuration but the Workflow did not " <>
                "finish: #{inspect(other)}"
            )
        end

      {:error, reason} ->
        IO.puts("\nLS-20: server refused time skipping: #{inspect(reason)}")
        assert Temporal.Client.Error.grpc_status(reason) in [3, 9, 12]
    end
  end

  test "a completion callback on a standalone Nexus operation reaches its handler", context do
    {:ok, _inbox} = Inbox.start()
    start_worker(context, nexus: [EchoService])
    nexus = Temporal.Client.nexus(%Temporal.Client{connection: context.connection})
    id = "ls20-callback-#{System.unique_integer([:positive])}"

    started =
      Temporal.Client.Nexus.start(nexus, context.endpoint, "ls20-echo", "echo", %{n: 1},
        id: id,
        schedule_to_close_timeout: {30, :second},
        completion_callbacks: [
          [
            service: "ls20-echo",
            operation: "on-complete",
            task_queue: context.task_queue,
            source_context: {:source, id}
          ]
        ]
      )

    case started do
      {:ok, handle} ->
        assert {:ok, {:echoed, %{n: 1}}} =
                 Temporal.Client.NexusOperationHandle.result(handle, deadline: 30_000)

        completion =
          Enum.find_value(1..200, fn _attempt ->
            List.first(Inbox.all()) || (Process.sleep(50) && nil)
          end)

        if completion do
          IO.puts("\nLS-20: server delivered the Nexus completion callback.")
          assert %Temporal.Nexus.Completion{result: {:ok, {:echoed, %{n: 1}}}} = completion
          assert completion.source_context == {:source, id}
        else
          IO.puts(
            "\nLS-20: the operation completed but the server delivered no completion " <>
              "callback within 10s -- it accepts the callback without acting on it."
          )
        end

      {:error, reason} ->
        IO.puts("\nLS-20: server refused a Nexus handler callback: #{inspect(reason)}")
        assert Temporal.Client.Error.grpc_status(reason) in [3, 9, 12]
    end
  end

  test "a standalone Activity asked to start eagerly runs on the local Worker", context do
    start_worker(context, activities: [BlobActivity])

    activities =
      Temporal.Client.activity(%Temporal.Client{
        connection: %{context.connection | interceptors: [{Spy, self()}]}
      })

    {:ok, handle} =
      Temporal.Client.Activity.start(activities, BlobActivity, ["12345"],
        id: "ls20-eager-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        start_to_close_timeout: {30, :second},
        request_eager_execution: true
      )

    assert_receive {:rpc, :start_activity_execution, request, {:ok, response}}, 5_000
    # A local Worker had a free slot, so the flag was sent.
    assert request.request_eager_execution

    case Map.get(response, :eager_activity_task) do
      nil ->
        IO.puts(
          "\nLS-20: server did not return the Activity Task inline -- the Activity ran from " <>
            "the Task Queue."
        )

      task ->
        IO.puts("\nLS-20: server returned the Activity Task inline with the start.")
        assert task.activity_id == handle.activity_id
    end

    # Either way the Activity runs once and completes.
    assert {:ok, 5} = Temporal.Client.ActivityHandle.result(handle, deadline: 30_000)
  end

  test "a handler-started Workflow carries the operation's identity where the server keeps it",
       context do
    start_worker(context,
      workflows: [ProvisionWorkflow, ProvisionCaller],
      nexus: [ProvisionService]
    )

    id = System.unique_integer([:positive])

    {:ok, caller} =
      WorkflowClient.start(
        client(context),
        ProvisionCaller,
        [context.endpoint, %{id: id, task_queue: context.task_queue}],
        id: "ls20-provision-caller-#{id}",
        task_queue: context.task_queue
      )

    # The result is written by the handler-started Workflow and read by the Nexus caller.
    assert {:ok, {:provisioned, %{id: ^id}}} = WorkflowHandle.result(caller, timeout: 90_000)

    target = WorkflowHandle.new(context.connection, workflow_id: "ls20-provision-#{id}")
    {:ok, history} = WorkflowHandle.fetch_history(target)
    events = if is_list(history), do: history, else: history.events
    %{attributes: {:workflow_execution_started_event_attributes, started}} = hd(events)

    case started.propagated_nexus_serialization_context do
      nil ->
        IO.puts(
          "\nLS-20: server does not keep the propagated Nexus identity -- the result was " <>
            "written and read as the Workflow's own."
        )

      propagated ->
        IO.puts("\nLS-20: server kept the propagated Nexus identity on the started Workflow.")
        assert propagated.service == "ls20-provision"
        assert propagated.operation == "provision"
    end

    # Either way a client reads the handler-started Workflow's result directly, too.
    assert {:ok, {:provisioned, %{id: ^id}}} = WorkflowHandle.result(target, timeout: 30_000)
  end
end

defmodule Temporal.LiveServer.PreviewServerTest do
  @moduledoc """
  LS-21 — features no stable Temporal Server implements yet, against the pinned preview build.

  Server 1.32 accepts these requests without acting on them, so the tests in LS-20 can only
  report that. Here the dev server is the prerelease CLI named by
  `Temporal.Testing.Downloader.default_version(:cli_preview)`, whose embedded server does
  implement them, and the assertions are unconditional.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.LiveServer.GatedFeaturesTest, as: Shared
  alias Temporal.Nexus.Endpoint
  alias Temporal.Testing.{Downloader, TestWorkflowEnvironment}

  @moduletag :integration
  @moduletag timeout: 240_000

  @flags [
    "activity.enableCallbacks=true",
    ~s(nexusoperation.enabledCallbackKinds=["nexusHandler"])
  ]

  defmodule Spy do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, next, owner) do
      result = next.(input)

      if input.rpc == :start_activity_execution,
        do: send(owner, {:rpc, input.rpc, input.request, result})

      result
    end
  end

  defmodule Recording do
    @moduledoc false
    # Tags each payload with the Nexus endpoint of the context it was encoded under.
    @behaviour Temporal.Common.PayloadCodec

    alias Temporal.Api.Common.V1.Payload

    @impl true
    def encode(payloads, context) do
      {:ok,
       Enum.map(payloads, fn payload ->
         %Payload{
           metadata: %{
             "encoding" => "binary/ls21",
             "endpoint" => context.nexus_endpoint || "",
             "workflow" => context.workflow_id || ""
           },
           data: Payload.encode(payload)
         }
       end)}
    end

    @impl true
    def decode(payloads, _context) do
      {:ok,
       Enum.map(payloads, fn
         %Payload{metadata: %{"encoding" => "binary/ls21"}, data: data} -> Payload.decode(data)
         payload -> payload
       end)}
    end
  end

  setup_all do
    version = Downloader.default_version(:cli_preview)

    {:ok, environment} =
      TestWorkflowEnvironment.create_local(
        version: version,
        extra_args: Enum.flat_map(@flags, &["--dynamic-config-value", &1])
      )

    IO.puts("\nLS-21: running against Temporal CLI #{version}.")

    task_queue = "ls21-#{System.unique_integer([:positive])}"

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        payload_codecs: [Recording]
    }

    operator = Temporal.Client.operator(environment.client)
    endpoint_name = "ls21-endpoint-#{System.unique_integer([:positive])}"

    {:ok, endpoint} =
      Endpoint.create(operator, endpoint_name,
        worker: [namespace: "default", task_queue: task_queue]
      )

    {:ok, _inbox} = Shared.Inbox.start()

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls21-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [Shared.ProvisionWorkflow, Shared.ProvisionCaller],
        activities: [Shared.BlobActivity],
        nexus: %{"ls20-echo" => Shared.EchoService, "ls20-provision" => Shared.ProvisionService}
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    on_exit(fn -> Endpoint.delete(operator, endpoint.id) end)
    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    {:ok, connection: connection, task_queue: task_queue, endpoint: endpoint_name}
  end

  test "the server returns a standalone Activity's first task inline, and the local Worker runs it",
       context do
    activities =
      Temporal.Client.activity(%Temporal.Client{
        connection: %{context.connection | interceptors: [{Spy, self()}]}
      })

    {:ok, handle} =
      Temporal.Client.Activity.start(activities, Shared.BlobActivity, ["12345"],
        id: "ls21-eager-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        start_to_close_timeout: {30, :second},
        request_eager_execution: true
      )

    assert_receive {:rpc, :start_activity_execution, request, {:ok, response}}, 5_000
    assert request.request_eager_execution
    assert %{activity_id: activity_id} = response.eager_activity_task
    assert activity_id == handle.activity_id

    assert {:ok, 5} = Temporal.Client.ActivityHandle.result(handle, deadline: 30_000)
  end

  test "a completion callback on a standalone Nexus operation is delivered to its handler",
       context do
    nexus = Temporal.Client.nexus(%Temporal.Client{connection: context.connection})
    id = "ls21-callback-#{System.unique_integer([:positive])}"

    {:ok, handle} =
      Temporal.Client.Nexus.start(nexus, context.endpoint, "ls20-echo", "echo", %{n: 1},
        id: id,
        schedule_to_close_timeout: {30, :second},
        completion_callbacks: [
          [
            service: "ls20-echo",
            operation: "on-complete",
            task_queue: context.task_queue,
            source_context: {:source, id}
          ]
        ]
      )

    assert {:ok, {:echoed, %{n: 1}}} =
             Temporal.Client.NexusOperationHandle.result(handle, deadline: 30_000)

    completion =
      Enum.find_value(1..600, fn _attempt ->
        Enum.find(Shared.Inbox.all(), &(&1.source_context == {:source, id})) ||
          (Process.sleep(50) && nil)
      end)

    assert %Temporal.Nexus.Completion{result: {:ok, {:echoed, %{n: 1}}}} = completion
  end

  test "a handler-started Workflow writes its result under the operation's identity", context do
    id = System.unique_integer([:positive])

    {:ok, caller} =
      WorkflowClient.start(
        WorkflowClient.new(context.connection),
        Shared.ProvisionCaller,
        [context.endpoint, %{id: id, task_queue: context.task_queue}],
        id: "ls21-provision-caller-#{id}",
        task_queue: context.task_queue
      )

    # Read by the Nexus caller, which knows the operation and nothing about the Workflow.
    assert {:ok, {:provisioned, %{id: ^id}}} = WorkflowHandle.result(caller, timeout: 90_000)

    target = WorkflowHandle.new(context.connection, workflow_id: "ls20-provision-#{id}")
    {:ok, history} = WorkflowHandle.fetch_history(target)
    events = if is_list(history), do: history, else: history.events

    %{attributes: {:workflow_execution_started_event_attributes, started}} = hd(events)
    assert started.propagated_nexus_serialization_context.endpoint == context.endpoint
    assert started.propagated_nexus_serialization_context.service == "ls20-provision"
    assert started.propagated_nexus_serialization_context.operation == "provision"

    completed =
      Enum.find_value(events, fn
        %{attributes: {:workflow_execution_completed_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    # The codec was handed the operation's identity for the result, and not the Workflow's,
    # while the Workflow's own input stayed under the Workflow's.
    assert [%{metadata: %{"endpoint" => endpoint, "workflow" => ""}}] = completed.result.payloads
    assert endpoint == context.endpoint
    assert [%{metadata: %{"endpoint" => "", "workflow" => workflow}}] = started.input.payloads
    assert workflow == "ls20-provision-#{id}"

    # A client reading the Workflow directly uses the identity the server hands back.
    assert {:ok, {:provisioned, %{id: ^id}}} = WorkflowHandle.result(target, timeout: 30_000)
  end
end
