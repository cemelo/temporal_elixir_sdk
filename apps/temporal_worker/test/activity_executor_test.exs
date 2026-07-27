defmodule Temporal.Worker.ActivityExecutorTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.{DataConverter, Duration}
  alias Temporal.Worker.Executor.Activity

  defmodule SuccessfulActivity do
    use Temporal.Activity, name: "successful"

    def execute([value], context) do
      {String.upcase(value), context.activity_id, Temporal.Activity.info().attempt}
    end
  end

  defmodule FailingActivity do
    use Temporal.Activity, name: "failing"
    def execute(_args), do: raise(ArgumentError, "invalid Activity input")
  end

  defmodule AsyncActivity do
    use Temporal.Activity, name: "async"
    def execute(_args), do: Temporal.Activity.do_not_complete_on_return()
  end

  defmodule CancelledActivity do
    use Temporal.Activity, name: "cancelled"

    def execute(_args) do
      raise Temporal.Failure.CancelledError,
        message: "Activity was cancelled",
        details: ["requested", %{checkpoint: 3}]
    end

    def on_cancel(context) do
      send(
        self(),
        {:on_cancel, context.cancellation_requested?, context == Temporal.Activity.info(),
         Temporal.Activity.cancellation_requested?()}
      )
    end
  end

  defmodule FailingCancelCallbackActivity do
    use Temporal.Activity, name: "failing-cancel-callback"

    def execute(_args) do
      raise Temporal.Failure.CancelledError, details: [:cancelled]
    end

    def on_cancel(context) do
      send(self(), {:failing_on_cancel, context.cancellation_requested?})
      raise "on_cancel failed"
    end
  end

  defmodule HeartbeatCancelledActivity do
    use Temporal.Activity, name: "heartbeat-cancelled"

    def execute(_args) do
      :ok = Temporal.Activity.heartbeat(:checkpoint)
      Temporal.Activity.Context.sleep(30_000)
    end
  end

  defmodule SleepCancelledActivity do
    use Temporal.Activity, name: "sleep-cancelled"

    def execute(_args) do
      send(self(), {:temporal_activity_cancel, :sleep_requested})
      Temporal.Activity.Context.sleep(30_000)
    end
  end

  defmodule HandledHeartbeatCancellationActivity do
    use Temporal.Activity, name: "handled-heartbeat-cancellation"

    def execute(_args) do
      :ok = Temporal.Activity.heartbeat(:handled_checkpoint)

      try do
        Temporal.Activity.Context.sleep(30_000)
      rescue
        Temporal.Failure.CancelledError -> :handled
      end
    end

    def on_cancel(_context), do: send(self(), :handled_heartbeat_on_cancel)
  end

  defmodule FlushHeartbeatActivity do
    use Temporal.Activity, name: "flush-heartbeats"

    def execute([owner]) do
      :ok = Temporal.Activity.heartbeat(:first)
      :ok = Temporal.Activity.heartbeat(:discarded)
      :ok = Temporal.Activity.heartbeat(:latest)
      send(owner, {:heartbeat_manager, Temporal.Activity.info().heartbeat_manager})
      :completed_after_cancellation
    end
  end

  defmodule AsyncHeartbeatCancelledActivity do
    use Temporal.Activity, name: "async-heartbeat-cancelled"

    def execute([owner]) do
      :ok = Temporal.Activity.heartbeat(:first)
      :ok = Temporal.Activity.heartbeat(:discarded)
      :ok = Temporal.Activity.heartbeat(:latest)
      send(owner, {:waiting_for_heartbeat_cancellation, self()})
      Temporal.Activity.Context.sleep(30_000)
    end
  end

  defmodule RpcInterceptor do
    def intercept(
          :client_rpc,
          %{rpc: :record_activity_task_heartbeat} = input,
          _next,
          owner
        ) do
      send(owner, {:rpc, input.rpc, input.request})

      {:ok,
       %Temporal.Api.Workflowservice.V1.RecordActivityTaskHeartbeatResponse{
         cancel_requested: true
       }}
    end

    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, %{operation: input.rpc}}
    end
  end

  defmodule ContextRecordingCodec do
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, context) do
      send(self(), {:codec_context, context})
      {:ok, payloads}
    end

    @impl true
    def decode(payloads, _context), do: {:ok, payloads}
  end

  defmodule ControlledRpcInterceptor do
    def intercept(
          :client_rpc,
          %{rpc: :record_activity_task_heartbeat} = input,
          _next,
          owner
        ) do
      send(owner, {:controlled_heartbeat_rpc, self(), input.request})

      receive do
        {:controlled_heartbeat_response, {:error, _error} = response} -> response
        {:controlled_heartbeat_response, response} -> {:ok, response}
      after
        1_000 -> {:error, RuntimeError.exception("heartbeat response was not provided")}
      end
    end

    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, %{operation: input.rpc}}
    end
  end

  setup do
    %{connection: connection(RpcInterceptor, self())}
  end

  test "executes and completes a registered Activity with context", context do
    task = task(context.connection, "successful", ["hello"])

    assert {:ok, %{operation: :respond_activity_task_completed}} =
             Activity.execute(
               task,
               options(context.connection, %{"successful" => SuccessfulActivity})
             )

    assert_receive {:rpc, :respond_activity_task_completed, request}
    assert request.task_token == "task-token"

    assert Connection.decode(context.connection, request.result) == [
             {"HELLO", "activity-id", 2}
           ]
  end

  test "converts raised Activity exceptions into failed task responses", context do
    task = task(context.connection, "failing", [])

    assert {:ok, %{operation: :respond_activity_task_failed}} =
             Activity.execute(task, options(context.connection, %{"failing" => FailingActivity}))

    assert_receive {:rpc, :respond_activity_task_failed, request}
    assert request.failure.message == "invalid Activity input"
    assert request.failure.failure_info |> elem(0) == :application_failure_info
    refute_receive {:rpc, :respond_activity_task_canceled, _request}
  end

  test "reports escaped cancellation with encoded details and invokes on_cancel once", context do
    assert {:ok, %{operation: :respond_activity_task_canceled}} =
             Activity.execute(
               task(context.connection, "cancelled", []),
               options(context.connection, %{"cancelled" => CancelledActivity})
             )

    assert_receive {:on_cancel, true, true, true}
    refute_receive {:on_cancel, _, _, _}

    assert_receive {:rpc, :respond_activity_task_canceled, request}
    assert request.task_token == "task-token"
    assert request.identity == "worker"
    assert request.namespace == "default"

    assert Connection.decode(context.connection, request.details) == [
             "requested",
             %{checkpoint: 3}
           ]

    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "keeps terminal cancellation when on_cancel fails", context do
    log =
      capture_log(fn ->
        assert {:ok, %{operation: :respond_activity_task_canceled}} =
                 Activity.execute(
                   task(context.connection, "failing-cancel-callback", []),
                   options(context.connection, %{
                     "failing-cancel-callback" => FailingCancelCallbackActivity
                   })
                 )
      end)

    assert log =~ "on_cancel/1 callback failed"
    assert_receive {:failing_on_cancel, true}
    assert_receive {:rpc, :respond_activity_task_canceled, request}
    assert Connection.decode(context.connection, request.details) == [:cancelled]
    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "reports cancellation observed through heartbeat as canceled", context do
    assert {:ok, %{operation: :respond_activity_task_canceled}} =
             Activity.execute(
               task(context.connection, "heartbeat-cancelled", []),
               options(context.connection, %{
                 "heartbeat-cancelled" => HeartbeatCancelledActivity
               })
             )

    assert_receive {:rpc, :record_activity_task_heartbeat, heartbeat}
    assert Connection.decode(context.connection, heartbeat.details) == [:checkpoint]

    assert_receive {:rpc, :respond_activity_task_canceled, canceled}
    assert Connection.decode(context.connection, canceled.details) == []
    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "reports cancellation observed during Activity sleep as canceled", context do
    assert {:ok, %{operation: :respond_activity_task_canceled}} =
             Activity.execute(
               task(context.connection, "sleep-cancelled", []),
               options(context.connection, %{"sleep-cancelled" => SleepCancelledActivity})
             )

    assert_receive {:rpc, :respond_activity_task_canceled, request}
    assert Connection.decode(context.connection, request.details) == []
    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "does not invoke on_cancel when heartbeat cancellation is handled", context do
    assert {:ok, %{operation: :respond_activity_task_completed}} =
             Activity.execute(
               task(context.connection, "handled-heartbeat-cancellation", []),
               options(context.connection, %{
                 "handled-heartbeat-cancellation" => HandledHeartbeatCancellationActivity
               })
             )

    assert_receive {:rpc, :record_activity_task_heartbeat, heartbeat}
    assert Connection.decode(context.connection, heartbeat.details) == [:handled_checkpoint]

    assert_receive {:rpc, :respond_activity_task_completed, completed}
    assert Connection.decode(context.connection, completed.result) == [:handled]
    refute_receive :handled_heartbeat_on_cancel
    refute_receive {:rpc, :respond_activity_task_canceled, _request}
    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "flushes the latest coalesced heartbeat and stops the manager before completion",
       context do
    assert {:ok, %{operation: :respond_activity_task_completed}} =
             Activity.execute(
               task(context.connection, "flush-heartbeats", [self()]),
               options(
                 context.connection,
                 %{"flush-heartbeats" => FlushHeartbeatActivity},
                 heartbeat_throttle_interval: {1, :minute}
               )
             )

    assert_receive {:heartbeat_manager, manager}
    refute Process.alive?(manager)

    assert_receive {:rpc, :record_activity_task_heartbeat, first}
    assert Connection.decode(context.connection, first.details) == [:first]

    assert_receive {:rpc, :record_activity_task_heartbeat, latest}
    assert Connection.decode(context.connection, latest.details) == [:latest]
    refute_receive {:rpc, :record_activity_task_heartbeat, _request}

    assert_receive {:rpc, :respond_activity_task_completed, completed}

    assert Connection.decode(context.connection, completed.result) == [
             :completed_after_cancellation
           ]

    refute_receive {:rpc, :respond_activity_task_canceled, _request}
  end

  test "retries a transient heartbeat and propagates cancellation from the retry" do
    owner = self()
    connection = connection(ControlledRpcInterceptor, owner)

    execution =
      Task.async(fn ->
        Activity.execute(
          task(connection, "async-heartbeat-cancelled", [owner]),
          options(
            connection,
            %{"async-heartbeat-cancelled" => AsyncHeartbeatCancelledActivity},
            heartbeat_throttle_interval: 100
          )
        )
      end)

    assert_receive {:controlled_heartbeat_rpc, manager, first}, 500
    assert Connection.decode(connection, first.details) == [:first]

    send(
      manager,
      {:controlled_heartbeat_response,
       {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}}
    )

    assert_receive {:waiting_for_heartbeat_cancellation, activity_process}, 500
    assert activity_process == execution.pid

    assert_receive {:controlled_heartbeat_rpc, ^manager, latest}, 500
    assert Connection.decode(connection, latest.details) == [:latest]

    send(
      manager,
      {:controlled_heartbeat_response,
       %WS.RecordActivityTaskHeartbeatResponse{
         cancel_requested: true,
         activity_paused: true
       }}
    )

    assert {:ok, %{operation: :respond_activity_task_canceled}} = Task.await(execution, 2_000)
    refute Process.alive?(manager)

    assert_receive {:rpc, :respond_activity_task_canceled, canceled}
    assert Connection.decode(connection, canceled.details) == []
    refute_receive {:rpc, :record_activity_task_heartbeat, _request}
    refute_receive {:rpc, :respond_activity_task_failed, _request}
  end

  test "fails unknown Activity types as retryable not-found errors", context do
    assert {:ok, %{operation: :respond_activity_task_failed}} =
             Activity.execute(
               task(context.connection, "missing", []),
               options(context.connection, %{})
             )

    assert_receive {:rpc, :respond_activity_task_failed, request}
    {:application_failure_info, info} = request.failure.failure_info
    assert info.type == "NotFoundError"
    refute info.non_retryable
  end

  test "runs a standalone Activity that has no Workflow Execution", context do
    task = %{
      task(context.connection, "successful", ["hello"])
      | workflow_execution: nil,
        workflow_type: nil
    }

    assert {:ok, %{operation: :respond_activity_task_completed}} =
             Activity.execute(
               task,
               options(context.connection, %{"successful" => SuccessfulActivity})
             )

    assert_receive {:rpc, :respond_activity_task_completed, request}
    assert Connection.decode(context.connection, request.result) == [{"HELLO", "activity-id", 2}]
  end

  test "spans a standalone Activity with the connection's Namespace" do
    connection = %{connection(RpcInterceptor, self()) | namespace: "activity-namespace"}
    handler = "activity-executor-span-#{System.unique_integer([:positive])}"
    owner = self()

    :telemetry.attach(
      handler,
      [:temporal, :activity, :execute, :start],
      fn _event, _measurements, metadata, _config -> send(owner, {:span, metadata}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    task = %{task(connection, "successful", ["hello"]) | workflow_execution: nil}

    options =
      connection
      |> options(%{"successful" => SuccessfulActivity})
      |> Keyword.delete(:namespace)

    assert {:ok, %{operation: :respond_activity_task_completed}} = Activity.execute(task, options)

    assert_receive {:span, metadata}
    assert metadata.workflow_id == nil
    assert metadata.run_id == nil
    assert metadata.temporal_namespace == "activity-namespace"
  end

  test "scopes the failure converter to the Activity, as completion and cancellation are",
       context do
    task = task(context.connection, "failing", [])
    connection = %{context.connection | payload_codecs: [ContextRecordingCodec]}

    assert {:ok, %{operation: :respond_activity_task_failed}} =
             Activity.execute(task, options(connection, %{"failing" => FailingActivity}))

    assert_receive {:codec_context, %{activity_id: "activity-id", activity_type: "failing"}}
    refute_receive {:codec_context, %{activity_id: nil}}
  end

  defmodule DirectionRecordingCodec do
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, context) do
      send(self(), {:codec_direction, :encode, context})
      {:ok, payloads}
    end

    @impl true
    def decode(payloads, context) do
      send(self(), {:codec_direction, :decode, context})
      {:ok, payloads}
    end
  end

  test "the argument and result serialization contexts are identical", context do
    task = task(context.connection, "failing", [])
    connection = %{context.connection | payload_codecs: [DirectionRecordingCodec]}

    assert {:ok, %{operation: :respond_activity_task_failed}} =
             Activity.execute(task, options(connection, %{"failing" => FailingActivity}))

    assert_receive {:codec_direction, :decode, decoded_under}
    assert_receive {:codec_direction, :encode, encoded_under}

    assert decoded_under.workflow_type == "workflow-type"
    assert encoded_under.workflow_type == "workflow-type"
    assert encoded_under == decoded_under
  end

  test "does not respond when asynchronous completion is requested", context do
    assert :ok =
             Activity.execute(
               task(context.connection, "async", []),
               options(context.connection, %{"async" => AsyncActivity})
             )

    refute_receive {:rpc, _, _}
  end

  defp options(connection, activities, extra \\ []) do
    Keyword.merge(
      [
        connection: connection,
        namespace: "default",
        task_queue: "queue",
        activities: activities
      ],
      extra
    )
  end

  defp connection(interceptor, owner) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: DataConverter.Default,
      interceptors: [{interceptor, owner}]
    }
  end

  defp task(connection, activity_type, args) do
    %WS.PollActivityTaskQueueResponse{
      task_token: "task-token",
      workflow_namespace: "default",
      workflow_type: %WorkflowType{name: "workflow-type"},
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      activity_type: %ActivityType{name: activity_type},
      activity_id: "activity-id",
      input: Connection.encode(connection, args),
      heartbeat_details: Connection.encode(connection, ["previous-heartbeat"]),
      attempt: 2,
      start_to_close_timeout: Duration.to_proto({10, :second})
    }
  end
end
