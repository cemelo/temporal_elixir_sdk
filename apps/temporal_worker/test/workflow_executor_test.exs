defmodule Temporal.Worker.WorkflowExecutorTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Query.V1.WorkflowQuery
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.{DataConverter, Duration}
  alias Temporal.Worker.Executor.Workflow
  alias Temporal.Worker.WorkflowCache

  defmodule TimerWorkflow do
    use Temporal.Workflow, name: "timer-workflow"

    def execute(_args) do
      Temporal.Workflow.set_query_handler("status", fn -> :waiting end)
      Temporal.Workflow.sleep({1, :hour})
      :done
    end
  end

  defmodule NondeterministicWorkflow do
    use Temporal.Workflow, name: "timer-workflow"

    def execute(_args), do: :done
  end

  defmodule FailingWorkflow do
    use Temporal.Workflow, name: "timer-workflow"

    def execute(_args), do: raise("ordinary workflow failure")
  end

  defmodule WedgingWorkflow do
    use Temporal.Workflow, name: "timer-workflow"

    def execute(_args), do: Process.sleep(:infinity)
  end

  defmodule ContextOnlyLocalActivity do
    use Temporal.Activity, name: "context-only-local"

    def execute([owner], context) do
      # Heartbeats from the server Activity API must be redirected locally, never sent upstream.
      Temporal.Activity.heartbeat(["progress"])
      send(owner, {:local_activity_executed, context, Temporal.Activity.info()})
      :local_done
    end
  end

  defmodule LocalActivityWorkflow do
    use Temporal.Workflow, name: "timer-workflow"

    def execute([owner]) do
      Temporal.Workflow.execute_local_activity(
        Temporal.Worker.WorkflowExecutorTest.ContextOnlyLocalActivity,
        [owner],
        id: "local-1",
        start_to_close_timeout: {5, :second}
      )
    end
  end

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end
  end

  test "fails unregistered Workflows without attempting execution" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :respond_workflow_task_failed} ->
        {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
    end

    options = worker_options(cache, responder) |> Keyword.put(:workflows, %{})

    assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)

    assert_receive {:rpc, :respond_workflow_task_failed, request}
    assert request.failure.message =~ "no Workflow registered for timer-workflow"
    assert request.failure.failure_info |> elem(1) |> Map.fetch!(:non_retryable)
    assert %{size: 0} = WorkflowCache.status(cache)
  end

  test "fails the Workflow Task rather than wedging the Worker on Workflow code that never yields" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :respond_workflow_task_failed} -> {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
    end

    options =
      cache
      |> worker_options(responder)
      |> Keyword.put(:workflows, %{"timer-workflow" => WedgingWorkflow})
      |> Keyword.put(:workflow_execution_timeout, 100)

    started = System.monotonic_time(:millisecond)

    assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)

    elapsed = System.monotonic_time(:millisecond) - started

    assert_receive {:rpc, :respond_workflow_task_failed, request}
    assert request.failure.message =~ "did not yield"

    assert elapsed < 5_000

    refute request.failure.failure_info |> elem(1) |> Map.fetch!(:non_retryable)
  end

  test "a Workflow that yields normally is unaffected by the bound" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    options = worker_options(cache, responder)

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)
  end

  test "disables sticky attributes and caching when sticky execution is off" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    options =
      cache
      |> worker_options(responder)
      |> Keyword.put(:sticky_execution, false)
      |> Keyword.put(:workflow_cache, nil)

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)

    assert_receive {:rpc, :respond_workflow_task_completed, request}
    assert request.sticky_attributes == nil
    assert %{size: 0, hits: 0, misses: 0} = WorkflowCache.status(cache)
  end

  test "loads continuation pages attached to a non-sticky Workflow Task" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :get_workflow_execution_history} ->
        {:ok,
         %WS.GetWorkflowExecutionHistoryResponse{
           history: %History{events: []},
           next_page_token: <<>>
         }}

      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    paginated_task = %{task(base_events(), 3, 0) | next_page_token: "continuation"}

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(paginated_task, worker_options(cache, responder))

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: "continuation"}}

    assert_receive {:rpc, :respond_workflow_task_completed, _request}
  end

  test "uses the nondeterministic failure cause only for determinism errors" do
    cache = start_supervised!({WorkflowCache, max_size: 1})

    responder = fn
      %{rpc: :respond_workflow_task_failed} ->
        {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
    end

    options = worker_options(cache, responder)

    assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
             Workflow.execute(
               task(base_events() ++ timer_delta(), 8, 3),
               Keyword.put(options, :workflows, %{"timer-workflow" => NondeterministicWorkflow})
             )

    assert_receive {:rpc, :respond_workflow_task_failed,
                    %WS.RespondWorkflowTaskFailedRequest{
                      cause: :WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR
                    }}

    assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
             Workflow.execute(
               task(base_events(), 3, 0),
               Keyword.put(options, :workflows, %{"timer-workflow" => FailingWorkflow})
             )

    assert_receive {:rpc, :respond_workflow_task_failed,
                    %WS.RespondWorkflowTaskFailedRequest{
                      cause: :WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
                    }}
  end

  describe "workflow_failure_error_types" do
    test "a matching failure ends the Workflow Execution instead of the Workflow Task" do
      cache = start_supervised!({WorkflowCache, max_size: 1})

      responder = fn
        %{rpc: :respond_workflow_task_completed} ->
          {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
      end

      options =
        cache
        |> worker_options(responder)
        |> Keyword.put(:workflows, %{"timer-workflow" => NondeterministicWorkflow})
        |> Keyword.put(:workflow_failure_error_types, [:nondeterminism])

      assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
               Workflow.execute(task(base_events() ++ timer_delta(), 8, 3), options)

      assert_receive {:rpc, :respond_workflow_task_completed, request}

      assert [%{command_type: :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION} = command] = request.commands
      {:fail_workflow_execution_command_attributes, attributes} = command.attributes
      assert attributes.failure.message =~ "fewer commands than persisted Event History"

      assert %{size: 0} = WorkflowCache.status(cache)
    end

    test "a non-matching failure still fails the Workflow Task" do
      cache = start_supervised!({WorkflowCache, max_size: 1})

      responder = fn
        %{rpc: :respond_workflow_task_failed} -> {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
      end

      options =
        cache
        |> worker_options(responder)
        |> Keyword.put(:workflows, %{"timer-workflow" => FailingWorkflow})
        |> Keyword.put(:workflow_failure_error_types, [:nondeterminism])

      assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
               Workflow.execute(task(base_events(), 3, 0), options)

      assert_receive {:rpc, :respond_workflow_task_failed, request}

      assert request.cause == :WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
    end

    test "an exception module matches the exception the Workflow raised" do
      cache = start_supervised!({WorkflowCache, max_size: 1})

      responder = fn
        %{rpc: :respond_workflow_task_completed} ->
          {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
      end

      options =
        cache
        |> worker_options(responder)
        |> Keyword.put(:workflows, %{"timer-workflow" => FailingWorkflow})
        |> Keyword.put(:workflow_failure_error_types, [RuntimeError])

      assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
               Workflow.execute(task(base_events(), 3, 0), options)

      assert_receive {:rpc, :respond_workflow_task_completed, request}

      assert [%{command_type: :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION} = command] = request.commands
      {:fail_workflow_execution_command_attributes, attributes} = command.attributes
      assert attributes.failure.message =~ "ordinary workflow failure"
    end

    test "an unset option leaves every failure failing the Workflow Task" do
      cache = start_supervised!({WorkflowCache, max_size: 1})

      responder = fn
        %{rpc: :respond_workflow_task_failed} -> {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
      end

      options =
        cache
        |> worker_options(responder)
        |> Keyword.put(:workflows, %{"timer-workflow" => NondeterministicWorkflow})

      assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
               Workflow.execute(task(base_events() ++ timer_delta(), 8, 3), options)

      assert_receive {:rpc, :respond_workflow_task_failed,
                      %WS.RespondWorkflowTaskFailedRequest{
                        cause: :WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR
                      }}
    end
  end

  test "runs a local Activity with a real Activity context and records its marker" do
    cache = start_supervised!({WorkflowCache, max_size: 1})
    owner = self()

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    options =
      cache
      |> worker_options(responder)
      |> Keyword.put(:workflows, %{"timer-workflow" => LocalActivityWorkflow})

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(base_events([owner]), 3, 0), options)

    assert_receive {:local_activity_executed, local_context, activity_info}
    assert local_context.activity_id == "local-1"
    assert local_context.activity_type == "context-only-local"
    assert local_context.attempt == 1
    assert local_context.local?

    # The server Activity API sees a populated context, not nil.
    refute is_nil(activity_info)
    assert activity_info.activity_id == "local-1"
    assert activity_info.attempt == 1
    assert is_nil(activity_info.task)

    assert_receive {:rpc, :respond_workflow_task_completed, request}

    assert [marker, complete] = request.commands
    assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER
    {:record_marker_command_attributes, marker_attrs} = marker.attributes
    assert marker_attrs.marker_name == "LocalActivity"
    assert decode(marker_attrs.details["id"]) == ["local-1"]

    assert [%{"status" => "completed", "result" => :local_done}] =
             decode(marker_attrs.details["data"])

    assert complete.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
  end

  test "requests stickiness, consumes incremental history, and evicts a closed Workflow" do
    cache = start_supervised!({WorkflowCache, max_size: 2})

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    options = worker_options(cache, responder)

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)

    assert_receive {:rpc, :respond_workflow_task_completed, first_request}
    assert first_request.sticky_attributes.worker_task_queue.name == "test/sticky"
    assert first_request.sticky_attributes.worker_task_queue.normal_name == "test"
    assert first_request.sticky_attributes.worker_task_queue.kind == :TASK_QUEUE_KIND_STICKY
    assert %{size: 1, misses: 1} = WorkflowCache.status(cache)

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(timer_delta(), 8, 3), options)

    assert_receive {:rpc, :respond_workflow_task_completed, second_request}
    assert second_request.sticky_attributes == nil

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] =
             second_request.commands

    assert %{size: 0, hits: 1} = WorkflowCache.status(cache)
  end

  test "does not retain cache state when the server requests a history reset" do
    cache = start_supervised!({WorkflowCache, max_size: 2})

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{reset_history_event_id: 2}}
    end

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{reset_history_event_id: 2}} =
             Workflow.execute(task(base_events(), 3, 0), worker_options(cache, responder))

    assert_receive {:rpc, :respond_workflow_task_completed, request}
    assert request.sticky_attributes
    assert %{size: 0} = WorkflowCache.status(cache)
  end

  test "drops cache state when Workflow Task completion has an ambiguous RPC failure" do
    cache = start_supervised!({WorkflowCache, max_size: 2})

    responder = fn
      %{rpc: :respond_workflow_task_completed} -> {:error, :unavailable}
    end

    assert {:error, :unavailable} =
             Workflow.execute(task(base_events(), 3, 0), worker_options(cache, responder))

    assert_receive {:rpc, :respond_workflow_task_completed, _request}
    assert %{size: 0} = WorkflowCache.status(cache)
  end

  test "fetches complete durable history when a sticky task has no cache entry" do
    cache = start_supervised!({WorkflowCache, max_size: 1})
    full_events = base_events() ++ timer_delta()

    responder = fn
      %{rpc: :get_workflow_execution_history} ->
        {:ok,
         %WS.GetWorkflowExecutionHistoryResponse{
           history: %History{events: full_events},
           next_page_token: <<>>
         }}

      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(
               task(timer_delta(), 8, 3),
               worker_options(cache, responder)
             )

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: <<>>}}

    assert_receive {:rpc, :respond_workflow_task_completed, request}
    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = request.commands
  end

  test "concurrent Queries remain correct while one task reserves the cached index" do
    cache = start_supervised!({WorkflowCache, max_size: 1})
    query_calls = start_supervised!({Agent, fn -> 0 end})
    owner = self()
    full_events = base_events() ++ timer_started_delta()

    responder = fn
      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}

      %{rpc: :get_workflow_execution_history} ->
        {:ok,
         %WS.GetWorkflowExecutionHistoryResponse{
           history: %History{events: full_events},
           next_page_token: <<>>
         }}

      %{rpc: :respond_query_task_completed} ->
        case Agent.get_and_update(query_calls, fn count -> {count, count + 1} end) do
          0 ->
            send(owner, {:query_cache_reserved, self()})

            receive do
              :release_query -> {:ok, %WS.RespondQueryTaskCompletedResponse{}}
            after
              5_000 -> {:error, :query_release_timeout}
            end

          1 ->
            {:ok, %WS.RespondQueryTaskCompletedResponse{}}
        end
    end

    options = worker_options(cache, responder)

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(base_events(), 3, 0), options)

    query_task = %{
      task(timer_started_delta(), 0, 3)
      | query: %WorkflowQuery{query_type: "status", query_args: encode([])}
    }

    first = Task.async(fn -> Workflow.execute(query_task, options) end)
    assert_receive {:query_cache_reserved, first_executor}, 1_000

    second = Task.async(fn -> Workflow.execute(query_task, options) end)

    assert {:ok, %WS.RespondQueryTaskCompletedResponse{}} = Task.await(second, 2_000)
    send(first_executor, :release_query)
    assert {:ok, %WS.RespondQueryTaskCompletedResponse{}} = Task.await(first, 2_000)

    assert_receive {:rpc, :get_workflow_execution_history, _request}

    for _ <- 1..2 do
      assert_receive {:rpc, :respond_query_task_completed, query_response}
      assert query_response.completed_type == :QUERY_RESULT_TYPE_ANSWERED

      assert DataConverter.decode(DataConverter.Default, query_response.query_result) == [
               :waiting
             ]
    end

    assert %{hits: 1, misses: 2, size: 1} = WorkflowCache.status(cache)
  end

  test "reconstructs a cache miss from every durable history page" do
    cache = start_supervised!({WorkflowCache, max_size: 1})
    page = start_supervised!({Agent, fn -> 0 end})

    responder = fn
      %{rpc: :get_workflow_execution_history} ->
        case Agent.get_and_update(page, fn current -> {current, current + 1} end) do
          0 ->
            {:ok,
             %WS.GetWorkflowExecutionHistoryResponse{
               history: %History{events: base_events()},
               next_page_token: "page-2"
             }}

          1 ->
            {:ok,
             %WS.GetWorkflowExecutionHistoryResponse{
               history: %History{events: timer_delta()},
               next_page_token: <<>>
             }}
        end

      %{rpc: :respond_workflow_task_completed} ->
        {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
    end

    assert {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} =
             Workflow.execute(task(timer_delta(), 8, 3), worker_options(cache, responder))

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: <<>>}}

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: "page-2"}}

    assert_receive {:rpc, :respond_workflow_task_completed, request}
    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = request.commands
  end

  defp worker_options(cache, responder) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }

    [
      id: "worker-id",
      connection: connection,
      namespace: "default",
      task_queue: "test",
      workflows: %{"timer-workflow" => TimerWorkflow},
      workflow_cache: cache,
      sticky_execution: true,
      sticky_task_queue: "test/sticky"
    ]
  end

  defp task(events, started_event_id, previous_started_event_id) do
    %WS.PollWorkflowTaskQueueResponse{
      task_token: "task-token-#{started_event_id}",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "timer-workflow"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      previous_started_event_id: previous_started_event_id,
      started_event_id: started_event_id,
      attempt: 1,
      history: %History{events: events},
      queries: %{}
    }
  end

  defp base_events(args \\ []) do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "timer-workflow"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(args),
          attempt: 1,
          first_execution_run_id: "run-id",
          original_execution_run_id: "run-id"
        }
      ),
      event(
        2,
        :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        :workflow_task_scheduled_event_attributes,
        %V1.WorkflowTaskScheduledEventAttributes{}
      ),
      workflow_task_started(3)
    ]
  end

  defp timer_started_delta do
    [
      event(
        4,
        :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        :workflow_task_completed_event_attributes,
        %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 3}
      ),
      event(
        5,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: "timer-1",
          start_to_fire_timeout: Duration.to_proto({1, :hour})
        }
      )
    ]
  end

  defp timer_delta do
    [
      event(
        4,
        :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
        :workflow_task_completed_event_attributes,
        %V1.WorkflowTaskCompletedEventAttributes{started_event_id: 3}
      ),
      event(
        5,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: "timer-1",
          start_to_fire_timeout: Duration.to_proto({1, :hour})
        }
      ),
      event(
        6,
        :EVENT_TYPE_TIMER_FIRED,
        :timer_fired_event_attributes,
        %V1.TimerFiredEventAttributes{timer_id: "timer-1", started_event_id: 5}
      ),
      event(
        7,
        :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        :workflow_task_scheduled_event_attributes,
        %V1.WorkflowTaskScheduledEventAttributes{}
      ),
      workflow_task_started(8)
    ]
  end

  defp workflow_task_started(id) do
    event(
      id,
      :EVENT_TYPE_WORKFLOW_TASK_STARTED,
      :workflow_task_started_event_attributes,
      %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
    )
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{event_id: id, event_type: type, attributes: {field, attrs}}
  end

  defp encode(values), do: DataConverter.encode(DataConverter.Default, values)

  defp decode(payloads), do: DataConverter.decode(DataConverter.Default, payloads)
end
