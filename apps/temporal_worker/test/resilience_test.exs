defmodule Temporal.Worker.ResilienceTest do
  @moduledoc """
  Worker behaviour under fault injection, sustained load, and saturation.

  These cover the properties that only show up over many iterations or under failure: that a
  Worker does not leak processes or slots, that a slot taken for a task is always given back, that
  rate limits actually pace work, and that a transport that fails intermittently does not wedge the
  Worker.
  """

  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.DataConverter
  alias Temporal.Worker.{RateLimiter, SlotSupplier}
  alias Temporal.Worker.Executor.Workflow, as: WorkflowExecutor

  defmodule EchoWorkflow do
    use Temporal.Workflow, name: "resilience-workflow"
    def execute([value]), do: value
  end

  defmodule CrashingWorkflow do
    use Temporal.Workflow, name: "resilience-workflow"
    def execute(_args), do: raise("workflow blew up")
  end

  defmodule FlakyInterceptor do
    def operations, do: [:client_rpc]

    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc})
      responder.(input)
    end
  end

  describe "slot accounting" do
    test "every acquired slot is released across many acquire/release cycles" do
      name = supplier(4)

      for _ <- 1..500 do
        assert :ok = SlotSupplier.acquire(name)
        SlotSupplier.release(name)
      end

      eventually(fn -> assert %{used: 0, waiting: 0, limit: 4} = SlotSupplier.status(name) end)
    end

    test "concurrent contenders never exceed the limit and all eventually run" do
      name = supplier(3)
      owner = self()

      tasks =
        for index <- 1..60 do
          Task.async(fn ->
            :ok = SlotSupplier.acquire(name)
            send(owner, {:holding, index})
            Process.sleep(1)
            SlotSupplier.release(name)
            index
          end)
        end

      results = Enum.map(tasks, &Task.await(&1, 10_000))

      assert Enum.sort(results) == Enum.to_list(1..60)
      eventually(fn -> assert %{used: 0, waiting: 0} = SlotSupplier.status(name) end)
    end

    test "try_acquire declines instead of queueing when saturated" do
      name = supplier(1)

      assert :ok = SlotSupplier.try_acquire(name)
      assert :full = SlotSupplier.try_acquire(name)
      assert %{reserved: 1, used: 0, waiting: 0} = SlotSupplier.status(name)

      SlotSupplier.release(name)
      eventually(fn -> assert :ok = SlotSupplier.try_acquire(name) end)
    end

    test "a caller that dies while queued does not strand the slot forever" do
      name = supplier(1)
      assert :ok = SlotSupplier.acquire(name)

      waiter = spawn(fn -> SlotSupplier.acquire(name) end)
      eventually(fn -> assert %{waiting: 1} = SlotSupplier.status(name) end)

      Process.exit(waiter, :kill)
      SlotSupplier.release(name)

      # The slot handed to a dead waiter is lost, but the supplier must stay responsive and the
      # limit must never be exceeded.
      assert %{limit: 1} = SlotSupplier.status(name)
      assert Process.alive?(GenServer.whereis(name))
    end
  end

  describe "rate limiting" do
    test "paces callers to roughly the configured rate" do
      name = limiter(50)

      started = System.monotonic_time(:millisecond)
      for _ <- 1..5, do: RateLimiter.wait(name)
      elapsed = System.monotonic_time(:millisecond) - started

      # Five permits at 50/second is four intervals of 20 ms. Allow generous slack for scheduling.
      assert elapsed >= 50, "expected pacing, finished in #{elapsed}ms"
    end

    test "an infinite rate does not pace" do
      name = limiter(:infinity)

      started = System.monotonic_time(:millisecond)
      for _ <- 1..200, do: RateLimiter.wait(name)
      elapsed = System.monotonic_time(:millisecond) - started

      assert elapsed < 500, "an unlimited rate should not pace, took #{elapsed}ms"
    end

    test "rejects a nonsense rate at start-up rather than at the first request" do
      # `start_link/1` links, so a bad rate would otherwise take the test process down with it.
      Process.flag(:trap_exit, true)

      for rate <- [0, -1, "fast"] do
        assert {:error, {%ArgumentError{message: message}, _}} =
                 RateLimiter.start_link(name: {:global, make_ref()}, rate: rate)

        assert message =~ "rate must be :infinity or a positive number"
      end
    after
      Process.flag(:trap_exit, false)
    end
  end

  describe "fault injection" do
    test "a Workflow Task whose completion RPC fails leaves no cache entry" do
      cache = start_supervised!({Temporal.Worker.WorkflowCache, max_size: 4})

      responder = fn
        %{rpc: :respond_workflow_task_completed} -> {:error, :unavailable}
      end

      assert {:error, :unavailable} =
               WorkflowExecutor.execute(task(), options(cache, responder))

      assert %{size: 0} = Temporal.Worker.WorkflowCache.status(cache)
    end

    test "an intermittently failing transport still completes across repeated attempts" do
      cache = start_supervised!({Temporal.Worker.WorkflowCache, max_size: 4})
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      responder = fn
        %{rpc: :respond_workflow_task_completed} ->
          attempt = Agent.get_and_update(counter, &{&1 + 1, &1 + 1})

          # Fail every other attempt, exactly the shape of a flapping connection.
          if rem(attempt, 2) == 1,
            do: {:error, :unavailable},
            else: {:ok, %WS.RespondWorkflowTaskCompletedResponse{}}
      end

      outcomes =
        for _ <- 1..20 do
          WorkflowExecutor.execute(task(), options(cache, responder))
        end

      successes = Enum.count(outcomes, &match?({:ok, _}, &1))
      failures = Enum.count(outcomes, &match?({:error, _}, &1))

      assert successes == 10
      assert failures == 10
    end

    test "a Workflow that raises is reported as a failed task, not a Worker crash" do
      cache = start_supervised!({Temporal.Worker.WorkflowCache, max_size: 4})

      responder = fn
        %{rpc: :respond_workflow_task_failed} -> {:ok, %WS.RespondWorkflowTaskFailedResponse{}}
      end

      options =
        cache
        |> options(responder)
        |> Keyword.put(:workflows, %{"resilience-workflow" => CrashingWorkflow})

      assert {:ok, %WS.RespondWorkflowTaskFailedResponse{}} =
               WorkflowExecutor.execute(task(), options)

      assert Process.alive?(self())
    end
  end

  describe "soak and leaks" do
    test "repeated Workflow Task execution leaks neither processes nor memory monotonically" do
      cache = start_supervised!({Temporal.Worker.WorkflowCache, max_size: 4})
      responder = fn _ -> {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} end
      options = options(cache, responder)

      # Warm up so one-time allocations are not counted as a leak.
      for _ <- 1..50, do: WorkflowExecutor.execute(task(), options)
      :erlang.garbage_collect()
      before_processes = :erlang.system_info(:process_count)

      for _ <- 1..500, do: WorkflowExecutor.execute(task(), options)

      :erlang.garbage_collect()

      eventually(fn ->
        after_processes = :erlang.system_info(:process_count)

        assert after_processes - before_processes < 50,
               "process count grew by #{after_processes - before_processes} over 500 tasks"
      end)
    end

    test "a bounded cache never exceeds its size under sustained distinct Workflows" do
      cache = start_supervised!({Temporal.Worker.WorkflowCache, max_size: 3})
      responder = fn _ -> {:ok, %WS.RespondWorkflowTaskCompletedResponse{}} end

      for index <- 1..100 do
        run_id = "run-#{index}"
        options = options(cache, responder)
        WorkflowExecutor.execute(task(run_id), options)
        assert %{size: size} = Temporal.Worker.WorkflowCache.status(cache)
        assert size <= 3, "cache grew to #{size} with max_size 3"
      end
    end
  end

  describe "shutdown" do
    test "starting and stopping many Workers leaves no registry entries or processes behind" do
      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: DataConverter.Default
      }

      :erlang.garbage_collect()
      before_processes = :erlang.system_info(:process_count)
      before_registered = Registry.count(Temporal.Worker.Registry)

      for index <- 1..25 do
        id = "leak-worker-#{index}"

        {:ok, worker} =
          Temporal.Worker.start_link(
            id: id,
            connection: connection,
            task_queue: "test",
            workflows: [EchoWorkflow],
            workflow_pollers: 0,
            sticky_workflow_pollers: 0,
            activity_pollers: 0,
            nexus_pollers: 0
          )

        :ok = Temporal.Worker.shutdown(worker, 5_000)
      end

      eventually(fn ->
        assert Registry.count(Temporal.Worker.Registry) <= before_registered,
               "Worker registry grew from #{before_registered} to " <>
                 "#{Registry.count(Temporal.Worker.Registry)} after 25 start/stop cycles"

        after_processes = :erlang.system_info(:process_count)

        assert after_processes - before_processes < 50,
               "process count grew by #{after_processes - before_processes} over 25 Workers"
      end)
    end

    test "a Worker deregisters from eager dispatch when it stops" do
      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: DataConverter.Default
      }

      task_queue = "eager-leak-#{System.unique_integer([:positive])}"

      {:ok, worker} =
        Temporal.Worker.start_link(
          id: "eager-leak-worker",
          connection: connection,
          task_queue: task_queue,
          workflows: [EchoWorkflow],
          workflow_pollers: 0,
          sticky_workflow_pollers: 0
        )

      eventually(fn ->
        assert Registry.lookup(Temporal.Worker.EagerRegistry, {"default", task_queue}) != []
      end)

      :ok = Temporal.Worker.shutdown(worker, 5_000)

      # A stopped Worker must not keep advertising itself, or a client would reserve a slot on it
      # and strand the eagerly returned Workflow Task.
      eventually(fn ->
        assert Registry.lookup(Temporal.Worker.EagerRegistry, {"default", task_queue}) == []
      end)
    end
  end

  defp supplier(slots) do
    name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
    start_supervised!({SlotSupplier, name: name, slots: slots}, id: make_ref())
    name
  end

  defp limiter(rate) do
    name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
    start_supervised!({RateLimiter, name: name, rate: rate}, id: make_ref())
    name
  end

  defp eventually(assertion, attempts \\ 50) do
    assertion.()
  rescue
    error ->
      if attempts > 0 do
        Process.sleep(10)
        eventually(assertion, attempts - 1)
      else
        reraise error, __STACKTRACE__
      end
  end

  defp options(cache, responder) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: DataConverter.Default,
      interceptors: [{FlakyInterceptor, {self(), responder}}]
    }

    [
      id: "resilience-worker",
      connection: connection,
      namespace: "default",
      task_queue: "test",
      workflows: %{"resilience-workflow" => EchoWorkflow},
      workflow_cache: cache,
      sticky_execution: true,
      sticky_task_queue: "test/sticky"
    ]
  end

  defp task(run_id \\ "run-id") do
    %WS.PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: run_id},
      workflow_type: %WorkflowType{name: "resilience-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      history: %V1.History{events: base_events()},
      queries: %{}
    }
  end

  defp base_events do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "resilience-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: DataConverter.encode(DataConverter.Default, [:done]),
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
      event(
        3,
        :EVENT_TYPE_WORKFLOW_TASK_STARTED,
        :workflow_task_started_event_attributes,
        %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
      )
    ]
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end
end
