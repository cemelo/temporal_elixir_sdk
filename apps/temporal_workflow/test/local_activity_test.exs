defmodule Temporal.Workflow.LocalActivityTest do
  @moduledoc """
  Local Activity semantics: execution outside the Workflow scheduler, marker recording, replay
  without re-running user code, retry and backoff, timeouts, cancellation, and Worker slots.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.{DataConverter, Duration}
  alias Temporal.Failure.{ApplicationError, CancelledError, TimeoutError}
  alias Temporal.Workflow.LocalActivity.Context, as: LocalContext
  alias Temporal.Workflow.Runtime

  defmodule Activities do
    use Temporal.Activity, name: "local-activity"

    def execute([:echo, value]), do: value

    def execute([:report, owner]) do
      send(owner, {:executed, self(), LocalContext.current!()})
      :reported
    end

    def execute([:fail_always, owner]) do
      send(owner, {:attempt, LocalContext.attempt()})
      raise %ApplicationError{message: "always fails", type: "Boom"}
    end

    def execute([:fail_until, owner, attempts]) do
      attempt = LocalContext.attempt()
      send(owner, {:attempt, attempt})

      if attempt < attempts,
        do: raise(%ApplicationError{message: "not yet", type: "Boom"}),
        else: {:succeeded_on, attempt}
    end

    def execute([:non_retryable, owner]) do
      send(owner, {:attempt, LocalContext.attempt()})
      raise %ApplicationError{message: "fatal", type: "Boom", non_retryable: true}
    end

    def execute([:hang]), do: Process.sleep(:infinity)

    def execute([:sleep_then_echo, milliseconds, value]) do
      Process.sleep(milliseconds)
      value
    end

    def execute([:report_and_hang, owner]) do
      send(owner, {:running, self()})
      Process.sleep(:infinity)
    end

    def execute([:touch_workflow_api]) do
      try do
        Temporal.Workflow.info()
        :reached_workflow
      rescue
        _ -> :isolated
      end
    end

    def execute([:heartbeat, owner]) do
      previous = LocalContext.heartbeat_details()
      LocalContext.heartbeat([LocalContext.attempt()])
      send(owner, {:heartbeat_seen, previous})
      if LocalContext.attempt() < 2, do: raise(%ApplicationError{message: "retry"}), else: :ok
    end
  end

  defmodule LocalWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([args, options]) do
      Temporal.Workflow.execute_local_activity(
        Temporal.Workflow.LocalActivityTest.Activities,
        args,
        options
      )
    end
  end

  defmodule RescuingWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([args, options]) do
      Temporal.Workflow.execute_local_activity(
        Temporal.Workflow.LocalActivityTest.Activities,
        args,
        options
      )
    rescue
      error -> {:rescued, error.__struct__, Exception.message(error)}
    end
  end

  defmodule MixedLocalActivitiesWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([owner]) do
      a =
        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          [:fail_always, owner],
          schedule_to_close_timeout: {1, :hour},
          retry_policy: %{initial_interval: 100_000, maximum_interval: 100_000},
          id: "local-a"
        )

      b =
        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          [:echo, "done"],
          schedule_to_close_timeout: {1, :hour},
          id: "local-b"
        )

      Temporal.Workflow.await_all([a, b])
    end
  end

  defmodule AbandoningWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([args, options]) do
      Temporal.Workflow.start_local_activity(
        Temporal.Workflow.LocalActivityTest.Activities,
        args,
        options
      )

      :finished
    end
  end

  defmodule FailingWithPendingWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([args, options]) do
      Temporal.Workflow.start_local_activity(
        Temporal.Workflow.LocalActivityTest.Activities,
        args,
        options
      )

      Temporal.Workflow.fail_workflow(%Temporal.Failure.ApplicationError{
        message: "giving up",
        type: "GaveUp"
      })
    end
  end

  defmodule TwoLocalActivitiesWorkflow do
    use Temporal.Workflow, name: "local-activity-workflow"

    def execute([args, options]) do
      first =
        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          args,
          Keyword.put(options, :id, "local-a")
        )

      second =
        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          args,
          Keyword.put(options, :id, "local-b")
        )

      Temporal.Workflow.await_all([first, second])
    end
  end

  describe "execution and marker recording" do
    test "runs the Activity and records its result in a marker" do
      assert {:ok, result} = run([[:echo, "hello"], timeout()])

      assert [marker, complete] = result.commands
      assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER
      attrs = attributes(marker)
      assert attrs.marker_name == "LocalActivity"
      assert decode(attrs.details["id"]) == ["local-1"]

      assert [%{"status" => "completed", "attempts" => 1, "result" => "hello"}] =
               decode(attrs.details["data"])

      assert complete_result(complete) == "hello"
    end

    test "runs outside the Workflow process and cannot reach the Workflow API" do
      owner = self()
      assert {:ok, result} = run([[:report, owner], timeout()])

      assert_receive {:executed, activity_pid, context}
      refute activity_pid == self()
      assert context.activity_id == "local-1"
      assert context.activity_type == "local-activity"
      assert context.local?
      assert complete_result(List.last(result.commands)) == :reported

      assert {:ok, isolated} = run([[:touch_workflow_api], timeout()])
      assert complete_result(List.last(isolated.commands)) == :isolated
    end

    test "records one marker per local Activity in call order" do
      assert {:ok, result} =
               Runtime.run(
                 TwoLocalActivitiesWorkflow,
                 task(),
                 base_events([[:echo, "v"], timeout()]),
                 runtime_options()
               )

      assert [first, second, _complete] = result.commands
      assert decode(attributes(first).details["id"]) == ["local-a"]
      assert decode(attributes(second).details["id"]) == ["local-b"]
    end
  end

  describe "replay" do
    test "replays a recorded result without running user code" do
      owner = self()
      assert {:ok, first} = run([[:report, owner], timeout()])
      assert_receive {:executed, _pid, _context}

      marker = marker_event(4, List.first(first.commands))

      assert {:ok, replayed} =
               Runtime.run(
                 LocalWorkflow,
                 replay_task(5),
                 base_events([[:report, owner], timeout()]) ++ [marker, workflow_task_started(5)],
                 runtime_options()
               )

      assert [complete] = replayed.commands
      assert complete_result(complete) == :reported
      refute_received {:executed, _pid, _context}
    end

    test "replays a recorded failure as the same error without running user code" do
      owner = self()

      assert {:ok, first} =
               run([[:non_retryable, owner], timeout()], RescuingWorkflow)

      assert_receive {:attempt, 1}

      marker = marker_event(4, List.first(first.commands))

      assert {:ok, replayed} =
               Runtime.run(
                 RescuingWorkflow,
                 replay_task(5),
                 base_events([[:non_retryable, owner], timeout()]) ++
                   [marker, workflow_task_started(5)],
                 runtime_options()
               )

      assert complete_result(List.last(replayed.commands)) ==
               {:rescued, ApplicationError, "fatal"}

      refute_received {:attempt, _}
    end
  end

  describe "retry and backoff" do
    test "retries until the Activity succeeds and records the attempt count" do
      owner = self()

      options = timeout() ++ [retry_policy: %{initial_interval: 1, maximum_interval: 2}]

      assert {:ok, result} = run([[:fail_until, owner, 3], options])

      assert_receive {:attempt, 1}
      assert_receive {:attempt, 2}
      assert_receive {:attempt, 3}
      refute_received {:attempt, 4}

      assert [%{"status" => "completed", "attempts" => 3, "result" => {:succeeded_on, 3}}] =
               decode(attributes(List.first(result.commands)).details["data"])
    end

    test "stops at maximum_attempts and records the failure" do
      owner = self()

      options =
        timeout() ++
          [retry_policy: %{initial_interval: 1, maximum_interval: 2, maximum_attempts: 2}]

      assert {:ok, result} = run([[:fail_always, owner], options], RescuingWorkflow)

      assert_receive {:attempt, 1}
      assert_receive {:attempt, 2}
      refute_received {:attempt, 3}

      assert [%{"status" => "failed", "attempts" => 2}] =
               decode(attributes(List.first(result.commands)).details["data"])

      assert complete_result(List.last(result.commands)) ==
               {:rescued, ApplicationError, "always fails"}
    end

    test "does not retry a non-retryable failure" do
      owner = self()
      options = timeout() ++ [retry_policy: %{initial_interval: 1}]

      assert {:ok, _result} = run([[:non_retryable, owner], options], RescuingWorkflow)

      assert_receive {:attempt, 1}
      refute_received {:attempt, 2}
    end

    test "does not retry an error type listed as non-retryable" do
      owner = self()

      options =
        timeout() ++
          [retry_policy: %{initial_interval: 1, non_retryable_error_types: ["Boom"]}]

      assert {:ok, _result} = run([[:fail_always, owner], options], RescuingWorkflow)

      assert_receive {:attempt, 1}
      refute_received {:attempt, 2}
    end

    test "hands heartbeat details recorded by one attempt to the next" do
      owner = self()
      options = timeout() ++ [retry_policy: %{initial_interval: 1}]

      assert {:ok, _result} = run([[:heartbeat, owner], options])

      assert_receive {:heartbeat_seen, []}
      assert_receive {:heartbeat_seen, [1]}
    end

    test "a backoff longer than the Workflow Task can absorb yields a timer instead of sleeping" do
      owner = self()

      started = System.monotonic_time(:millisecond)

      assert {:ok, result} =
               run([[:fail_always, owner], long_backoff_options()], LocalWorkflow)

      elapsed = System.monotonic_time(:millisecond) - started

      assert_receive {:attempt, 1}
      refute_received {:attempt, 2}

      assert elapsed < 5_000
      assert result.blocked?

      assert [timer] = result.commands
      assert timer.command_type == :COMMAND_TYPE_START_TIMER

      attrs = attributes(timer)
      assert attrs.timer_id == "local-1/backoff/1"
      assert attrs.start_to_fire_timeout == Duration.to_proto(100_000)
    end

    test "resumes at the next attempt once the backoff timer fires" do
      owner = self()
      options = [schedule_to_close_timeout: {1, :hour}] ++ [retry_policy: succeed_on_second()]

      assert {:ok, replayed} =
               Runtime.run(
                 LocalWorkflow,
                 replay_task(7),
                 base_events([[:fail_until, owner, 2], options]) ++
                   backoff_timer_events(4, "local-1/backoff/1") ++ [workflow_task_started(7)],
                 runtime_options()
               )

      assert_receive {:attempt, 2}
      refute_received {:attempt, 1}

      assert [marker, _complete] = replayed.commands
      assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER

      assert [%{"status" => "completed", "attempts" => 2}] =
               decode(attributes(marker).details["data"])
    end

    test "yields again when the next backoff is also too long" do
      owner = self()

      assert {:ok, result} =
               Runtime.run(
                 LocalWorkflow,
                 replay_task(7),
                 base_events([[:fail_always, owner], long_backoff_options()]) ++
                   backoff_timer_events(4, "local-1/backoff/1") ++ [workflow_task_started(7)],
                 runtime_options()
               )

      assert_receive {:attempt, 2}
      assert result.blocked?

      assert [timer] = result.commands
      assert attributes(timer).timer_id == "local-1/backoff/2"
    end

    test "the first yield lands on the attempt that actually exceeded the threshold" do
      owner = self()

      assert {:ok, result} =
               run([[:fail_always, owner], late_yield_options()], LocalWorkflow)

      assert_receive {:attempt, 1}
      assert_receive {:attempt, 2}
      assert result.blocked?

      assert [timer] = result.commands
      assert attributes(timer).timer_id == "local-1/backoff/3"
    end

    test "a Workflow that yielded past attempt 1 replays without a determinism error" do
      owner = self()

      assert {:ok, result} =
               Runtime.run(
                 LocalWorkflow,
                 replay_task(7),
                 base_events([[:fail_until, owner, 4], late_yield_options()]) ++
                   backoff_timer_events(4, "local-1/backoff/3") ++ [workflow_task_started(7)],
                 runtime_options()
               )

      assert_receive {:attempt, 4}
      refute_received {:attempt, 1}

      assert [marker, _complete] = result.commands
      assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER

      assert [%{"status" => "completed", "attempts" => 4}] =
               decode(attributes(marker).details["data"])
    end

    test "failing the Workflow with an Activity still pending emits only real commands" do
      owner = self()

      assert {:ok, result} =
               run([[:fail_always, owner], long_backoff_options()], FailingWithPendingWorkflow)

      for command <- result.commands do
        assert %Temporal.Api.Command.V1.Command{} = command,
               "a non-Command leaked into the command list: #{inspect(command)}"
      end

      assert is_binary(
               Protobuf.encode(
                 %Temporal.Api.Workflowservice.V1.RespondWorkflowTaskCompletedRequest{
                   commands: result.commands
                 }
               )
             )

      assert Enum.any?(
               result.commands,
               &(&1.command_type == :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION)
             )
    end

    test "a replay of the yield runs no user code" do
      owner = self()

      assert {:ok, result} =
               Runtime.run(
                 LocalWorkflow,
                 replay_task(7),
                 base_events([[:fail_always, owner], long_backoff_options()]) ++
                   backoff_timer_events(4, "local-1/backoff/1") ++
                   backoff_timer_events(6, "local-1/backoff/2", fired?: false) ++
                   [workflow_task_started(7)],
                 runtime_options()
               )

      assert result.blocked?
      assert result.commands == []
      refute_received {:attempt, _}
    end

    test "a yielding Activity keeps call order alongside one that completes" do
      owner = self()

      assert {:ok, result} =
               Runtime.run(
                 MixedLocalActivitiesWorkflow,
                 task(),
                 base_events([owner]),
                 runtime_options()
               )

      assert [first, second] = result.commands
      assert first.command_type == :COMMAND_TYPE_START_TIMER
      assert attributes(first).timer_id == "local-a/backoff/1"
      assert second.command_type == :COMMAND_TYPE_RECORD_MARKER
      assert decode(attributes(second).details["id"]) == ["local-b"]
    end

    test "a Workflow that finishes while an Activity is backing off records no timer" do
      owner = self()

      assert {:ok, result} =
               Runtime.run(
                 AbandoningWorkflow,
                 task(),
                 base_events([[:fail_always, owner], long_backoff_options()]),
                 runtime_options()
               )

      assert [complete] = result.commands
      assert complete.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
    end

    test "a backoff within the threshold still retries normally" do
      owner = self()

      options =
        timeout() ++
          [
            retry_policy: %{initial_interval: 1, maximum_interval: 2},
            local_retry_threshold: 5_000
          ]

      assert {:ok, _result} = run([[:fail_until, owner, 2], options])

      assert_receive {:attempt, 1}
      assert_receive {:attempt, 2}
    end

    test "the threshold is configurable" do
      owner = self()

      options =
        timeout() ++
          [
            retry_policy: %{initial_interval: 50, maximum_interval: 50},
            local_retry_threshold: 10
          ]

      assert {:ok, _result} = run([[:fail_always, owner], options], RescuingWorkflow)

      assert_receive {:attempt, 1}
      refute_received {:attempt, 2}
    end
  end

  describe "timeouts" do
    test "start-to-close kills an attempt that overruns" do
      options = [start_to_close_timeout: 50, retry_policy: %{maximum_attempts: 1}]

      assert {:ok, result} = run([[:hang], options], RescuingWorkflow)

      assert {:rescued, TimeoutError, message} = complete_result(List.last(result.commands))
      assert message =~ "start-to-close"
    end

    test "schedule-to-close bounds the whole retry sequence" do
      owner = self()

      options = [
        start_to_close_timeout: {5, :second},
        schedule_to_close_timeout: 120,
        retry_policy: %{initial_interval: 40, backoff_coefficient: 1.0, maximum_interval: 40}
      ]

      assert {:ok, result} = run([[:fail_always, owner], options], RescuingWorkflow)

      assert {:rescued, TimeoutError, message} = complete_result(List.last(result.commands))
      assert message =~ "schedule-to-close"

      assert [%{"status" => "failed"}] =
               decode(attributes(List.first(result.commands)).details["data"])
    end

    test "requires a start-to-close or schedule-to-close timeout" do
      assert {:error, {:error, %ArgumentError{} = error}, _stacktrace} =
               run([[:echo, "x"], []])

      assert Exception.message(error) =~
               ":start_to_close_timeout or :schedule_to_close_timeout"
    end
  end

  describe "Worker slots" do
    test "acquires and releases a slot around execution" do
      owner = self()

      hooks = %{
        acquire: fn -> send(owner, :slot_acquired) end,
        release: fn -> send(owner, :slot_released) end
      }

      options = Keyword.put(runtime_options(), :local_activity_hooks, hooks)

      assert {:ok, _result} =
               Runtime.run(
                 LocalWorkflow,
                 task(),
                 base_events([[:echo, "x"], timeout()]),
                 options
               )

      assert_receive :slot_acquired
      assert_receive :slot_released
    end

    test "releases the slot when the Activity fails" do
      owner = self()

      hooks = %{
        acquire: fn -> send(owner, :slot_acquired) end,
        release: fn -> send(owner, :slot_released) end
      }

      options = Keyword.put(runtime_options(), :local_activity_hooks, hooks)

      activity_options =
        timeout() ++ [retry_policy: %{initial_interval: 1, maximum_attempts: 1}]

      assert {:ok, _result} =
               Runtime.run(
                 RescuingWorkflow,
                 task(),
                 base_events([[:non_retryable, owner], activity_options]),
                 options
               )

      assert_receive :slot_acquired
      assert_receive :slot_released
    end

    test "runs a Worker-supplied setup hook inside the Activity process" do
      owner = self()

      hooks = %{
        setup: fn context ->
          send(owner, {:setup, self(), context.activity_id})
          fn -> send(owner, :teardown) end
        end
      }

      options = Keyword.put(runtime_options(), :local_activity_hooks, hooks)

      assert {:ok, _result} =
               Runtime.run(
                 LocalWorkflow,
                 task(),
                 base_events([[:echo, "x"], timeout()]),
                 options
               )

      assert_receive {:setup, setup_pid, "local-1"}
      refute setup_pid == self()
      assert_receive :teardown
    end
  end

  describe "cancellation" do
    test "a cancelled Workflow stops retrying between attempts" do
      owner = self()

      options =
        timeout() ++ [retry_policy: %{initial_interval: 1, maximum_interval: 1}]

      cancellation =
        event(
          4,
          :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
          :workflow_execution_cancel_requested_event_attributes,
          %V1.WorkflowExecutionCancelRequestedEventAttributes{}
        )

      history =
        base_events([[:fail_always, owner], options]) ++ [cancellation, workflow_task_started(5)]

      assert {:ok, result} =
               Runtime.run(RescuingWorkflow, replay_task(5), history, runtime_options())

      assert_receive {:attempt, 1}
      refute_received {:attempt, 3}

      assert [%{"status" => "cancelled"}] =
               decode(attributes(List.first(result.commands)).details["data"])

      assert {:rescued, CancelledError, _message} = complete_result(List.last(result.commands))
    end
  end

  describe "draining a yielded Activity on the blocked path" do
    defmodule YieldingThenBlockingWorkflow do
      use Temporal.Workflow, name: "local-activity-workflow"

      def execute([args, options]) do
        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          args,
          options
        )

        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "answers instead of letting the block throw escape" do
      owner = self()

      assert {:ok, result} =
               run([[:fail_always, owner], long_backoff_options()], YieldingThenBlockingWorkflow)

      assert result.blocked?

      assert [timer] = result.commands
      assert timer.command_type == :COMMAND_TYPE_START_TIMER
      assert attributes(timer).timer_id == "local-1/backoff/1"
    end
  end

  describe "a second recorded backoff round whose timer has already fired" do
    test "resumes rather than blocking on an event that already happened" do
      owner = self()

      history =
        base_events([[:fail_until, owner, 3], late_yield_options()]) ++
          backoff_timer_events(4, "local-1/backoff/1") ++
          [workflow_task_started(7)] ++
          backoff_timer_events(8, "local-1/backoff/2") ++
          [workflow_task_started(11)]

      assert {:ok, result} =
               Runtime.run(LocalWorkflow, replay_task(11), history, runtime_options())

      assert_receive {:attempt, 3}
      refute_received {:attempt, 1}

      assert [marker, complete] = result.commands
      assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER

      assert [%{"status" => "completed", "attempts" => 3}] =
               decode(attributes(marker).details["data"])

      assert complete.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
    end

    test "replays the resumed round against its own recorded marker" do
      owner = self()

      history =
        base_events([[:fail_until, owner, 2], long_backoff_options()]) ++
          backoff_timer_events(4, "local-1/backoff/1") ++
          [workflow_task_started(7)]

      assert {:ok, live} = Runtime.run(LocalWorkflow, replay_task(7), history, runtime_options())
      assert_receive {:attempt, 2}

      [marker, _complete] = live.commands

      replay_history =
        history ++ [marker_event(8, marker), workflow_task_started(9)]

      assert {:ok, replayed} =
               Runtime.run(LocalWorkflow, replay_task(9), replay_history, runtime_options())

      refute_received {:attempt, _}
      assert [complete] = replayed.commands
      assert complete.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
    end
  end

  describe "cancelling a backing-off Activity" do
    defmodule CancellingBackoffWorkflow do
      use Temporal.Workflow, name: "local-activity-workflow"

      def execute([args, options]) do
        future =
          Temporal.Workflow.start_local_activity(
            Temporal.Workflow.LocalActivityTest.Activities,
            args,
            options
          )

        Temporal.Workflow.cancel(future)
        Temporal.Workflow.await(future)
      rescue
        error -> {:rescued, error.__struct__}
      end
    end

    test "cancelling the Activity cancels its backoff timer" do
      owner = self()

      history =
        base_events([[:fail_always, owner], long_backoff_options()]) ++
          backoff_timer_events(4, "local-1/backoff/1", fired?: false) ++
          [workflow_task_started(6)]

      assert {:ok, result} =
               Runtime.run(CancellingBackoffWorkflow, replay_task(6), history, runtime_options())

      assert result.blocked?
      assert [cancel] = result.commands
      assert cancel.command_type == :COMMAND_TYPE_CANCEL_TIMER
      assert cancel_attributes(cancel).timer_id == "local-1/backoff/1"
    end

    test "awaiting an Activity whose backoff timer was cancelled raises" do
      owner = self()

      history =
        base_events([[:fail_always, owner], long_backoff_options()]) ++
          cancelled_backoff_timer_events(4, "local-1/backoff/1") ++
          [workflow_task_started(8)]

      assert {:ok, result} =
               Runtime.run(CancellingBackoffWorkflow, replay_task(8), history, runtime_options())

      assert complete_result(List.last(result.commands)) == {:rescued, CancelledError}
      refute_received {:attempt, _}
    end
  end

  describe "the Workflow Task budget" do
    defmodule SequentialLocalActivitiesWorkflow do
      use Temporal.Workflow, name: "local-activity-workflow"

      def execute([owner, first_options, second_options]) do
        Temporal.Workflow.execute_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          [:sleep_then_echo, 500, :first],
          first_options
        )

        Temporal.Workflow.start_local_activity(
          Temporal.Workflow.LocalActivityTest.Activities,
          [:fail_always, owner],
          second_options
        )

        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "is anchored once per Workflow Task, not once per local Activity" do
      owner = self()

      first = [id: "local-a", start_to_close_timeout: {5, :second}]

      second = [
        id: "local-b",
        start_to_close_timeout: {5, :second},
        retry_policy: %{initial_interval: 400, maximum_interval: 400}
      ]

      events = base_events_with_task_timeout([owner, first, second], 600)

      assert {:ok, result} =
               Runtime.run(SequentialLocalActivitiesWorkflow, task(), events, runtime_options())

      assert Enum.any?(
               result.commands,
               &(&1.command_type == :COMMAND_TYPE_START_TIMER and
                   attributes(&1).timer_id == "local-b/backoff/1")
             )
    end
  end

  describe "surviving a killed Workflow process" do
    test "the Worker slot is returned even when the Workflow process is killed outright" do
      owner = self()

      hooks = %{
        acquire: fn -> send(owner, :slot_acquired) end,
        release: fn -> send(owner, :slot_released) end
      }

      options = Keyword.put(runtime_options(), :local_activity_hooks, hooks)

      workflow =
        Task.async(fn ->
          Runtime.run(LocalWorkflow, task(), base_events([[:hang], hang_options()]), options)
        end)

      assert_receive :slot_acquired
      Task.shutdown(workflow, :brutal_kill)

      assert_receive :slot_released, 2_000
    end

    test "the running attempt is killed rather than orphaned" do
      owner = self()

      workflow =
        Task.async(fn ->
          Runtime.run(
            LocalWorkflow,
            task(),
            base_events([[:report_and_hang, owner], hang_options()]),
            runtime_options()
          )
        end)

      assert_receive {:running, attempt_pid}
      assert Process.alive?(attempt_pid)

      Task.shutdown(workflow, :brutal_kill)

      assert eventually(fn -> not Process.alive?(attempt_pid) end),
             "the local Activity attempt outlived the Workflow process that was waiting for it"
    end
  end

  describe "the Workflow Task bound" do
    test "each local-Activity wait is announced to the execution monitor" do
      options = Keyword.put(runtime_options(), :execution_monitor, self())

      assert {:ok, _result} =
               Runtime.run(
                 LocalWorkflow,
                 task(),
                 base_events([[:sleep_then_echo, 50, "done"], timeout()]),
                 options
               )

      assert_received :temporal_local_activity_await_started
      assert_received {:temporal_local_activity_await_finished, elapsed}
      assert elapsed >= 50
    end

    test "nothing is announced when nobody is bounding the Workflow" do
      assert {:ok, _result} = run([[:echo, "x"], timeout()])

      refute_received :temporal_local_activity_await_started
    end
  end

  defp eventually(predicate, attempts \\ 100) do
    cond do
      predicate.() -> true
      attempts == 0 -> false
      true -> Process.sleep(10) && eventually(predicate, attempts - 1)
    end
  end

  describe "metrics" do
    setup do
      events = [
        [:temporal, :local_activity, :execute, :stop],
        [:temporal, :local_activity, :endtoend]
      ]

      owner = self()

      :telemetry.attach_many(
        "la-metrics-#{System.unique_integer([:positive])}",
        events,
        fn event, measurements, metadata, _ ->
          send(owner, {:metric, event, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach("la-metrics") end)
      :ok
    end

    test "a completed local Activity reports execution and end-to-end latency" do
      assert {:ok, _result} = run([[:echo, "hi"], timeout()])

      assert_receive {:metric, [:temporal, :local_activity, :execute, :stop], %{duration: d},
                      metadata}

      assert d > 0
      assert metadata.outcome == :completed
      assert metadata.temporal_activity_type == "local-activity"
      assert metadata.temporal_workflow_type == "local-activity-workflow"
      assert metadata.failure_reason == nil

      assert_receive {:metric, [:temporal, :local_activity, :endtoend], _, _}
    end

    test "a failed local Activity reports the outcome and a closed failure reason" do
      owner = self()

      assert {:ok, _result} =
               run([[:non_retryable, owner], timeout()], RescuingWorkflow)

      assert_receive {:metric, [:temporal, :local_activity, :execute, :stop], _, metadata}
      assert metadata.outcome == :failed
      assert metadata.failure_reason == :application_error

      refute_received {:metric, [:temporal, :local_activity, :endtoend], _, _}
    end

    test "an Activity that yields to a backoff timer is not counted as finished" do
      owner = self()

      assert {:ok, result} = run([[:fail_always, owner], long_backoff_options()], LocalWorkflow)
      assert result.blocked?

      refute_received {:metric, [:temporal, :local_activity, :execute, :stop], _, _}
    end
  end

  defp run(args, workflow \\ LocalWorkflow) do
    Runtime.run(workflow, task(), base_events(args), runtime_options())
  end

  defp timeout, do: [id: "local-1", start_to_close_timeout: {5, :second}]

  defp hang_options, do: [id: "local-1", start_to_close_timeout: {30, :second}]

  defp attributes(%{attributes: {:record_marker_command_attributes, attrs}}), do: attrs
  defp attributes(%{attributes: {:start_timer_command_attributes, attrs}}), do: attrs

  defp cancel_attributes(%{attributes: {:cancel_timer_command_attributes, attrs}}), do: attrs

  defp complete_result(%{attributes: {:complete_workflow_execution_command_attributes, attrs}}),
    do: attrs.result |> decode() |> List.first()

  defp marker_event(event_id, command) do
    attrs = attributes(command)

    event(
      event_id,
      :EVENT_TYPE_MARKER_RECORDED,
      :marker_recorded_event_attributes,
      %V1.MarkerRecordedEventAttributes{
        marker_name: attrs.marker_name,
        details: attrs.details,
        header: attrs.header,
        workflow_task_completed_event_id: 3
      }
    )
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "local-activity-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp replay_task(started_event_id) do
    %{task() | previous_started_event_id: 3, started_event_id: started_event_id}
  end

  defp base_events(args) do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "local-activity-workflow"},
          task_queue: %TaskQueue{name: "test"},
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

  defp workflow_task_started(id) do
    event(
      id,
      :EVENT_TYPE_WORKFLOW_TASK_STARTED,
      :workflow_task_started_event_attributes,
      %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
    )
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end

  defp encode(values), do: DataConverter.encode(DataConverter.ErlangTerm, values)
  defp decode(payloads), do: DataConverter.decode(DataConverter.ErlangTerm, payloads)

  defp long_backoff_options do
    [
      schedule_to_close_timeout: {1, :hour},
      retry_policy: %{initial_interval: 100_000, maximum_interval: 100_000}
    ]
  end

  defp late_yield_options do
    [
      schedule_to_close_timeout: {1, :hour},
      local_retry_threshold: 5_000,
      retry_policy: %{
        initial_interval: 10,
        backoff_coefficient: 100.0,
        maximum_interval: 100_000
      }
    ]
  end

  defp succeed_on_second,
    do: %{initial_interval: 100_000, maximum_interval: 100_000}

  defp backoff_timer_events(event_id, timer_id, options \\ []) do
    started =
      event(
        event_id,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: timer_id,
          start_to_fire_timeout: Duration.to_proto(100_000)
        }
      )

    if Keyword.get(options, :fired?, true) do
      [
        started,
        event(
          event_id + 1,
          :EVENT_TYPE_TIMER_FIRED,
          :timer_fired_event_attributes,
          %V1.TimerFiredEventAttributes{timer_id: timer_id, started_event_id: event_id}
        )
      ]
    else
      [started]
    end
  end

  defp cancelled_backoff_timer_events(event_id, timer_id) do
    [
      event(
        event_id,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: timer_id,
          start_to_fire_timeout: Duration.to_proto(100_000)
        }
      ),
      event(
        event_id + 1,
        :EVENT_TYPE_TIMER_CANCELED,
        :timer_canceled_event_attributes,
        %V1.TimerCanceledEventAttributes{timer_id: timer_id, started_event_id: event_id}
      )
    ]
  end

  defp base_events_with_task_timeout(args, milliseconds) do
    [started, scheduled, task_started] = base_events(args)
    {field, attrs} = started.attributes

    started = %{
      started
      | attributes: {field, %{attrs | workflow_task_timeout: Duration.to_proto(milliseconds)}}
    }

    [started, scheduled, task_started]
  end

  defp runtime_options, do: [namespace: "default", task_queue: "test"]
end
