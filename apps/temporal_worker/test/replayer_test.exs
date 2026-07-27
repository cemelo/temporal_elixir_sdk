defmodule Temporal.Worker.ReplayerTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.WorkflowType
  alias Temporal.Api.History.V1
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Query.V1.WorkflowQuery
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Common.DataConverter
  alias Temporal.Worker.Replayer

  @fixtures Path.join(__DIR__, "fixtures/replay")
  @replay_options [data_converter: Temporal.Common.DataConverter.JSON]

  defmodule VoidWorkflow do
    use Temporal.Workflow, name: "parent-void"
    def execute(_args), do: []
  end

  defmodule ResultWorkflow do
    use Temporal.Workflow, name: "parent-result"
    def execute(_args), do: "actual"
  end

  defmodule InterceptedWorkflow do
    use Temporal.Workflow, name: "intercepted"
    def execute(_args), do: "plain"
  end

  defmodule ResultRewritingInterceptor do
    def operations, do: [:execute_workflow]

    def intercept(:execute_workflow, input, next, result) do
      _ = next.(input)
      result
    end
  end

  defmodule ContinueWorkflow do
    use Temporal.Workflow, name: "continue-workflow"
    def execute(_args), do: Temporal.Workflow.continue_as_new(["next"])
  end

  defmodule CancelWorkflow do
    use Temporal.Workflow, name: "parent-cancel"
    def execute(_args), do: Temporal.Workflow.cancel_workflow([])
  end

  defmodule FailWorkflow do
    use Temporal.Workflow, name: "parent-fail"

    def execute(_args) do
      Temporal.Workflow.fail_workflow(%Temporal.Failure.ApplicationError{
        message: "Msg",
        type: "Src"
      })
    end
  end

  defmodule TimerWorkflow do
    use Temporal.Workflow, name: "parent-timer"

    def execute(_args) do
      Temporal.Workflow.start_timer(1, id: "main/0/noname/0")
      |> Temporal.Workflow.await()

      []
    end
  end

  # The parent-SDK Activity fixtures schedule `test_replay_activity` with the argument list
  # `[~c"string", "binary", 123, 1.23, true]`. Replay compares decoded arguments, so every replay
  # Workflow below must reproduce its fixture's arguments exactly.
  defmodule ActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity"

    def execute(_args) do
      Temporal.Workflow.execute_activity(
        "test_replay_activity",
        [~c"string", "binary", 123, 1.23, true],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )

      []
    end
  end

  defmodule CancelActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-cancel"

    def execute(_args) do
      Temporal.Workflow.execute_activity(
        "test_replay_activity",
        [~c"string", "binary", 123, 1.23, true],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )

      Temporal.Workflow.cancel_workflow([])
    end
  end

  defmodule FailActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-fail"

    def execute(_args) do
      Temporal.Workflow.execute_activity(
        "test_replay_activity",
        [~c"string", "binary", 123, 1.23, true],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )

      Temporal.Workflow.fail_workflow(%Temporal.Failure.ApplicationError{message: "Msg"})
    end
  end

  # `activity/a_failing_1.json` drives the Activity through server-side retries with its own
  # argument list, so it needs a fixture-specific Workflow.
  defmodule FailingRetryActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-failing-retry"

    def execute(_args) do
      Temporal.Workflow.execute_activity("test_replay_activity", [~c"ok", 50, 2],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )

      []
    end
  end

  defmodule CancelTimerWorkflow do
    use Temporal.Workflow, name: "parent-timer-cancel"

    def execute(_args) do
      Temporal.Workflow.start_timer(1, id: "main/0/noname/0")
      |> Temporal.Workflow.await()

      Temporal.Workflow.cancel_workflow([])
    end
  end

  defmodule FailTimerWorkflow do
    use Temporal.Workflow, name: "parent-timer-fail"

    def execute(_args) do
      Temporal.Workflow.start_timer(1, id: "main/0/noname/0")
      |> Temporal.Workflow.await()

      Temporal.Workflow.fail_workflow(%Temporal.Failure.ApplicationError{message: "Msg"})
    end
  end

  defmodule ActivityLoopWorkflow do
    use Temporal.Workflow, name: "parent-activity-loop"

    def execute(_args) do
      futures =
        for index <- 0..49 do
          Temporal.Workflow.start_activity("test_replay_activity", [index + 1],
            id: "main/0/test_replay_activity/#{index}",
            task_queue: "test_replay"
          )
        end

      Temporal.Workflow.await_all(futures)
      []
    end
  end

  defmodule TimerLoopWorkflow do
    use Temporal.Workflow, name: "parent-timer-loop"

    def execute(_args) do
      futures =
        for index <- 0..49 do
          Temporal.Workflow.start_timer(1, id: "main/0/noname/#{index}")
        end

      Temporal.Workflow.await_all(futures)
      []
    end
  end

  defmodule CancelPendingActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-cancel-pending"

    def execute(_args) do
      completed =
        Temporal.Workflow.start_activity("test_replay_activity", [],
          id: "main/0/test_replay_activity/0",
          task_queue: "test_replay"
        )

      # The persisted second Activity carries a 1000s start-to-close and a 1s heartbeat timeout.
      pending =
        Temporal.Workflow.start_activity("test_replay_activity", [~c"ok", 10_000],
          id: "main/0/test_replay_activity/1",
          task_queue: "test_replay",
          start_to_close_timeout: {1000, :second},
          heartbeat_timeout: {1, :second}
        )

      Temporal.Workflow.await(completed)
      Temporal.Workflow.cancel(pending)

      try do
        Temporal.Workflow.await(pending)
      rescue
        Temporal.Failure.CancelledError -> []
      end
    end
  end

  defmodule CancelPendingTimerWorkflow do
    use Temporal.Workflow, name: "parent-timer-cancel-pending"

    def execute(_args) do
      pending = Temporal.Workflow.start_timer(10_000, id: "main/0/noname/0")
      fired = Temporal.Workflow.start_timer(1, id: "main/0/noname/1")
      Temporal.Workflow.await(fired)
      Temporal.Workflow.cancel(pending)

      try do
        Temporal.Workflow.await(pending)
      rescue
        Temporal.Failure.CancelledError -> []
      end
    end
  end

  # The `await/` fixtures nest the common value list inside a single argument and add a 1000 ms
  # await budget, so they need their own replay Workflows rather than reusing ActivityWorkflow.
  defmodule ActivityWithTimeoutTimerWorkflow do
    use Temporal.Workflow, name: "parent-await-timeout"

    def execute(_args) do
      activity =
        Temporal.Workflow.start_activity(
          "test_replay_activity",
          [[~c"string", "binary", 123, 1.23, true], 1000],
          id: "main/0/test_replay_activity/0",
          task_queue: "test_replay"
        )

      timeout = Temporal.Workflow.start_timer(2_000, id: "main/0/sdk_timeout/0")
      Temporal.Workflow.await(activity)
      Temporal.Workflow.cancel(timeout)
      []
    end
  end

  defmodule ActivityWithoutTimeoutTimerWorkflow do
    use Temporal.Workflow, name: "parent-await-no-timeout"

    def execute(_args) do
      Temporal.Workflow.execute_activity(
        "test_replay_activity",
        [[~c"string", "binary", 123, 1.23, true], 1000],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )

      []
    end
  end

  defmodule MissingLoopActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-loop"

    def execute(_args) do
      0..48
      |> Enum.map(&start_activity/1)
      |> Temporal.Workflow.await_all()

      []
    end

    defp start_activity(index) do
      Temporal.Workflow.start_activity("test_replay_activity", [index + 1],
        id: "main/0/test_replay_activity/#{index}",
        task_queue: "test_replay"
      )
    end
  end

  defmodule ExtraLoopActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-loop"

    def execute(_args) do
      0..50
      |> Enum.map(&start_activity/1)
      |> Temporal.Workflow.await_all()

      []
    end

    defp start_activity(index) do
      Temporal.Workflow.start_activity("test_replay_activity", [index + 1],
        id: "main/0/test_replay_activity/#{index}",
        task_queue: "test_replay"
      )
    end
  end

  defmodule ReorderedLoopActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity-loop"

    def execute(_args) do
      [1, 0]
      |> Kernel.++(Enum.to_list(2..49))
      |> Enum.map(fn index ->
        Temporal.Workflow.start_activity("test_replay_activity", [index + 1],
          id: "main/0/test_replay_activity/#{index}",
          task_queue: "test_replay"
        )
      end)
      |> Temporal.Workflow.await_all()

      []
    end
  end

  defmodule MarkerWorkflow do
    use Temporal.Workflow, name: "marker-workflow"
    def execute(_args), do: Temporal.Workflow.side_effect(fn -> "not-replayed" end)
  end

  defmodule MissingMarkerWorkflow do
    use Temporal.Workflow, name: "marker-workflow"
    def execute(_args), do: "recorded"
  end

  defmodule SignalQueryWorkflow do
    use Temporal.Workflow, name: "signal-query-workflow"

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

  defmodule UpdateReplayWorkflow do
    use Temporal.Workflow, name: "update-replay-workflow"

    def execute(_args) do
      Temporal.Workflow.put_state(0)

      Temporal.Workflow.set_update_handler("add", fn [value] ->
        Temporal.Workflow.update_state(&(&1 + value))
      end)

      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() > 0 end)
      Temporal.Workflow.get_state()
    end
  end

  defmodule NondeterministicActivityWorkflow do
    use Temporal.Workflow, name: "parent-activity"

    def execute(_args) do
      Temporal.Workflow.execute_activity("changed-activity", [],
        id: "main/0/test_replay_activity/0",
        task_queue: "test_replay"
      )
    end
  end

  test "rejects histories missing either the start or a Workflow Task start" do
    assert {:error, :invalid_history} = Replayer.synthetic_task([], [])
    assert {:error, :invalid_history} = Replayer.synthetic_task([synthetic_start_event()], [])
    assert {:error, :invalid_history} = Replayer.synthetic_task([synthetic_started_event(3)], [])
  end

  test "accepts an open history without requiring a terminal command" do
    open_history =
      "timer/base.json"
      |> fixture_history()
      |> then(&%History{events: Enum.take(&1.events, 3)})

    assert :ok = Replayer.replay(TimerWorkflow, open_history, @replay_options)
  end

  test "uses zero before the first Workflow Task started at event 3" do
    events = [
      synthetic_start_event(),
      unrelated_event(2, :workflow_task_scheduled_event_attributes),
      synthetic_started_event(3)
    ]

    assert {:ok, task} = Replayer.synthetic_task(events, [])
    assert task.started_event_id == 3
    assert task.previous_started_event_id == 0
  end

  test "uses started event 3 before event 8 despite failed and unrelated events" do
    events = [
      synthetic_start_event(),
      unrelated_event(2, :workflow_task_scheduled_event_attributes),
      synthetic_started_event(3),
      unrelated_event(4, :workflow_task_failed_event_attributes),
      unrelated_event(5, :workflow_execution_signaled_event_attributes),
      unrelated_event(6, :workflow_task_timed_out_event_attributes),
      unrelated_event(7, :timer_fired_event_attributes),
      synthetic_started_event(8)
    ]

    assert {:ok, task} = Replayer.synthetic_task(events, [])
    assert task.started_event_id == 8
    assert task.previous_started_event_id == 3
  end

  test "forwards interceptors to the replay Runtime" do
    history =
      "void/base.json"
      |> fixture_history()
      |> update_terminal(:workflow_execution_completed_event_attributes, fn attrs ->
        %{attrs | result: encode(["intercepted"])}
      end)

    options =
      Keyword.put(@replay_options, :interceptors, [{ResultRewritingInterceptor, "intercepted"}])

    assert {:error, {:terminal_command_attribute_mismatch, _type, :result, _expected, _actual}} =
             Replayer.replay(InterceptedWorkflow, history, @replay_options)

    assert :ok = Replayer.replay(InterceptedWorkflow, history, options)
  end

  test "replays parent Erlang SDK completion, cancellation, and failure histories" do
    assert :ok = replay_fixture(VoidWorkflow, "void/base.json")
    assert :ok = replay_fixture(CancelWorkflow, "void/cancel.json")
    assert :ok = replay_fixture(FailWorkflow, "void/fail.json")
  end

  test "replays real Activity and timer histories generated by the parent SDK" do
    assert :ok = replay_fixture(ActivityWorkflow, "activity/base.json")
    assert :ok = replay_fixture(TimerWorkflow, "timer/base.json")
  end

  test "replays Activity and timer histories with cancelled and failed terminal states" do
    assert :ok = replay_fixture(CancelActivityWorkflow, "activity/cancel.json")
    assert :ok = replay_fixture(FailActivityWorkflow, "activity/fail.json")
    assert :ok = replay_fixture(CancelTimerWorkflow, "timer/cancel.json")
    assert :ok = replay_fixture(FailTimerWorkflow, "timer/fail.json")
  end

  test "replays large parent Activity and timer histories in linear command order" do
    assert :ok = replay_fixture(ActivityLoopWorkflow, "activity/loop.json")
    assert :ok = replay_fixture(TimerLoopWorkflow, "timer/loop.json")
  end

  test "replays parent cancellation commands for pending Activities and timers" do
    assert :ok = replay_fixture(CancelPendingActivityWorkflow, "activity/a_cancel_3.json")
    assert :ok = replay_fixture(CancelPendingTimerWorkflow, "timer/t_cancel_2.json")
  end

  test "replays histories containing failed Workflow Tasks and Activity retries" do
    for fixture <- ["activity/throw_1.json", "activity/throw_2.json"] do
      assert :ok = replay_fixture(ActivityWorkflow, fixture)
    end

    assert :ok = replay_fixture(FailingRetryActivityWorkflow, "activity/a_failing_1.json")

    for fixture <- ["timer/throw_1.json", "timer/throw_2.json"] do
      assert :ok = replay_fixture(TimerWorkflow, fixture)
    end

    assert :ok = replay_fixture(VoidWorkflow, "info/throw_1.json")
    assert :ok = replay_fixture(VoidWorkflow, "info/throw_2.json")
  end

  test "replays parent await timeout histories with and without a durable timer" do
    assert :ok =
             replay_fixture(
               ActivityWithTimeoutTimerWorkflow,
               "await/await_timeout_nde_1_base.json"
             )

    assert :ok =
             replay_fixture(
               ActivityWithoutTimeoutTimerWorkflow,
               "await/await_timeout_nde_2_base.json"
             )
  end

  test "detects missing, extra, and reordered commands in a large persisted history" do
    for workflow <- [MissingLoopActivityWorkflow, ReorderedLoopActivityWorkflow] do
      assert {:error, {{:error, %Temporal.Failure.DeterminismError{}}, stacktrace}} =
               replay_fixture(workflow, "activity/loop.json")

      assert is_list(stacktrace)
    end

    assert {:error,
            {:terminal_command_mismatch, :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
             %{command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK}}} =
             replay_fixture(ExtraLoopActivityWorkflow, "activity/loop.json")
  end

  test "replays marker data without executing the side effect" do
    history = marker_history()
    assert :ok = Replayer.replay(MarkerWorkflow, history, @replay_options)

    assert {:error, {{:error, %Temporal.Failure.DeterminismError{}}, stacktrace}} =
             Replayer.replay(MissingMarkerWorkflow, history, @replay_options)

    assert is_list(stacktrace)
  end

  test "replays a persisted Signal and a Query against the signaled state" do
    history = signal_query_history(false)
    assert :ok = Replayer.replay(SignalQueryWorkflow, history, @replay_options)

    open_history = %{history | events: Enum.take(history.events, 7)}

    query = %WorkflowQuery{query_type: "state", query_args: encode([])}

    assert :ok =
             Replayer.replay(
               SignalQueryWorkflow,
               open_history,
               @replay_options ++ [query: query, query_only: true]
             )

    mismatched = signal_query_history(true)

    assert {:error, {:terminal_command_attribute_mismatch, _, :result, ["done"], ["changed"]}} =
             Replayer.replay(SignalQueryWorkflow, mismatched, @replay_options)
  end

  test "replays accepted and completed Workflow Update history" do
    assert :ok = Replayer.replay(UpdateReplayWorkflow, update_history(), @replay_options)
  end

  test "reports nondeterminism against a real persisted history" do
    assert {:error, {{:error, %Temporal.Failure.DeterminismError{}}, stacktrace}} =
             replay_fixture(NondeterministicActivityWorkflow, "activity/base.json")

    assert is_list(stacktrace)
  end

  test "rejects malformed and incomplete history JSON" do
    assert {:error, _reason} = Replayer.replay_json(VoidWorkflow, "not-json", @replay_options)
    assert {:error, :invalid_history} = Replayer.replay_json(VoidWorkflow, ~s({"events": []}))
  end

  test "detects a terminal command mismatch" do
    assert {:error,
            {:terminal_command_mismatch, :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
             %{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}}} =
             replay_fixture(VoidWorkflow, "void/cancel.json")
  end

  test "detects the same completion command type with a different result" do
    history =
      "void/base.json"
      |> fixture_history()
      |> update_terminal(:workflow_execution_completed_event_attributes, fn attrs ->
        %{attrs | result: encode(["actual"])}
      end)

    assert :ok = Replayer.replay(ResultWorkflow, history, @replay_options)

    different_history =
      update_terminal(history, :workflow_execution_completed_event_attributes, fn attrs ->
        %{attrs | result: encode(["expected"])}
      end)

    assert {:error,
            {:terminal_command_attribute_mismatch, :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
             :result, ["expected"], ["actual"]}} =
             Replayer.replay(ResultWorkflow, different_history, @replay_options)
  end

  test "detects different cancellation details" do
    history =
      "void/cancel.json"
      |> fixture_history()
      |> update_terminal(:workflow_execution_canceled_event_attributes, fn attrs ->
        %{attrs | details: encode(["expected"])}
      end)

    assert {:error,
            {:terminal_command_attribute_mismatch, :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
             :details, ["expected"], []}} =
             Replayer.replay(CancelWorkflow, history, @replay_options)
  end

  test "detects a different deterministic failure message" do
    history =
      "void/fail.json"
      |> fixture_history()
      |> update_terminal(:workflow_execution_failed_event_attributes, fn attrs ->
        failure = %{attrs.failure | message: "Different"}
        %{attrs | failure: failure}
      end)

    assert {:error,
            {:terminal_command_attribute_mismatch, :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
             :failure, %{message: "Different"}, %{message: "Msg"}}} =
             Replayer.replay(FailWorkflow, history, @replay_options)
  end

  test "compares continue-as-new input while ignoring server-assigned close fields" do
    assert :ok =
             Replayer.replay(
               ContinueWorkflow,
               continue_as_new_history(["next"], "server-run-a"),
               @replay_options
             )

    assert {:error,
            {:terminal_command_attribute_mismatch,
             :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, :input, ["different"], ["next"]}} =
             Replayer.replay(
               ContinueWorkflow,
               continue_as_new_history(["different"], "server-run-b"),
               @replay_options
             )
  end

  defp replay_fixture(workflow, relative_path) do
    Replayer.replay_file(workflow, Path.join(@fixtures, relative_path), @replay_options)
  end

  defp fixture_history(relative_path) do
    {:ok, json} = File.read(Path.join(@fixtures, relative_path))
    {:ok, history} = Protobuf.JSON.decode(json, History)
    history
  end

  defp update_terminal(history, field, update) do
    events =
      Enum.map(history.events, fn
        %{attributes: {^field, attrs}} = event ->
          %{event | attributes: {field, update.(attrs)}}

        event ->
          event
      end)

    %{history | events: events}
  end

  defp marker_history do
    task_queue = %TaskQueue{name: "test"}
    workflow_type = %WorkflowType{name: "marker-workflow"}

    start = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_id: "workflow-id",
      workflow_type: workflow_type,
      task_queue: task_queue,
      input: encode([]),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    marker = %V1.MarkerRecordedEventAttributes{
      marker_name: "SideEffect",
      details: %{
        "id" => encode(["side-effect-1"]),
        "data" => encode(["recorded"])
      },
      workflow_task_completed_event_id: 4
    }

    %History{
      events: [
        history_event(
          1,
          :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
          :workflow_execution_started_event_attributes,
          start
        ),
        history_event(
          2,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          3,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        ),
        history_event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 2, started_event_id: 3}
        ),
        history_event(
          5,
          :EVENT_TYPE_MARKER_RECORDED,
          :marker_recorded_event_attributes,
          marker
        ),
        history_event(
          6,
          :EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
          :workflow_execution_completed_event_attributes,
          %V1.WorkflowExecutionCompletedEventAttributes{result: encode(["recorded"])}
        )
      ]
    }
  end

  defp signal_query_history(changed?) do
    task_queue = %TaskQueue{name: "test"}
    workflow_type = %WorkflowType{name: "signal-query-workflow"}

    start = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_id: "workflow-id",
      workflow_type: workflow_type,
      task_queue: task_queue,
      input: encode([]),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    signal = %V1.WorkflowExecutionSignaledEventAttributes{
      signal_name: "finish",
      input: encode([if(changed?, do: "changed", else: "done")])
    }

    %History{
      events: [
        history_event(
          1,
          :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
          :workflow_execution_started_event_attributes,
          start
        ),
        history_event(
          2,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          3,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        ),
        history_event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 2, started_event_id: 3}
        ),
        history_event(
          5,
          :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
          :workflow_execution_signaled_event_attributes,
          signal
        ),
        history_event(
          6,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          7,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 200}
        ),
        history_event(
          8,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 6, started_event_id: 7}
        ),
        history_event(
          9,
          :EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
          :workflow_execution_completed_event_attributes,
          %V1.WorkflowExecutionCompletedEventAttributes{result: encode(["done"])}
        )
      ]
    }
  end

  defp update_history do
    task_queue = %TaskQueue{name: "test"}
    workflow_type = %WorkflowType{name: "update-replay-workflow"}

    start = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_id: "workflow-id",
      workflow_type: workflow_type,
      task_queue: task_queue,
      input: encode([]),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    request = %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "client"},
      input: %Temporal.Api.Update.V1.Input{name: "add", args: encode([5])}
    }

    accepted = %V1.WorkflowExecutionUpdateAcceptedEventAttributes{
      protocol_instance_id: "update-1",
      accepted_request_message_id: "update-1/request",
      accepted_request_sequencing_event_id: 4,
      accepted_request: request
    }

    completed = %V1.WorkflowExecutionUpdateCompletedEventAttributes{
      meta: request.meta,
      accepted_event_id: 5,
      outcome: %Temporal.Api.Update.V1.Outcome{value: {:success, encode([5])}}
    }

    %History{
      events: [
        history_event(
          1,
          :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
          :workflow_execution_started_event_attributes,
          start
        ),
        history_event(
          2,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          3,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        ),
        history_event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 2, started_event_id: 3}
        ),
        history_event(
          5,
          :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
          :workflow_execution_update_accepted_event_attributes,
          accepted
        ),
        history_event(
          6,
          :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
          :workflow_execution_update_completed_event_attributes,
          completed
        ),
        history_event(
          7,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          8,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 200}
        ),
        history_event(
          9,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 7, started_event_id: 8}
        ),
        history_event(
          10,
          :EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
          :workflow_execution_completed_event_attributes,
          %V1.WorkflowExecutionCompletedEventAttributes{result: encode([5])}
        )
      ]
    }
  end

  defp continue_as_new_history(input, new_run_id) do
    task_queue = %TaskQueue{name: "test"}
    workflow_type = %WorkflowType{name: "continue-workflow"}

    start = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_id: "workflow-id",
      workflow_type: workflow_type,
      task_queue: task_queue,
      input: encode([]),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    continued = %V1.WorkflowExecutionContinuedAsNewEventAttributes{
      new_execution_run_id: new_run_id,
      workflow_type: workflow_type,
      task_queue: task_queue,
      input: encode(input),
      workflow_task_completed_event_id: 4
    }

    %History{
      events: [
        history_event(
          1,
          :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
          :workflow_execution_started_event_attributes,
          start
        ),
        history_event(
          2,
          :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
          :workflow_task_scheduled_event_attributes,
          %V1.WorkflowTaskScheduledEventAttributes{task_queue: task_queue}
        ),
        history_event(
          3,
          :EVENT_TYPE_WORKFLOW_TASK_STARTED,
          :workflow_task_started_event_attributes,
          %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
        ),
        history_event(
          4,
          :EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
          :workflow_task_completed_event_attributes,
          %V1.WorkflowTaskCompletedEventAttributes{scheduled_event_id: 2, started_event_id: 3}
        ),
        history_event(
          5,
          :EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
          :workflow_execution_continued_as_new_event_attributes,
          continued
        )
      ]
    }
  end

  defp history_event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end

  defp synthetic_start_event do
    %{
      event_id: 1,
      attributes:
        {:workflow_execution_started_event_attributes,
         %{
           workflow_id: "workflow-id",
           original_execution_run_id: "run-id",
           workflow_type: %{name: "workflow-type"},
           task_queue: %{name: "test"}
         }}
    }
  end

  defp synthetic_started_event(id) do
    %{
      event_id: id,
      event_time: nil,
      attributes: {:workflow_task_started_event_attributes, %{}}
    }
  end

  defp unrelated_event(id, field), do: %{event_id: id, attributes: {field, %{}}}

  defp encode(values), do: DataConverter.encode(Temporal.Common.DataConverter.JSON, values)
end
