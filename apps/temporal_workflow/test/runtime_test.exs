defmodule Temporal.Workflow.RuntimeTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.{DataConverter, Duration, FailureConverter, SearchAttributes}
  alias Temporal.Workflow.{Codec, Runtime}
  alias Temporal.Workflow.History.Index

  alias Temporal.Api.Common.V1.{
    ActivityType,
    Header,
    Memo,
    WorkflowExecution,
    WorkflowType
  }

  alias Temporal.Api.History.V1
  alias Temporal.Api.Query.V1.WorkflowQuery
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse

  defmodule GreetingActivity do
    def __temporal_activity_type__, do: "greeting"
  end

  defmodule ActivityWorkflow do
    use Temporal.Workflow, name: "activity-workflow"

    def execute([name]) do
      Temporal.Workflow.execute_activity(GreetingActivity, [name],
        start_to_close_timeout: {5, :second}
      )
    end
  end

  defmodule ExplicitNonEagerActivityWorkflow do
    use Temporal.Workflow, name: "activity-workflow"

    def execute([name]) do
      Temporal.Workflow.execute_activity(GreetingActivity, [name], eager: false)
    end
  end

  defmodule EagerActivityWorkflow do
    use Temporal.Workflow, name: "activity-workflow"

    def execute([name]) do
      Temporal.Workflow.start_activity(GreetingActivity, [name], eager: true)
      :scheduled
    end
  end

  defmodule EagerOtherQueueActivityWorkflow do
    use Temporal.Workflow, name: "activity-workflow"

    def execute([name]) do
      try do
        Temporal.Workflow.start_activity(GreetingActivity, [name],
          eager: true,
          task_queue: "other-queue"
        )

        :not_rejected
      rescue
        error in ArgumentError -> Exception.message(error)
      end
    end
  end

  defmodule WrongActivityWorkflow do
    use Temporal.Workflow, name: "activity-workflow"
    def execute([name]), do: Temporal.Workflow.execute_activity("different", [name])
  end

  defmodule SideEffectWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.side_effect(fn ->
        send(self(), :side_effect_executed)
        "recorded"
      end)
    end
  end

  defmodule SignalWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.put_state(0)

      Temporal.Workflow.set_signal_handler("increment", fn [amount] ->
        Temporal.Workflow.update_state(&(&1 + amount))
      end)

      Temporal.Workflow.set_query_handler("value", fn -> Temporal.Workflow.get_state() end)
      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() > 0 end)
      Temporal.Workflow.get_state()
    end
  end

  defmodule TimedConditionWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.put_state(false)
      Temporal.Workflow.set_signal_handler("ready", fn _ -> Temporal.Workflow.put_state(true) end)
      Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() end, {1, :hour})
    end
  end

  defmodule UpdateWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.put_state(0)

      Temporal.Workflow.set_update_handler(
        "add",
        fn [amount] ->
          Temporal.Workflow.update_state(&(&1 + amount))
        end,
        validator: fn [amount] -> amount > 0 end
      )

      Temporal.Workflow.get_state()
    end
  end

  defmodule DefaultHandlerWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.set_default_signal_handler(fn name, args ->
        Temporal.Workflow.put_state({name, args})
      end)

      Temporal.Workflow.set_default_query_handler(fn name, args ->
        {name, args, Temporal.Workflow.get_state()}
      end)

      Temporal.Workflow.condition(fn -> not is_nil(Temporal.Workflow.get_state()) end)
      Temporal.Workflow.get_state()
    end
  end

  defmodule FailingUpdateWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.set_update_handler("explode", fn _args -> raise "update exploded" end)
      :workflow_result
    end
  end

  defmodule ReadOnlyHandlersWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.put_state(7)

      Temporal.Workflow.set_query_handler("mutate", fn ->
        Temporal.Workflow.put_state(99)
      end)

      Temporal.Workflow.set_query_handler("command", fn ->
        Temporal.Workflow.start_timer({1, :second})
      end)

      Temporal.Workflow.set_query_handler("block", fn ->
        Temporal.Workflow.condition(fn -> false end)
      end)

      Temporal.Workflow.set_query_handler("value", fn -> Temporal.Workflow.get_state() end)

      Temporal.Workflow.set_update_handler("mutate-validator", fn -> :unexpected end,
        validator: fn -> Temporal.Workflow.put_state(99) end
      )

      Temporal.Workflow.set_update_handler("command-validator", fn -> :unexpected end,
        validator: fn -> Temporal.Workflow.start_timer({1, :second}) end
      )

      Temporal.Workflow.set_update_handler("block-validator", fn -> :unexpected end,
        validator: fn -> Temporal.Workflow.condition(fn -> false end) end
      )

      :workflow_result
    end
  end

  defmodule ReadOnlyConditionCounterWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.set_update_handler("condition", fn -> :unexpected end,
        validator: fn ->
          Temporal.Workflow.condition(fn -> false end, {1, :second})
        end
      )

      Temporal.Workflow.condition(fn -> false end, {1, :hour})
    end
  end

  defmodule CancellationScopeWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      generated_id? = Temporal.Workflow.CancellationScope.new().id |> is_reference()
      scope = Temporal.Workflow.CancellationScope.new(id: "scope-1")
      Temporal.Workflow.CancellationScope.cancel(scope)

      scoped =
        Temporal.Workflow.CancellationScope.run(scope, fn ->
          Temporal.Workflow.CancellationScope.cancellation_requested?()
        end)

      from_options =
        Temporal.Workflow.cancellation_scope([id: "scope-2"], fn ->
          Temporal.Workflow.CancellationScope.cancellation_requested?()
        end)

      protected =
        Temporal.Workflow.non_cancellable(fn ->
          Temporal.Workflow.CancellationScope.cancellation_requested?()
        end)

      {generated_id?, scoped, from_options, protected,
       Temporal.Workflow.cancellation_requested?()}
    end
  end

  defmodule RootCancellationScopeWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      protected =
        Temporal.Workflow.non_cancellable(fn -> Temporal.Workflow.cancellation_requested?() end)

      {protected, Temporal.Workflow.cancellation_requested?()}
    end
  end

  defmodule SingularResultWorkflow do
    use Temporal.Workflow

    def execute([result]) do
      Temporal.Workflow.set_update_handler("result", fn [update_result] -> update_result end)
      Temporal.Workflow.set_query_handler("result", fn -> result end)
      result
    end
  end

  defmodule NondeterministicPayloadCodec do
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context) do
      nonce = System.unique_integer([:positive]) |> Integer.to_string()

      {:ok,
       Enum.map(payloads, fn payload ->
         %Temporal.Api.Common.V1.Payload{
           metadata: %{"encoding" => "binary/test-nonce", "nonce" => nonce},
           data: Protobuf.encode(payload)
         }
       end)}
    end

    @impl true
    def decode(payloads, _context) do
      {:ok,
       Enum.map(payloads, fn
         %Temporal.Api.Common.V1.Payload{
           metadata: %{"encoding" => "binary/test-nonce"},
           data: data
         } ->
           Temporal.Api.Common.V1.Payload.decode(data)

         payload ->
           payload
       end)}
    end
  end

  defmodule UpdateProtocolReplayWorkflow do
    use Temporal.Workflow

    def execute([validator_mode, handler_mode]) do
      Temporal.Workflow.put_state([])

      Temporal.Workflow.set_update_handler(
        "protocol",
        fn [value] ->
          Temporal.Workflow.update_state(&(&1 ++ [:handled]))

          case handler_mode do
            {:return, result} ->
              result

            {:raise, message} ->
              raise message

            :block ->
              Temporal.Workflow.condition(fn -> false end)

            :activity ->
              Temporal.Workflow.start_activity("protocol-activity", [value],
                id: "update-activity"
              )

              :activity_result
          end
        end,
        validator: fn _args -> validator_mode == :accept end
      )

      Temporal.Workflow.start_timer({1, :hour}, id: "protocol-boundary")
      Temporal.Workflow.get_state()
    end
  end

  defmodule OrderedExternalEventsWorkflow do
    use Temporal.Workflow

    def execute(_args) do
      Temporal.Workflow.put_state([])

      Temporal.Workflow.set_signal_handler("record", fn [value] ->
        Temporal.Workflow.update_state(&(&1 ++ [value]))
      end)

      Temporal.Workflow.set_update_handler("record", fn [value] ->
        Temporal.Workflow.update_state(&(&1 ++ [value]))
      end)

      Temporal.Workflow.start_timer({1, :hour}, id: "delivery-boundary")
      Temporal.Workflow.get_state()
    end
  end

  defmodule SemanticCommandWorkflow do
    use Temporal.Workflow

    def execute([scenario, value]) do
      case scenario do
        :activity_args ->
          Temporal.Workflow.start_activity("semantic-activity", [value], id: "activity-1")

        :activity_headers ->
          Temporal.Workflow.start_activity("semantic-activity", ["same"],
            id: "activity-1",
            headers: %{"trace" => value}
          )

        :activity_task_queue ->
          Temporal.Workflow.start_activity("semantic-activity", ["same"],
            id: "activity-1",
            task_queue: value
          )

        :timer_duration ->
          Temporal.Workflow.start_timer(value, id: "timer-1")

        :child_args ->
          Temporal.Workflow.start_child("semantic-child", [value], id: "child-1")

        :nexus_input ->
          Temporal.Workflow.start_nexus("endpoint", "service", "operation", value)

        :external_signal_args ->
          "target-workflow"
          |> Temporal.Workflow.external_handle("target-run")
          |> Temporal.Workflow.signal_external("ready", [value])

        :external_signal_run_id ->
          "target-workflow"
          |> Temporal.Workflow.external_handle(value)
          |> Temporal.Workflow.signal_external("ready", ["same"])

        :memo ->
          Temporal.Workflow.upsert_memo(%{"value" => value})

        :search_attributes ->
          Temporal.Workflow.upsert_search_attributes(%{
            Temporal.Common.SearchAttributes.key("CustomKeywordField", :keyword) => value
          })
      end

      :done
    end
  end

  test "requests eager Activity dispatch on the Workflow's own Task Queue" do
    assert {:ok, result} =
             Runtime.run(EagerActivityWorkflow, task(), base_events(["Ada"]), runtime_options())

    assert [
             %{
               command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
               attributes: {:schedule_activity_task_command_attributes, attrs}
             },
             %{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}
           ] = result.commands

    assert attrs.request_eager_execution
  end

  test "rejects eager Activity dispatch to a different Task Queue" do
    assert {:ok, result} =
             Runtime.run(
               EagerOtherQueueActivityWorkflow,
               task(),
               base_events(["Ada"]),
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             result.commands

    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    assert [message] = decode(attrs.result)
    assert message =~ "eager Activity execution requires the Workflow's own Task Queue"
  end

  test "schedules an Activity when eager execution is explicitly disabled" do
    assert {:ok, result} =
             Runtime.run(
               ExplicitNonEagerActivityWorkflow,
               task(),
               base_events(["Ada"]),
               runtime_options()
             )

    assert result.blocked?

    assert [
             %{
               command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
               attributes: {:schedule_activity_task_command_attributes, attrs}
             }
           ] = result.commands

    refute attrs.request_eager_execution
  end

  test "schedules an Activity, blocks, and deterministically replays its result" do
    task = task()
    events = base_events(["Ada"])

    assert {:ok, first} = Runtime.run(ActivityWorkflow, task, events, runtime_options())
    assert first.blocked?
    assert [%{command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK}] = first.commands

    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({5, :second}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "greeting"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["Ada"])
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
        :activity_task_completed_event_attributes,
        %V1.ActivityTaskCompletedEventAttributes{
          scheduled_event_id: 4,
          result: encode(["HELLO ADA"])
        }
      )

    replay_task = %{task | previous_started_event_id: 3, started_event_id: 7}
    replay_events = events ++ [scheduled, completed, workflow_task_started(7)]

    assert {:ok, replay} =
             Runtime.run(ActivityWorkflow, replay_task, replay_events, runtime_options())

    refute replay.blocked?

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             replay.commands

    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    assert decode(attrs.result) == ["HELLO ADA"]
  end

  test "incrementally indexed sticky history is equivalent to a full-history replay" do
    initial_events = base_events(["Ada"])

    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({5, :second}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "greeting"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["Ada"])
        }
      )

    completed =
      event(
        5,
        :EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
        :activity_task_completed_event_attributes,
        %V1.ActivityTaskCompletedEventAttributes{
          scheduled_event_id: 4,
          result: encode(["HELLO ADA"])
        }
      )

    delta = [scheduled, completed, workflow_task_started(6)]
    codec = Codec.from_options(runtime_options())
    incremental = initial_events |> Index.build(codec) |> Index.append(delta, codec)
    complete = Index.build(initial_events ++ delta, codec)

    assert incremental == complete
    assert incremental.history_length == 6

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 6}

    assert Runtime.run(ActivityWorkflow, replay_task, incremental, runtime_options()) ==
             Runtime.run(ActivityWorkflow, replay_task, complete, runtime_options())
  end

  test "detects command changes against persisted history" do
    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({5, :second}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "greeting"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"}
        }
      )

    assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _} =
             Runtime.run(
               WrongActivityWorkflow,
               task(),
               base_events(["Ada"]) ++ [scheduled],
               runtime_options()
             )
  end

  test "replays commands whose recorded options match" do
    for {scenario, current, _persisted} <- semantic_command_cases() do
      history =
        base_events([scenario, current]) ++
          [semantic_command_event(scenario, current), workflow_task_started(5)]

      replay_task = %{task() | previous_started_event_id: 3, started_event_id: 5}

      assert {:ok, result} =
               Runtime.run(SemanticCommandWorkflow, replay_task, history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end
  end

  test "a payload codec with a nondeterministic nonce does not break replay" do
    options = Keyword.put(runtime_options(), :payload_codecs, [NondeterministicPayloadCodec])
    codec = Codec.from_options(options)

    scheduled =
      event(
        4,
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "activity-1",
          activity_type: %ActivityType{name: "semantic-activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: Codec.encode(codec, ["same"])
        }
      )

    history =
      base_events([:activity_args, "same"]) ++ [scheduled, workflow_task_started(5)]

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 5}

    assert {:ok, result} =
             Runtime.run(SemanticCommandWorkflow, replay_task, history, options)

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "replays commands whose options changed but whose identity did not" do
    for {scenario, current, persisted} <- semantic_command_cases() do
      history =
        base_events([scenario, current]) ++
          [semantic_command_event(scenario, persisted), workflow_task_started(5)]

      replay_task = %{task() | previous_started_event_id: 3, started_event_id: 5}

      assert {:ok, result} =
               Runtime.run(SemanticCommandWorkflow, replay_task, history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end
  end

  test "records and reuses side effects" do
    assert {:ok, first} =
             Runtime.run(SideEffectWorkflow, task(), base_events([]), runtime_options())

    assert_received :side_effect_executed
    [marker_command, _complete] = first.commands
    {:record_marker_command_attributes, marker_attrs} = marker_command.attributes

    marker_event =
      event(
        4,
        :EVENT_TYPE_MARKER_RECORDED,
        :marker_recorded_event_attributes,
        %V1.MarkerRecordedEventAttributes{
          marker_name: marker_attrs.marker_name,
          details: marker_attrs.details,
          workflow_task_completed_event_id: 3
        }
      )

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 5}

    assert {:ok, replay} =
             Runtime.run(
               SideEffectWorkflow,
               replay_task,
               base_events([]) ++ [marker_event, workflow_task_started(5)],
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION} = command] =
             replay.commands

    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    assert decode(attrs.result) == ["recorded"]
    refute_received :side_effect_executed
  end

  test "delivers Signals at their historical command boundary" do
    timer_started =
      event(
        4,
        :EVENT_TYPE_TIMER_STARTED,
        :timer_started_event_attributes,
        %V1.TimerStartedEventAttributes{
          timer_id: "condition-timer-1",
          start_to_fire_timeout: Duration.to_proto({1, :hour})
        }
      )

    signal =
      event(
        5,
        :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        :workflow_execution_signaled_event_attributes,
        %V1.WorkflowExecutionSignaledEventAttributes{signal_name: "ready", input: encode([])}
      )

    timer_cancelled =
      event(
        6,
        :EVENT_TYPE_TIMER_CANCELED,
        :timer_canceled_event_attributes,
        %V1.TimerCanceledEventAttributes{timer_id: "condition-timer-1", started_event_id: 4}
      )

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

    assert {:ok, result} =
             Runtime.run(
               TimedConditionWorkflow,
               replay_task,
               base_events([]) ++
                 [timer_started, signal, timer_cancelled, workflow_task_started(7)],
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "delivers historical Signals and Updates in cross-kind Event History order" do
    timer = ordered_delivery_timer()

    cases = [
      {[ordered_signal(5), admitted_update(6)], [:signal, :update]},
      {[admitted_update(5), ordered_signal(6)], [:update, :signal]}
    ]

    for {external_events, expected} <- cases do
      history = base_events([]) ++ [timer] ++ external_events ++ [workflow_task_started(7)]
      index = Index.build(history, Codec.from_options(runtime_options()))

      assert Enum.map(index.external_delivery_order, &{&1.event_id, &1.kind}) ==
               Enum.zip([5, 6], expected)

      replay_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

      assert {:ok, result} =
               Runtime.run(
                 OrderedExternalEventsWorkflow,
                 replay_task,
                 index,
                 runtime_options()
               )

      assert workflow_result(result) == expected
    end
  end

  test "positions incoming Updates by sequencing_event_id among historical Signals" do
    history =
      base_events([]) ++
        [ordered_delivery_timer(), ordered_signal(5), workflow_task_started(7)]

    cases = [
      {4, [:update, :signal]},
      {6, [:signal, :update]}
    ]

    for {sequencing_event_id, expected} <- cases do
      replay_task = %{
        task()
        | previous_started_event_id: 3,
          started_event_id: 7,
          messages: [update_message("record", [:update], sequencing_event_id)]
      }

      assert {:ok, result} =
               Runtime.run(
                 OrderedExternalEventsWorkflow,
                 replay_task,
                 history,
                 runtime_options()
               )

      assert workflow_result(result) == expected
    end
  end

  test "executes one Update handler for admitted, accepted, and completed history" do
    request = update_request("record", [:update])

    accepted =
      event(
        6,
        :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
        :workflow_execution_update_accepted_event_attributes,
        %V1.WorkflowExecutionUpdateAcceptedEventAttributes{
          protocol_instance_id: "update-1",
          accepted_request_message_id: "update-1/request",
          accepted_request_sequencing_event_id: 5,
          accepted_request: request
        }
      )

    completed =
      event(
        7,
        :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
        :workflow_execution_update_completed_event_attributes,
        %V1.WorkflowExecutionUpdateCompletedEventAttributes{
          meta: request.meta,
          outcome: %Temporal.Api.Update.V1.Outcome{value: {:success, encode([[:update]])}}
        }
      )

    history =
      base_events([]) ++
        [
          ordered_delivery_timer(),
          admitted_update(5),
          accepted,
          completed,
          workflow_task_started(8)
        ]

    codec = Codec.from_options(runtime_options())
    index = Index.build(history, codec)

    assert [%{kind: :update, id: "update-1", event_id: 5}] =
             index.external_delivery_order

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:ok, result} =
             Runtime.run(
               OrderedExternalEventsWorkflow,
               replay_task,
               index,
               runtime_options()
             )

    assert workflow_result(result) == [:update]
    assert result.messages == []
  end

  test "buffers missing handlers without blocking later deliverable events" do
    history =
      base_events([]) ++
        [
          ordered_delivery_timer(),
          ordered_signal(5, "missing", :ignored),
          admitted_update(6),
          workflow_task_started(7)
        ]

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

    assert {:ok, result} =
             Runtime.run(
               OrderedExternalEventsWorkflow,
               replay_task,
               history,
               runtime_options()
             )

    assert workflow_result(result) == [:update]
  end

  test "replays completed Update protocol commands without re-emitting messages" do
    request = protocol_request()

    history =
      protocol_history(
        [:accept, {:return, :done}],
        [protocol_accepted(6, request), protocol_completed(7, request.meta, {:success, :done})],
        8
      )

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:ok, result} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               replay_task,
               history,
               runtime_options()
             )

    assert workflow_result(result) == [:handled]
    assert result.messages == []
    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
  end

  test "replays Update protocol semantics across different codec ciphertext" do
    options = Keyword.put(runtime_options(), :payload_codecs, [NondeterministicPayloadCodec])
    codec = Codec.from_options(options)

    request = %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{
        name: "protocol",
        args: Codec.encode(codec, ["input"])
      }
    }

    completed =
      event(
        7,
        :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
        :workflow_execution_update_completed_event_attributes,
        %V1.WorkflowExecutionUpdateCompletedEventAttributes{
          meta: request.meta,
          accepted_event_id: 6,
          outcome: %Temporal.Api.Update.V1.Outcome{
            value: {:success, Codec.encode(codec, [:done])}
          }
        }
      )

    history =
      base_events([:accept, {:return, :done}]) ++
        [
          protocol_timer(),
          protocol_admitted(5, request),
          protocol_accepted(6, request),
          completed,
          workflow_task_started(8)
        ]

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:ok, result} =
             Runtime.run(UpdateProtocolReplayWorkflow, replay_task, history, options)

    assert workflow_result(result, codec) == [:handled]
    assert result.messages == []
  end

  test "replays acceptance and emits only a genuinely new Update completion" do
    request = protocol_request()

    history =
      protocol_history(
        [:accept, {:return, :done}],
        [protocol_accepted(6, request)],
        7
      )

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

    assert {:ok, result} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               replay_task,
               history,
               runtime_options()
             )

    assert Enum.map(result.messages, & &1.id) == ["update-1/complete"]

    assert Enum.map(result.commands, & &1.command_type) == [
             :COMMAND_TYPE_PROTOCOL_MESSAGE,
             :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
           ]

    response = Temporal.Api.Update.V1.Response.decode(hd(result.messages).body.value)
    assert {:success, payloads} = response.outcome.value
    assert decode(payloads) == [:done]
  end

  test "detects changed Update validator acceptance and rejection outcomes" do
    request = protocol_request()

    cases = [
      {
        [:accept, {:return, :done}],
        [protocol_rejected(6, request)],
        7
      },
      {
        [:reject, {:return, :done}],
        [protocol_accepted(6, request)],
        7
      }
    ]

    for {workflow_args, lifecycle, started_event_id} <- cases do
      history = protocol_history(workflow_args, lifecycle, started_event_id)
      replay_task = %{task() | previous_started_event_id: 3, started_event_id: started_event_id}

      assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _stacktrace} =
               Runtime.run(
                 UpdateProtocolReplayWorkflow,
                 replay_task,
                 history,
                 runtime_options()
               )
    end
  end

  test "replays a rejection, and an Update outcome that changed without changing identity" do
    request = protocol_request()

    rejected_history =
      protocol_history([:reject, {:return, :unused}], [protocol_rejected(6, request)], 7)

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

    assert {:ok, rejected} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               replay_task,
               rejected_history,
               runtime_options()
             )

    assert workflow_result(rejected) == []
    assert rejected.messages == []

    changed_result_history =
      protocol_history(
        [:accept, {:return, :current}],
        [
          protocol_accepted(6, request),
          protocol_completed(7, request.meta, {:success, :persisted})
        ],
        8
      )

    changed_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:ok, _changed} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               changed_task,
               changed_result_history,
               runtime_options()
             )
  end

  test "replays an Update completion failure without comparing its message or stacktrace" do
    request = protocol_request()

    matching_history =
      protocol_history(
        [:accept, {:raise, "boom"}],
        [
          protocol_accepted(6, request),
          protocol_completed(7, request.meta, {:failure, "boom"})
        ],
        8
      )

    replay_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:ok, matching} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               replay_task,
               matching_history,
               runtime_options()
             )

    assert workflow_result(matching) == [:handled]
    assert matching.messages == []

    changed_history =
      protocol_history(
        [:accept, {:raise, "current"}],
        [
          protocol_accepted(6, request),
          protocol_completed(7, request.meta, {:failure, "persisted"})
        ],
        8
      )

    assert {:ok, _changed} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               replay_task,
               changed_history,
               runtime_options()
             )
  end

  test "detects missing and reordered Update protocol commands around Workflow commands" do
    request = protocol_request()

    missing_completion =
      protocol_history(
        [:accept, :block],
        [protocol_accepted(6, request), protocol_completed(7, request.meta, {:success, :done})],
        8
      )

    missing_task = %{task() | previous_started_event_id: 3, started_event_id: 8}

    assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _stacktrace} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               missing_task,
               missing_completion,
               runtime_options()
             )

    missing_acceptance =
      protocol_history(
        [:accept, {:return, :done}],
        [protocol_completed(6, request.meta, {:success, :done})],
        7
      )

    missing_acceptance_task = %{task() | previous_started_event_id: 3, started_event_id: 7}

    assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _stacktrace} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               missing_acceptance_task,
               missing_acceptance,
               runtime_options()
             )

    matching_order = protocol_activity_history(false)
    matching_index = Index.build(matching_order, Codec.from_options(runtime_options()))

    assert matching_index.command_count == 4

    assert matching_index.command_signatures
           |> Enum.reverse()
           |> Enum.map(&elem(&1, 0)) == [
             :timer,
             :update_acceptance,
             :activity,
             :update_completion
           ]

    matching_order_task = %{task() | previous_started_event_id: 3, started_event_id: 9}

    assert {:ok, matching} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               matching_order_task,
               matching_index,
               runtime_options()
             )

    assert workflow_result(matching) == [:handled]

    reordered = protocol_activity_history(true)

    assert {:error, {:error, %Temporal.Failure.DeterminismError{}}, _stacktrace} =
             Runtime.run(
               UpdateProtocolReplayWorkflow,
               matching_order_task,
               reordered,
               runtime_options()
             )
  end

  test "accepts and completes Workflow Updates through protocol messages" do
    request = %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{name: "add", args: encode([4])}
    }

    message = %Temporal.Api.Protocol.V1.Message{
      id: "update-1/request",
      protocol_instance_id: "update-1",
      sequencing_id: {:event_id, 3},
      body: %Google.Protobuf.Any{
        type_url: "type.googleapis.com/temporal.api.update.v1.Request",
        value: Protobuf.encode(request)
      }
    }

    update_task = %{task() | messages: [message]}

    assert {:ok, result} =
             Runtime.run(UpdateWorkflow, update_task, base_events([]), runtime_options())

    assert Enum.map(result.messages, & &1.id) == ["update-1/accept", "update-1/complete"]

    assert [
             %{command_type: :COMMAND_TYPE_PROTOCOL_MESSAGE},
             %{command_type: :COMMAND_TYPE_PROTOCOL_MESSAGE},
             %{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}
           ] = result.commands

    completion = List.last(result.messages)
    response = Temporal.Api.Update.V1.Response.decode(completion.body.value)
    assert {:success, payloads} = response.outcome.value
    assert decode(payloads) == [4]
  end

  test "delivers signals before conditions and answers queries from replayed state" do
    signal =
      event(
        4,
        :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        :workflow_execution_signaled_event_attributes,
        %V1.WorkflowExecutionSignaledEventAttributes{
          signal_name: "increment",
          input: encode([3])
        }
      )

    query = %WorkflowQuery{query_type: "value", query_args: encode([])}

    task = %{
      task()
      | queries: %{"query-1" => query},
        previous_started_event_id: 3,
        started_event_id: 5
    }

    assert {:ok, result} =
             Runtime.run(
               SignalWorkflow,
               task,
               base_events([]) ++ [signal, workflow_task_started(5)],
               runtime_options()
             )

    assert %{result_type: :QUERY_RESULT_TYPE_ANSWERED, answer: answer} =
             result.query_results["query-1"]

    assert decode(answer) == [3]
  end

  test "prevents Query handlers from mutating state or emitting commands" do
    read_only_task = %{
      task()
      | queries: %{
          "mutate" => %WorkflowQuery{query_type: "mutate", query_args: encode([])},
          "command" => %WorkflowQuery{query_type: "command", query_args: encode([])},
          "block" => %WorkflowQuery{query_type: "block", query_args: encode([])},
          "value" => %WorkflowQuery{query_type: "value", query_args: encode([])}
        }
    }

    assert {:ok, result} =
             Runtime.run(
               ReadOnlyHandlersWorkflow,
               read_only_task,
               base_events([]),
               runtime_options()
             )

    assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands

    for id <- ["mutate", "command", "block"] do
      assert %{result_type: :QUERY_RESULT_TYPE_FAILED, error_message: message} =
               result.query_results[id]

      assert message =~ "Temporal.Failure.ApplicationError"
      assert message =~ "not allowed in Query handlers"
      assert {:application_failure_info, info} = result.query_results[id].failure.failure_info
      assert info.type == "ReadOnlyContextError"
      assert info.non_retryable
    end

    assert %{result_type: :QUERY_RESULT_TYPE_ANSWERED, answer: answer} =
             result.query_results["value"]

    assert decode(answer) == [7]
  end

  test "rejects Update validators that mutate state or emit commands" do
    for name <- ["mutate-validator", "command-validator", "block-validator"] do
      read_only_task = %{task() | messages: [update_message(name, [])]}

      assert {:ok, result} =
               Runtime.run(
                 ReadOnlyHandlersWorkflow,
                 read_only_task,
                 base_events([]),
                 runtime_options()
               )

      assert Enum.map(result.commands, & &1.command_type) == [
               :COMMAND_TYPE_PROTOCOL_MESSAGE,
               :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
             ]

      assert [rejection] = result.messages
      assert rejection.id == "update-1/reject"
      body = Temporal.Api.Update.V1.Rejection.decode(rejection.body.value)
      assert body.failure.message =~ "not allowed in Workflow Update validator handlers"
      assert {:application_failure_info, info} = body.failure.failure_info
      assert info.type == "ReadOnlyContextError"
      assert info.non_retryable
    end
  end

  test "does not leak timed condition counters out of Update validators" do
    read_only_task = %{task() | messages: [update_message("condition", [])]}

    assert {:ok, result} =
             Runtime.run(
               ReadOnlyConditionCounterWorkflow,
               read_only_task,
               base_events([]),
               runtime_options()
             )

    assert result.blocked?

    assert [
             %{command_type: :COMMAND_TYPE_PROTOCOL_MESSAGE},
             %{
               command_type: :COMMAND_TYPE_START_TIMER,
               attributes: {:start_timer_command_attributes, timer_attrs}
             }
           ] = result.commands

    assert timer_attrs.timer_id == "condition-timer-1"
    assert [rejection] = result.messages
    body = Temporal.Api.Update.V1.Rejection.decode(rejection.body.value)
    assert {:application_failure_info, info} = body.failure.failure_info
    assert info.type == "ReadOnlyContextError"
  end

  test "rejects invalid Updates without accepting or executing them" do
    update_task = %{task() | messages: [update_message("add", [-1])]}

    assert {:ok, result} =
             Runtime.run(UpdateWorkflow, update_task, base_events([]), runtime_options())

    assert Enum.map(result.messages, & &1.id) == ["update-1/reject"]

    assert Enum.map(result.commands, & &1.command_type) == [
             :COMMAND_TYPE_PROTOCOL_MESSAGE,
             :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
           ]

    rejection = Temporal.Api.Update.V1.Rejection.decode(hd(result.messages).body.value)
    assert rejection.failure.message == "Workflow Update validation failed"

    assert rejection.failure.failure_info |> elem(1) |> Map.fetch!(:type) ==
             "UpdateValidationError"
  end

  test "returns a failed Update outcome when its handler raises" do
    update_task = %{task() | messages: [update_message("explode", [])]}

    assert {:ok, result} =
             Runtime.run(FailingUpdateWorkflow, update_task, base_events([]), runtime_options())

    assert Enum.map(result.messages, & &1.id) == ["update-1/accept", "update-1/complete"]
    completion = List.last(result.messages)
    response = Temporal.Api.Update.V1.Response.decode(completion.body.value)
    assert {:failure, failure} = response.outcome.value
    assert failure.message == "update exploded"
  end

  test "fails unknown Queries and serves default Signal and Query handlers" do
    unknown_query_task = %{
      task()
      | queries: %{
          "unknown" => %WorkflowQuery{query_type: "missing", query_args: encode([])}
        }
    }

    assert {:ok, unknown} =
             Runtime.run(SignalWorkflow, unknown_query_task, base_events([]), runtime_options())

    assert %{result_type: :QUERY_RESULT_TYPE_FAILED, error_message: message} =
             unknown.query_results["unknown"]

    assert message =~ "no query handler registered for missing"

    signal =
      event(
        4,
        :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        :workflow_execution_signaled_event_attributes,
        %V1.WorkflowExecutionSignaledEventAttributes{
          signal_name: "unknown-signal",
          input: encode([42])
        }
      )

    default_task = %{
      task()
      | queries: %{
          "default" => %WorkflowQuery{query_type: "unknown-query", query_args: encode([:arg])}
        },
        previous_started_event_id: 3,
        started_event_id: 5
    }

    assert {:ok, default_result} =
             Runtime.run(
               DefaultHandlerWorkflow,
               default_task,
               base_events([]) ++ [signal, workflow_task_started(5)],
               runtime_options()
             )

    assert %{result_type: :QUERY_RESULT_TYPE_ANSWERED, answer: answer} =
             default_result.query_results["default"]

    assert decode(answer) == [{"unknown-query", [:arg], {"unknown-signal", [42]}}]
  end

  test "tracks explicit and non-cancellable Workflow cancellation scopes" do
    assert {:ok, scoped} =
             Runtime.run(CancellationScopeWorkflow, task(), base_events([]), runtime_options())

    [command] = scoped.commands
    {:complete_workflow_execution_command_attributes, attrs} = command.attributes
    assert decode(attrs.result) == [{true, true, false, false, false}]

    cancellation =
      event(
        4,
        :EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        :workflow_execution_cancel_requested_event_attributes,
        %V1.WorkflowExecutionCancelRequestedEventAttributes{cause: "test"}
      )

    root_task = %{task() | previous_started_event_id: 3, started_event_id: 5}

    assert {:ok, root} =
             Runtime.run(
               RootCancellationScopeWorkflow,
               root_task,
               base_events([]) ++ [cancellation, workflow_task_started(5)],
               runtime_options()
             )

    [root_command] = root.commands
    {:complete_workflow_execution_command_attributes, root_attrs} = root_command.attributes
    assert decode(root_attrs.result) == [{false, true}]
  end

  test "encodes Workflow, Update, and Query list results as one payload" do
    for expected <- [[], ["first", "second"]] do
      request = %Temporal.Api.Update.V1.Request{
        meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
        input: %Temporal.Api.Update.V1.Input{name: "result", args: encode([expected])}
      }

      message = %Temporal.Api.Protocol.V1.Message{
        id: "update-1/request",
        protocol_instance_id: "update-1",
        sequencing_id: {:event_id, 3},
        body: %Google.Protobuf.Any{
          type_url: "type.googleapis.com/temporal.api.update.v1.Request",
          value: Protobuf.encode(request)
        }
      }

      result_task = %{
        task()
        | messages: [message],
          queries: %{
            "query-1" => %WorkflowQuery{query_type: "result", query_args: encode([])}
          }
      }

      assert {:ok, result} =
               Runtime.run(
                 SingularResultWorkflow,
                 result_task,
                 base_events([expected]),
                 runtime_options()
               )

      complete =
        Enum.find(result.commands, fn command ->
          command.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION
        end)

      assert {:complete_workflow_execution_command_attributes, complete_attrs} =
               complete.attributes

      assert_single_result(complete_attrs.result, expected)

      completion = Enum.find(result.messages, &(&1.id == "update-1/complete"))
      response = Temporal.Api.Update.V1.Response.decode(completion.body.value)
      assert {:success, update_result} = response.outcome.value
      assert_single_result(update_result, expected)

      assert %{result_type: :QUERY_RESULT_TYPE_ANSWERED, answer: query_result} =
               result.query_results["query-1"]

      assert_single_result(query_result, expected)
    end
  end

  defp protocol_request do
    %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{name: "protocol", args: encode(["input"])}
    }
  end

  defp protocol_timer do
    event(
      4,
      :EVENT_TYPE_TIMER_STARTED,
      :timer_started_event_attributes,
      %V1.TimerStartedEventAttributes{
        timer_id: "protocol-boundary",
        start_to_fire_timeout: Duration.to_proto({1, :hour})
      }
    )
  end

  defp protocol_admitted(event_id, request) do
    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      :workflow_execution_update_admitted_event_attributes,
      %V1.WorkflowExecutionUpdateAdmittedEventAttributes{request: request}
    )
  end

  defp protocol_accepted(event_id, request) do
    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      :workflow_execution_update_accepted_event_attributes,
      %V1.WorkflowExecutionUpdateAcceptedEventAttributes{
        protocol_instance_id: "update-1",
        accepted_request_message_id: "update-1/request",
        accepted_request_sequencing_event_id: 5,
        accepted_request: request
      }
    )
  end

  defp protocol_rejected(event_id, request) do
    error = %Temporal.Failure.ApplicationError{
      message: "Workflow Update validation failed",
      type: "UpdateValidationError"
    }

    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED,
      :workflow_execution_update_rejected_event_attributes,
      %V1.WorkflowExecutionUpdateRejectedEventAttributes{
        protocol_instance_id: "update-1",
        rejected_request_message_id: "update-1/request",
        rejected_request_sequencing_event_id: 5,
        rejected_request: request,
        failure: FailureConverter.to_failure(error, [], Codec.from_options(runtime_options()))
      }
    )
  end

  defp protocol_completed(event_id, meta, outcome, accepted_event_id \\ 6) do
    value =
      case outcome do
        {:success, result} ->
          {:success, encode([result])}

        {:failure, message} ->
          failure =
            FailureConverter.to_failure(
              RuntimeError.exception(message),
              [],
              Codec.from_options(runtime_options())
            )

          {:failure, failure}
      end

    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
      :workflow_execution_update_completed_event_attributes,
      %V1.WorkflowExecutionUpdateCompletedEventAttributes{
        meta: meta,
        accepted_event_id: accepted_event_id,
        outcome: %Temporal.Api.Update.V1.Outcome{value: value}
      }
    )
  end

  defp protocol_history(workflow_args, lifecycle_events, started_event_id) do
    request = protocol_request()

    base_events(workflow_args) ++
      [protocol_timer(), protocol_admitted(5, request)] ++
      lifecycle_events ++ [workflow_task_started(started_event_id)]
  end

  defp protocol_activity_history(reordered?) do
    request = protocol_request()

    activity =
      event(
        if(reordered?, do: 6, else: 7),
        :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        :activity_task_scheduled_event_attributes,
        %V1.ActivityTaskScheduledEventAttributes{
          start_to_close_timeout: Duration.to_proto({10, :minute}),
          activity_id: "update-activity",
          activity_type: %ActivityType{name: "protocol-activity"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: encode(["input"])
        }
      )

    accepted = protocol_accepted(if(reordered?, do: 7, else: 6), request)
    accepted_event_id = if reordered?, do: 7, else: 6

    completed =
      protocol_completed(8, request.meta, {:success, :activity_result}, accepted_event_id)

    ordered =
      if reordered?, do: [activity, accepted, completed], else: [accepted, activity, completed]

    protocol_history([:accept, :activity], ordered, 9)
  end

  defp ordered_delivery_timer do
    event(
      4,
      :EVENT_TYPE_TIMER_STARTED,
      :timer_started_event_attributes,
      %V1.TimerStartedEventAttributes{
        timer_id: "delivery-boundary",
        start_to_fire_timeout: Duration.to_proto({1, :hour})
      }
    )
  end

  defp ordered_signal(event_id, name \\ "record", value \\ :signal) do
    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      :workflow_execution_signaled_event_attributes,
      %V1.WorkflowExecutionSignaledEventAttributes{
        signal_name: name,
        input: encode([value])
      }
    )
  end

  defp admitted_update(event_id) do
    event(
      event_id,
      :EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      :workflow_execution_update_admitted_event_attributes,
      %V1.WorkflowExecutionUpdateAdmittedEventAttributes{
        request: update_request("record", [:update])
      }
    )
  end

  defp update_request(name, args) do
    %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{name: name, args: encode(args)}
    }
  end

  defp workflow_result(result, codec \\ nil) do
    command =
      Enum.find(result.commands, &(&1.command_type == :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION))

    {:complete_workflow_execution_command_attributes, attrs} = command.attributes

    payloads = if codec, do: Codec.decode(codec, attrs.result), else: decode(attrs.result)
    List.first(payloads)
  end

  defp semantic_command_cases do
    [
      {:activity_args, "current-arg", "persisted-arg"},
      {:activity_headers, "current-header", "persisted-header"},
      {:activity_task_queue, "current-queue", "persisted-queue"},
      {:timer_duration, {2, :second}, {1, :second}},
      {:child_args, "current-child-arg", "persisted-child-arg"},
      {:nexus_input, "current-nexus-input", "persisted-nexus-input"},
      {:external_signal_args, "current-signal-arg", "persisted-signal-arg"},
      {:external_signal_run_id, "current-run", "persisted-run"},
      {:memo, "current-memo", "persisted-memo"},
      {:search_attributes, "current-search", "persisted-search"}
    ]
  end

  defp semantic_command_event(:activity_args, value) do
    event(
      4,
      :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      :activity_task_scheduled_event_attributes,
      %V1.ActivityTaskScheduledEventAttributes{
        start_to_close_timeout: Duration.to_proto({10, :minute}),
        activity_id: "activity-1",
        activity_type: %ActivityType{name: "semantic-activity"},
        task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
        input: encode([value])
      }
    )
  end

  defp semantic_command_event(:activity_headers, value) do
    event(
      4,
      :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      :activity_task_scheduled_event_attributes,
      %V1.ActivityTaskScheduledEventAttributes{
        start_to_close_timeout: Duration.to_proto({10, :minute}),
        activity_id: "activity-1",
        activity_type: %ActivityType{name: "semantic-activity"},
        task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
        input: encode(["same"]),
        header: %Header{fields: %{"trace" => encode_one(value)}}
      }
    )
  end

  defp semantic_command_event(:activity_task_queue, value) do
    event(
      4,
      :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      :activity_task_scheduled_event_attributes,
      %V1.ActivityTaskScheduledEventAttributes{
        start_to_close_timeout: Duration.to_proto({10, :minute}),
        activity_id: "activity-1",
        activity_type: %ActivityType{name: "semantic-activity"},
        task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: value},
        input: encode(["same"])
      }
    )
  end

  defp semantic_command_event(:timer_duration, value) do
    event(
      4,
      :EVENT_TYPE_TIMER_STARTED,
      :timer_started_event_attributes,
      %V1.TimerStartedEventAttributes{
        timer_id: "timer-1",
        start_to_fire_timeout: Duration.to_proto(value)
      }
    )
  end

  defp semantic_command_event(:child_args, value) do
    event(
      4,
      :EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
      :start_child_workflow_execution_initiated_event_attributes,
      %V1.StartChildWorkflowExecutionInitiatedEventAttributes{
        namespace: "",
        workflow_id: "child-1",
        workflow_type: %WorkflowType{name: "semantic-child"},
        task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
        input: encode([value])
      }
    )
  end

  defp semantic_command_event(:nexus_input, value) do
    event(
      4,
      :EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      :nexus_operation_scheduled_event_attributes,
      %V1.NexusOperationScheduledEventAttributes{
        endpoint: "endpoint",
        service: "service",
        operation: "operation",
        input: encode_one(value)
      }
    )
  end

  defp semantic_command_event(:external_signal_args, value) do
    event(
      4,
      :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      :signal_external_workflow_execution_initiated_event_attributes,
      %V1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
        namespace: "",
        workflow_execution: %WorkflowExecution{
          workflow_id: "target-workflow",
          run_id: "target-run"
        },
        signal_name: "ready",
        input: encode([value]),
        control: "external-signal-1"
      }
    )
  end

  defp semantic_command_event(:external_signal_run_id, value) do
    event(
      4,
      :EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      :signal_external_workflow_execution_initiated_event_attributes,
      %V1.SignalExternalWorkflowExecutionInitiatedEventAttributes{
        namespace: "",
        workflow_execution: %WorkflowExecution{
          workflow_id: "target-workflow",
          run_id: value
        },
        signal_name: "ready",
        input: encode(["same"]),
        control: "external-signal-1"
      }
    )
  end

  defp semantic_command_event(:memo, value) do
    event(
      4,
      :EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED,
      :workflow_properties_modified_event_attributes,
      %V1.WorkflowPropertiesModifiedEventAttributes{
        upserted_memo: %Memo{fields: %{"value" => encode_one(value)}}
      }
    )
  end

  defp semantic_command_event(:search_attributes, value) do
    event(
      4,
      :EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      :upsert_workflow_search_attributes_event_attributes,
      %V1.UpsertWorkflowSearchAttributesEventAttributes{
        search_attributes:
          SearchAttributes.to_proto(%{
            SearchAttributes.key("CustomKeywordField", :keyword) => value
          })
      }
    )
  end

  defp update_message(name, args, sequencing_event_id \\ 3) do
    request = update_request(name, args)

    %Temporal.Api.Protocol.V1.Message{
      id: "update-1/request",
      protocol_instance_id: "update-1",
      sequencing_id: {:event_id, sequencing_event_id},
      body: %Google.Protobuf.Any{
        type_url: "type.googleapis.com/temporal.api.update.v1.Request",
        value: Protobuf.encode(request)
      }
    }
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "activity-workflow"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp base_events(args) do
    started_attrs = %V1.WorkflowExecutionStartedEventAttributes{
      workflow_type: %WorkflowType{name: "activity-workflow"},
      task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      input: encode(args),
      attempt: 1,
      first_execution_run_id: "run-id",
      original_execution_run_id: "run-id"
    }

    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        started_attrs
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

  defp encode(values), do: DataConverter.encode(Temporal.Common.DataConverter.ErlangTerm, values)

  defp encode_one(value),
    do: DataConverter.encode_one!(Temporal.Common.DataConverter.ErlangTerm, value)

  defp decode(payloads),
    do: DataConverter.decode(Temporal.Common.DataConverter.ErlangTerm, payloads)

  defp assert_single_result(payloads, expected) do
    assert length(payloads.payloads) == 1
    assert decode(payloads) == [expected]
  end

  describe "default Update handler" do
    defmodule DefaultUpdateWorkflow do
      use Temporal.Workflow

      def execute([owner]) do
        Temporal.Workflow.set_update_handler("known", fn args ->
          send(owner, {:named_update, args})
          :named
        end)

        Temporal.Workflow.set_default_update_handler(fn [name | args] ->
          send(owner, {:default_update, name, args})
          {:handled, name}
        end)

        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "handles an Update whose name was never registered" do
      assert {:ok, _result} = run_update("unregistered", [1, 2], DefaultUpdateWorkflow)

      assert_received {:default_update, "unregistered", [1, 2]}
    end

    test "a registered handler still wins" do
      assert {:ok, _result} = run_update("known", [:arg], DefaultUpdateWorkflow)

      assert_received {:named_update, [:arg]}
      refute_received {:default_update, _, _}
    end

    test "the Update name is prepended, so one function can dispatch on it" do
      assert {:ok, _result} = run_update("some-name", [], DefaultUpdateWorkflow)

      assert_received {:default_update, "some-name", []}
    end
  end

  describe "user metadata" do
    defmodule SummarisedWorkflow do
      use Temporal.Workflow

      def execute(_args) do
        Temporal.Workflow.start_timer({1, :hour}, summary: "waiting for the payment window")

        Temporal.Workflow.start_activity(
          Temporal.Workflow.RuntimeTest.GreetingActivity,
          ["x"],
          start_to_close_timeout: {10, :second},
          summary: "charging the customer"
        )

        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "a summary rides along with the command so the UI can label it" do
      assert {:ok, result} =
               Runtime.run(SummarisedWorkflow, task(), base_events([]), runtime_options())

      [timer, activity | _] = result.commands

      assert timer.user_metadata.summary
      assert activity.user_metadata.summary

      assert timer.user_metadata.summary.metadata["encoding"] == "json/plain"
      assert Jason.decode!(timer.user_metadata.summary.data) == "waiting for the payment window"
    end

    test "a command with no summary carries no metadata at all" do
      assert {:ok, result} =
               Runtime.run(TimedConditionWorkflow, task(), base_events([]), runtime_options())

      for command <- result.commands do
        assert command.user_metadata == nil
      end
    end
  end

  describe "__stack_trace" do
    defmodule BlockedWorkflow do
      use Temporal.Workflow, name: "blocked-workflow"

      def execute(_args) do
        wait_for_approval()
      end

      defp wait_for_approval do
        result = Temporal.Workflow.condition(fn -> false end)
        {:approved, result}
      end
    end

    test "reports where a blocked Workflow is waiting" do
      assert %{result_type: :QUERY_RESULT_TYPE_ANSWERED} =
               answer = builtin_query(BlockedWorkflow, "__stack_trace")

      assert [trace] = decode_json(answer.answer)
      assert is_binary(trace)

      assert trace =~ "blocked on"
      assert trace =~ "condition"
      refute trace =~ "Temporal.Workflow.Runtime."
    end

    test "answers a plain string the Web UI can read" do
      answer = builtin_query(BlockedWorkflow, "__stack_trace")

      assert [payload] = answer.answer.payloads
      assert payload.metadata["encoding"] == "json/plain"
      assert is_binary(Jason.decode!(payload.data))
    end

    test "does not lead with the SDK's own capture frame" do
      assert [trace] =
               builtin_query(BlockedWorkflow, "__stack_trace")
               |> Map.fetch!(:answer)
               |> decode_json()

      refute trace =~ "Process.info"
      refute trace =~ "Temporal.Workflow.Runtime."
    end

    test "the enhanced form reports structured frames" do
      assert [trace] =
               builtin_query(BlockedWorkflow, "__enhanced_stack_trace")
               |> Map.fetch!(:answer)
               |> decode_json()

      assert trace["sdk"]["name"] == "temporal-elixir-sdk"
      assert [%{"locations" => locations}] = trace["stacks"]
      assert locations != []
      assert trace["sources"] == %{}

      assert Enum.any?(locations, & &1["internal_code"])
      assert Enum.all?(locations, &(&1["function_name"] != ""))

      user_frames =
        Enum.filter(
          locations,
          &String.starts_with?(&1["function_name"], "Temporal.Workflow.RuntimeTest")
        )

      assert user_frames != []
      assert Enum.all?(user_frames, &(&1["internal_code"] == false))
    end

    test "the enhanced form answers for a Workflow that is not blocked" do
      assert [%{"stacks" => []}] =
               builtin_query(SideEffectWorkflow, "__enhanced_stack_trace")
               |> Map.fetch!(:answer)
               |> decode_json()
    end

    test "says so when the Workflow is not blocked" do
      assert [trace] =
               builtin_query(SideEffectWorkflow, "__stack_trace")
               |> Map.fetch!(:answer)
               |> decode_json()

      assert trace =~ "not currently blocked"
    end
  end

  describe "__temporal_workflow_metadata" do
    defmodule MetadataWorkflow do
      use Temporal.Workflow, name: "metadata-workflow"

      def execute(_args) do
        Temporal.Workflow.set_query_handler("status", fn _ -> :ok end,
          description: "Current processing status"
        )

        Temporal.Workflow.set_signal_handler("cancel-order", fn _ -> :ok end,
          description: "Cancels the order in flight"
        )

        Temporal.Workflow.set_update_handler("adjust", fn _ -> :ok end)

        Temporal.Workflow.set_current_details("waiting on payment")
        Temporal.Workflow.condition(fn -> false end)
      end
    end

    test "reports the Workflow's handlers and current details" do
      answer = builtin_query(MetadataWorkflow, "__temporal_workflow_metadata")
      assert answer.result_type == :QUERY_RESULT_TYPE_ANSWERED

      assert [metadata] = decode_json(answer.answer)
      assert metadata["currentDetails"] == "waiting on payment"

      assert metadata["definition"]["type"] == "activity-workflow"

      queries = metadata["definition"]["queryDefinitions"]
      assert %{"name" => "status", "description" => "Current processing status"} in queries

      assert metadata["definition"]["signalDefinitions"] ==
               [%{"name" => "cancel-order", "description" => "Cancels the order in flight"}]

      assert metadata["definition"]["updateDefinitions"] ==
               [%{"name" => "adjust", "description" => ""}]
    end

    test "lists the built-in queries alongside the Workflow's own" do
      assert [metadata] =
               builtin_query(MetadataWorkflow, "__temporal_workflow_metadata")
               |> Map.fetch!(:answer)
               |> decode_json()

      names = Enum.map(metadata["definition"]["queryDefinitions"], & &1["name"])

      assert "__stack_trace" in names
      assert "__enhanced_stack_trace" in names
      assert "__temporal_workflow_metadata" in names
      assert "status" in names

      for definition <- metadata["definition"]["queryDefinitions"] do
        assert definition["description"] != nil
      end
    end

    test "answers even for a Workflow that registers nothing" do
      assert builtin_query(SideEffectWorkflow, "__temporal_workflow_metadata").result_type ==
               :QUERY_RESULT_TYPE_ANSWERED
    end
  end

  describe "built-in queries under a cross-SDK converter" do
    defmodule DetailedWorkflow do
      use Temporal.Workflow, name: "detailed-workflow"

      def execute(_args) do
        Temporal.Workflow.set_current_details("waiting")
        Temporal.Workflow.condition(fn -> false end)
      end
    end

    for query <- ["__stack_trace", "__enhanced_stack_trace", "__temporal_workflow_metadata"] do
      test "#{query} answers instead of failing the Workflow Task" do
        task = %{
          task()
          | queries: %{"q1" => %WorkflowQuery{query_type: unquote(query), query_args: nil}}
        }

        assert {:ok, result} =
                 Runtime.run(
                   DetailedWorkflow,
                   task,
                   base_events([]),
                   runtime_options() ++ [data_converter: :standard]
                 )

        assert result.query_results["q1"].result_type == :QUERY_RESULT_TYPE_ANSWERED
        assert [_answer] = decode_json(result.query_results["q1"].answer)
      end
    end
  end

  defp builtin_query(workflow, query_type) do
    task = %{
      task()
      | queries: %{"q1" => %WorkflowQuery{query_type: query_type, query_args: nil}}
    }

    assert {:ok, result} = Runtime.run(workflow, task, base_events([]), runtime_options())
    result.query_results["q1"]
  end

  defp decode_json(payloads),
    do: DataConverter.decode(Temporal.Common.DataConverter.JSON, payloads)

  defp run_update(name, args, workflow) do
    request = %Temporal.Api.Update.V1.Request{
      meta: %Temporal.Api.Update.V1.Meta{update_id: "update-1", identity: "test"},
      input: %Temporal.Api.Update.V1.Input{name: name, args: encode(args)}
    }

    message = %Temporal.Api.Protocol.V1.Message{
      id: "update-1/request",
      protocol_instance_id: "update-1",
      sequencing_id: {:event_id, 3},
      body: %Google.Protobuf.Any{
        type_url: "type.googleapis.com/temporal.api.update.v1.Request",
        value: Protobuf.encode(request)
      }
    }

    Runtime.run(
      workflow,
      %{task() | messages: [message]},
      base_events([self()]),
      runtime_options()
    )
  end

  defp runtime_options, do: [namespace: "default", task_queue: "test"]
end
