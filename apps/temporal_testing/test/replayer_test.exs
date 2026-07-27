defmodule Temporal.Testing.ReplayerTest do
  use ExUnit.Case, async: true

  import Temporal.Testing.Replayer, only: [assert_replays: 2]

  alias Temporal.Api.Common.V1.{Payload, Payloads, WorkflowType}
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Testing.Replayer

  defmodule GoodWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "replay-target"

    def execute([value]), do: "result:#{value}"
  end

  defmodule DivergentWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "replay-target"

    def execute([value]) do
      Temporal.Workflow.execute_activity(SomeActivity, [value],
        start_to_close_timeout: {10, :second}
      )
    end
  end

  defp history do
    payload = %Payload{
      metadata: %{"encoding" => "binary/erlang-term"},
      data: :erlang.term_to_binary("input")
    }

    result = %Payload{
      metadata: %{"encoding" => "binary/erlang-term"},
      data: :erlang.term_to_binary("result:input")
    }

    %History{
      events: [
        event(1, :workflow_execution_started_event_attributes, %{
          workflow_type: %WorkflowType{name: "replay-target"},
          task_queue: %TaskQueue{name: "replay-queue"},
          input: %Payloads{payloads: [payload]},
          attempt: 1
        }),
        event(2, :workflow_task_scheduled_event_attributes, %{
          task_queue: %TaskQueue{name: "replay-queue"}
        }),
        event(3, :workflow_task_started_event_attributes, %{scheduled_event_id: 2}),
        event(4, :workflow_task_completed_event_attributes, %{
          scheduled_event_id: 2,
          started_event_id: 3
        }),
        event(5, :workflow_execution_completed_event_attributes, %{
          result: %Payloads{payloads: [result]},
          workflow_task_completed_event_id: 4
        })
      ]
    }
  end

  defp event(id, kind, attrs) do
    struct = attribute_struct(kind)

    %Temporal.Api.History.V1.HistoryEvent{
      event_id: id,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id, nanos: 0},
      attributes: {kind, struct(struct, attrs)}
    }
  end

  defp attribute_struct(:workflow_execution_started_event_attributes),
    do: Temporal.Api.History.V1.WorkflowExecutionStartedEventAttributes

  defp attribute_struct(:workflow_task_scheduled_event_attributes),
    do: Temporal.Api.History.V1.WorkflowTaskScheduledEventAttributes

  defp attribute_struct(:workflow_task_started_event_attributes),
    do: Temporal.Api.History.V1.WorkflowTaskStartedEventAttributes

  defp attribute_struct(:workflow_task_completed_event_attributes),
    do: Temporal.Api.History.V1.WorkflowTaskCompletedEventAttributes

  defp attribute_struct(:workflow_execution_completed_event_attributes),
    do: Temporal.Api.History.V1.WorkflowExecutionCompletedEventAttributes

  describe "replay_history/3" do
    test "returns :ok for a history the Workflow reproduces" do
      assert :ok = Replayer.replay_history(GoodWorkflow, history())
    end

    test "returns an error for a Workflow that diverges" do
      assert {:error, _reason} = Replayer.replay_history(DivergentWorkflow, history())
    end
  end

  describe "replay_file/3" do
    test "reads and replays a JSON history" do
      path =
        Path.join(
          System.tmp_dir!(),
          "replay-#{System.unique_integer([:positive])}.json"
        )

      File.write!(path, Protobuf.JSON.encode!(history()))
      on_exit(fn -> File.rm(path) end)

      assert :ok = Replayer.replay_file(GoodWorkflow, path)
    end
  end

  describe "replay_stream/3" do
    test "returns :ok when every history replays" do
      assert :ok = Replayer.replay_stream(GoodWorkflow, [history(), history()])
    end

    test "halts on the first mismatch and reports which one failed" do
      histories = [{"good", history()}, {"bad", history()}, {"never-reached", history()}]
      owner = self()

      replay = fn workflow, {label, h} ->
        send(owner, {:replayed, label})

        if label == "bad",
          do: Replayer.replay_history(DivergentWorkflow, h),
          else: Replayer.replay_history(workflow, h)
      end

      assert {:error, {"bad", _reason}} =
               Replayer.replay_stream(GoodWorkflow, histories, replay: replay)

      assert_received {:replayed, "good"}
      assert_received {:replayed, "bad"}
      refute_received {:replayed, "never-reached"}
    end
  end

  describe "mixed-module batch API" do
    test "replay_histories/2 reports one result per history across modules" do
      assert [good, bad] =
               Replayer.replay_histories([
                 {GoodWorkflow, history()},
                 {DivergentWorkflow, history()}
               ])

      assert good.workflow == GoodWorkflow
      assert good.error == nil
      assert bad.workflow == DivergentWorkflow
      assert bad.error != nil
    end

    test "stream_histories/2 is lazy" do
      assert %Stream{} = stream = Replayer.stream_histories([{GoodWorkflow, history()}])
      assert [%{error: nil}] = Enum.to_list(stream)
    end

    test "replay_histories!/2 raises naming every failure" do
      assert [_result] = Replayer.replay_histories!([{GoodWorkflow, history()}])

      error =
        assert_raise RuntimeError, fn ->
          Replayer.replay_histories!([
            {GoodWorkflow, history()},
            {DivergentWorkflow, history()}
          ])
        end

      assert Exception.message(error) =~ "DivergentWorkflow"
    end
  end

  describe "assert_replays/3" do
    test "passes for a good history" do
      assert_replays(GoodWorkflow, history())
    end

    test "fails with the replayer's diff rather than a bare boolean" do
      error =
        assert_raise ExUnit.AssertionError, fn ->
          assert_replays(DivergentWorkflow, history())
        end

      message = Exception.message(error)

      assert message =~ "DivergentWorkflow"
      assert message =~ "terminal_command_mismatch"
      assert message =~ "COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION"
      assert message =~ "COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK"
    end
  end
end
