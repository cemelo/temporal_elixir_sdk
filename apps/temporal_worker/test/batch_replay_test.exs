defmodule Temporal.Worker.BatchReplayTest do
  @moduledoc """
  `replay_histories/2` and friends: replay a whole archive and report every outcome.

  `replay/3` answers for one history and stops at the first problem. A regression suite needs the
  opposite — which of the archived histories a Workflow change broke — so nothing here may halt
  the batch, including a history that fails to parse or a Workflow that raises.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.History.V1.History
  alias Temporal.Worker.Replayer

  @fixtures Path.join(__DIR__, "fixtures/replay")
  @replay_options [data_converter: Temporal.Common.DataConverter.JSON]

  defmodule VoidWorkflow do
    use Temporal.Workflow, name: "parent-void"
    def execute(_args), do: []
  end

  defmodule WrongResultWorkflow do
    use Temporal.Workflow, name: "parent-void"
    def execute(_args), do: "not what the history recorded"
  end

  defmodule RaisingWorkflow do
    use Temporal.Workflow, name: "parent-void"
    def execute(_args), do: raise("workflow code blew up")
  end

  defp fixture(relative_path), do: {:file, Path.join(@fixtures, relative_path)}

  defp history(relative_path) do
    {:ok, json} = File.read(Path.join(@fixtures, relative_path))
    {:ok, history} = Protobuf.JSON.decode(json, History)
    history
  end

  test "every history gets a result, in order" do
    results =
      Replayer.replay_histories(
        [
          {VoidWorkflow, fixture("void/base.json")},
          {WrongResultWorkflow, fixture("void/base.json")},
          {VoidWorkflow, fixture("void/base.json")}
        ],
        @replay_options
      )

    assert [
             %{error: nil},
             %{error: {:terminal_command_attribute_mismatch, _, _, _, _}},
             %{error: nil}
           ] =
             results
  end

  test "a failure does not stop the histories after it" do
    results =
      Replayer.replay_histories(
        [
          {WrongResultWorkflow, fixture("void/base.json")},
          {VoidWorkflow, fixture("void/base.json")}
        ],
        @replay_options
      )

    assert [%{error: error}, %{error: nil}] = results
    assert error != nil
  end

  test "a Workflow that raises is reported, not propagated" do
    assert [%{error: error, workflow: RaisingWorkflow}] =
             Replayer.replay_histories(
               [{RaisingWorkflow, fixture("void/base.json")}],
               @replay_options
             )

    assert error != nil
  end

  test "an unreadable file is a result, not a crash" do
    assert [%{error: :enoent, workflow_id: nil, run_id: nil}] =
             Replayer.replay_histories([{VoidWorkflow, {:file, "/nonexistent/history.json"}}])
  end

  test "an unrecognised source is named rather than silently skipped" do
    assert [%{error: {:invalid_history_source, :garbage}}] =
             Replayer.replay_histories([{VoidWorkflow, :garbage}])
  end

  test "each result identifies the execution it came from" do
    assert [%{workflow: VoidWorkflow, workflow_id: workflow_id, run_id: run_id}] =
             Replayer.replay_histories(
               [{VoidWorkflow, fixture("void/base.json")}],
               @replay_options
             )

    assert is_binary(workflow_id) and workflow_id != ""
    assert is_binary(run_id) and run_id != ""
  end

  test "a failing history is still traceable back to its execution" do
    assert [%{workflow_id: failing_id}] =
             Replayer.replay_histories(
               [{WrongResultWorkflow, fixture("void/base.json")}],
               @replay_options
             )

    assert is_binary(failing_id) and failing_id != ""
  end

  test "every source form is accepted" do
    events = history("void/base.json").events
    {:ok, json} = File.read(Path.join(@fixtures, "void/base.json"))

    results =
      Replayer.replay_histories(
        [
          {VoidWorkflow, history("void/base.json")},
          {VoidWorkflow, events},
          {VoidWorkflow, {:json, json}},
          {VoidWorkflow, fixture("void/base.json")}
        ],
        @replay_options
      )

    assert Enum.all?(results, &(&1.error == nil))
    assert length(results) == 4
  end

  test "per-history options are merged over the batch's" do
    batch_options = Keyword.put(@replay_options, :run_id, "batch-run")

    assert [%{run_id: "batch-run"}, %{run_id: "item-run"}] =
             Replayer.replay_histories(
               [
                 {VoidWorkflow, fixture("void/base.json")},
                 {VoidWorkflow, fixture("void/base.json"), [run_id: "item-run"]}
               ],
               batch_options
             )
  end

  describe "stream_histories/2" do
    test "reads and replays only what is demanded" do
      histories = [
        {VoidWorkflow, fixture("void/base.json")},
        {VoidWorkflow, {:file, "/nonexistent/history.json"}}
      ]

      assert [%{error: nil}] =
               histories |> Replayer.stream_histories(@replay_options) |> Enum.take(1)
    end
  end

  describe "replay_histories!/2" do
    test "returns the results when every history replays" do
      assert [%{error: nil}] =
               Replayer.replay_histories!(
                 [{VoidWorkflow, fixture("void/base.json")}],
                 @replay_options
               )
    end

    test "names every failure, not just the first" do
      histories = [
        {WrongResultWorkflow, fixture("void/base.json")},
        {VoidWorkflow, fixture("void/base.json")},
        {RaisingWorkflow, fixture("void/base.json")}
      ]

      error =
        assert_raise RuntimeError, fn ->
          Replayer.replay_histories!(histories, @replay_options)
        end

      assert error.message =~ "2 of 3 histories failed to replay"
      assert error.message =~ "WrongResultWorkflow"
      assert error.message =~ "RaisingWorkflow"
    end
  end
end
