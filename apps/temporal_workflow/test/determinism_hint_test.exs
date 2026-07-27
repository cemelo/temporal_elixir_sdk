defmodule Temporal.Failure.DeterminismHintTest do
  use ExUnit.Case, async: true

  alias Temporal.Failure.DeterminismError

  test "a different operation kind suggests a changed code path" do
    hint = DeterminismError.hint({:activity, "a-1", "Charge"}, {:timer, "t-1"})

    assert hint =~ "different kind of operation"
    assert hint =~ "patched?"
  end

  test "a different id suggests nondeterministic id generation" do
    hint = DeterminismError.hint({:activity, "a-1", "Charge"}, {:activity, "a-9", "Charge"})

    assert hint =~ "different id"
    assert hint =~ "not deterministic"
  end

  test "same kind and id but another field differing suggests a rename" do
    hint = DeterminismError.hint({:activity, "a-1", "Charge"}, {:activity, "a-1", "Bill"})

    assert hint =~ "renamed"
  end

  test "running out of commands suggests a branch no longer taken" do
    hint = DeterminismError.hint({:activity, "a-1", "Charge"}, :end_of_execution)

    assert hint =~ "stopped issuing commands earlier"
  end

  test "extra commands suggest new code before existing operations" do
    hint = DeterminismError.hint([], {:activity, "a-1", "Charge"})

    assert hint =~ "more commands than history"
    assert hint =~ "patched?"
  end

  test "an unrecognised shape still returns something rather than nil" do
    assert is_binary(DeterminismError.hint(:odd, :odder))
  end

  test "the struct carries position alongside the diagnosis" do
    error =
      DeterminismError.exception(
        expected: {:activity, "a-1", "Charge"},
        actual: {:timer, "t-1"},
        command_index: 4,
        hint: "x"
      )

    assert error.command_index == 4
    assert error.expected == {:activity, "a-1", "Charge"}
    assert error.actual == {:timer, "t-1"}
  end
end
