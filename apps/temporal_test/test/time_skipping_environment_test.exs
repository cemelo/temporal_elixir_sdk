defmodule Temporal.TimeSkippingEnvironmentTest do
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag timeout: 120_000

  test "advances test-server time without waiting for wall-clock time" do
    {:ok, environment} = Temporal.Testing.TestWorkflowEnvironment.create_time_skipping()
    on_exit(fn -> Temporal.Testing.TestWorkflowEnvironment.teardown(environment) end)

    {:ok, before_time} = Temporal.Testing.TestWorkflowEnvironment.current_time(environment)
    started_at = System.monotonic_time(:millisecond)
    :ok = Temporal.Testing.TestWorkflowEnvironment.sleep(environment, {1, :hour})
    elapsed = System.monotonic_time(:millisecond) - started_at
    {:ok, after_time} = Temporal.Testing.TestWorkflowEnvironment.current_time(environment)

    assert DateTime.diff(after_time, before_time, :second) >= 3_600
    assert elapsed < 5_000
  end
end
