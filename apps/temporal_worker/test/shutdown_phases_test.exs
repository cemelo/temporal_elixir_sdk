defmodule Temporal.Worker.ShutdownPhasesTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.ForcedShutdownError

  describe "ForcedShutdownError" do
    test "names what survived, since 'timed out' alone is not actionable" do
      pid = self()
      error = ForcedShutdownError.exception(tasks: [pid])

      assert error.tasks == [pid]
      assert Exception.message(error) =~ "1 process(es) still alive"
      assert Exception.message(error) =~ inspect(pid)
    end

    test "handles an empty task list" do
      error = ForcedShutdownError.exception(tasks: [])

      assert Exception.message(error) =~ "0 process(es)"
    end
  end

  describe "shutdown/2 option shapes" do
    test "accepts the legacy integer timeout" do
      dead = spawn(fn -> :ok end)
      Process.sleep(10)

      assert :ok = Temporal.Worker.shutdown(dead, 50)
    end

    test "accepts the keyword form with both budgets" do
      dead = spawn(fn -> :ok end)
      Process.sleep(10)

      assert :ok = Temporal.Worker.shutdown(dead, graceful_timeout: 50, force_timeout: 50)
    end

    test "accepts the keyword form with only one budget" do
      dead = spawn(fn -> :ok end)
      Process.sleep(10)

      assert :ok = Temporal.Worker.shutdown(dead, graceful_timeout: 50)
    end
  end

  describe "drain cancellation reason" do
    test "is the canonical :worker_shutdown taxonomy value" do
      assert %Temporal.Activity.CancellationDetails{reason: :worker_shutdown, message: nil} =
               Temporal.Activity.CancellationDetails.from_term(:worker_shutdown)
    end
  end
end
