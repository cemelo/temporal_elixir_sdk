defmodule Temporal.Testing.MockCancellationTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.{CancellationDetails, Context}
  alias Temporal.Testing.MockActivityEnvironment

  setup do
    {:ok, environment} = MockActivityEnvironment.create()
    {:ok, environment: environment}
  end

  test "every canonical reason reaches Context.cancellation_details/0", %{
    environment: environment
  } do
    for reason <- CancellationDetails.reasons() do
      :ok = MockActivityEnvironment.reset(environment)
      :ok = MockActivityEnvironment.cancel(environment, reason)

      assert {:ok, %CancellationDetails{reason: ^reason}} =
               MockActivityEnvironment.run(environment, fn _args ->
                 Context.cancellation_details()
               end)
    end
  end

  test "the keyword form carries a message", %{environment: environment} do
    :ok = MockActivityEnvironment.cancel(environment, reason: :paused, message: "by operator")

    assert {:ok, %CancellationDetails{reason: :paused, message: "by operator"}} =
             MockActivityEnvironment.run(environment, fn _args ->
               Context.cancellation_details()
             end)
  end

  test "an unknown reason is rejected", %{environment: environment} do
    assert_raise ArgumentError, ~r/unknown Activity cancellation reason/, fn ->
      MockActivityEnvironment.cancel(environment, :made_up)
    end
  end

  test "reset/1 clears cancellation state", %{environment: environment} do
    :ok = MockActivityEnvironment.cancel(environment, :reset)
    assert MockActivityEnvironment.cancelled?(environment)

    :ok = MockActivityEnvironment.reset(environment)

    refute MockActivityEnvironment.cancelled?(environment)
    assert MockActivityEnvironment.cancellation_details(environment) == nil
  end

  test "details are nil when nothing was cancelled", %{environment: environment} do
    assert {:ok, nil} =
             MockActivityEnvironment.run(environment, fn _args ->
               Context.cancellation_details()
             end)
  end

  describe "push-based cancellation" do
    test "on_cancel/1 callbacks run", %{environment: environment} do
      test_pid = self()

      task =
        Task.async(fn ->
          MockActivityEnvironment.run(environment, fn _args ->
            Context.on_cancel(fn details -> send(test_pid, {:closed, details}) end)
            send(test_pid, :registered)
            Process.sleep(5_000)
            :never
          end)
        end)

      assert_receive :registered, 1_000
      :ok = MockActivityEnvironment.cancel(environment, :worker_shutdown)

      assert_receive {:closed, %CancellationDetails{reason: :worker_shutdown}}, 1_000

      Task.shutdown(task, :brutal_kill)
    end

    test "cancellation_token/0 is a process that exits with the details", %{
      environment: environment
    } do
      test_pid = self()

      task =
        Task.async(fn ->
          MockActivityEnvironment.run(environment, fn _args ->
            token = Context.cancellation_token()
            send(test_pid, {:token, token})
            ref = Process.monitor(token)

            receive do
              {:DOWN, ^ref, :process, _pid, {:temporal_cancelled, details}} ->
                {:cancelled, details}
            after
              5_000 -> :never
            end
          end)
        end)

      assert_receive {:token, token}, 1_000
      assert is_pid(token)

      :ok = MockActivityEnvironment.cancel(environment, :paused)

      assert {:ok, {:cancelled, %CancellationDetails{reason: :paused}}} = Task.await(task, 2_000)
    end

    test "with_cancellation/1 abandons work when cancellation arrives", %{
      environment: environment
    } do
      test_pid = self()

      task =
        Task.async(fn ->
          MockActivityEnvironment.run(environment, fn _args ->
            Context.with_cancellation(fn ->
              send(test_pid, :working)
              Process.sleep(5_000)
              :finished
            end)
          end)
        end)

      assert_receive :working, 1_000
      :ok = MockActivityEnvironment.cancel(environment, :not_found)

      assert {:ok, {:error, {:cancelled, %CancellationDetails{reason: :not_found}}}} =
               Task.await(task, 2_000)
    end

    test "cancellation requested before the run reaches callbacks at the first polling point", %{
      environment: environment
    } do
      test_pid = self()
      :ok = MockActivityEnvironment.cancel(environment, :timed_out)

      assert {:ok, true} =
               MockActivityEnvironment.run(environment, fn _args ->
                 Context.on_cancel(fn details -> send(test_pid, {:closed, details}) end)
                 Context.cancellation_requested?()
               end)

      assert_receive {:closed, %CancellationDetails{reason: :timed_out}}, 1_000
    end

    test "each run gets its own token", %{environment: environment} do
      assert {:ok, first} =
               MockActivityEnvironment.run(environment, fn _args ->
                 Context.cancellation_token()
               end)

      assert {:ok, second} =
               MockActivityEnvironment.run(environment, fn _args ->
                 Context.cancellation_token()
               end)

      assert is_pid(first) and is_pid(second)
      assert first != second
      refute Process.alive?(first)
    end
  end
end
