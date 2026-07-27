defmodule Temporal.Workflow.SyncPrimitivesTest do
  use ExUnit.Case, async: false

  alias Temporal.Workflow.{Context, Mutex, Runtime, Semaphore}

  setup do
    Process.put(
      {Runtime, :state},
      %Runtime.State{
        context: %Context{
          namespace: "ns",
          task_queue: "tq",
          workflow_id: "wf-1",
          run_id: "run-1",
          workflow_type: "W",
          replaying?: false
        }
      }
    )

    on_exit(fn -> Process.delete({Runtime, :state}) end)
    :ok
  end

  describe "Semaphore" do
    test "reports all permits free initially" do
      assert Semaphore.available(Semaphore.new(3)) == 3
    end

    test "try_acquire takes permits until exhausted" do
      semaphore = Semaphore.new(2)

      assert Semaphore.try_acquire(semaphore)
      assert Semaphore.try_acquire(semaphore)
      refute Semaphore.try_acquire(semaphore)
      assert Semaphore.available(semaphore) == 0
    end

    test "release returns a permit" do
      semaphore = Semaphore.new(1)

      assert Semaphore.try_acquire(semaphore)
      Semaphore.release(semaphore)

      assert Semaphore.available(semaphore) == 1
    end

    test "acquire/2 releases afterwards" do
      semaphore = Semaphore.new(1)

      assert Semaphore.acquire(semaphore, fn -> :work end) == :work
      assert Semaphore.available(semaphore) == 1
    end

    test "a raising body still releases, so failures cannot leak capacity" do
      semaphore = Semaphore.new(1)

      assert_raise RuntimeError, fn ->
        Semaphore.acquire(semaphore, fn -> raise "boom" end)
      end

      assert Semaphore.available(semaphore) == 1
    end

    test "release never pushes availability above the permit count" do
      semaphore = Semaphore.new(1)

      Semaphore.release(semaphore)
      Semaphore.release(semaphore)

      assert Semaphore.available(semaphore) == 1
    end

    test "separate semaphores do not share permits" do
      a = Semaphore.new(1)
      b = Semaphore.new(1)

      assert Semaphore.try_acquire(a)
      assert Semaphore.try_acquire(b)
    end

    test "an explicit id makes the semaphore addressable across re-execution" do
      assert %Semaphore{id: :my_limit} = Semaphore.new(2, id: :my_limit)
    end

    test "rejects a non-positive permit count" do
      assert_raise FunctionClauseError, fn -> Semaphore.new(0) end
    end
  end

  describe "Mutex" do
    test "starts unlocked" do
      refute Mutex.locked?(Mutex.new())
    end

    test "try_lock takes it once" do
      mutex = Mutex.new()

      assert Mutex.try_lock(mutex)
      refute Mutex.try_lock(mutex)
      assert Mutex.locked?(mutex)
    end

    test "unlock releases it" do
      mutex = Mutex.new()

      assert Mutex.try_lock(mutex)
      Mutex.unlock(mutex)

      refute Mutex.locked?(mutex)
    end

    test "lock/2 serialises the body and releases afterwards" do
      mutex = Mutex.new()

      assert Mutex.lock(mutex, fn -> :critical end) == :critical
      refute Mutex.locked?(mutex)
    end

    test "a raising body still unlocks" do
      mutex = Mutex.new()

      assert_raise RuntimeError, fn -> Mutex.lock(mutex, fn -> raise "boom" end) end

      refute Mutex.locked?(mutex)
    end

    test "is a single-permit semaphore" do
      assert %Mutex{semaphore: %Semaphore{permits: 1}} = Mutex.new()
    end
  end

  describe "current_update_info/0" do
    test "is nil outside an Update handler" do
      assert Runtime.current_update_info() == nil
    end
  end
end
