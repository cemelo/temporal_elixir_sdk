defmodule Temporal.Worker.SlotSupplierTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.SlotSupplier

  test "release restores availability without exceeding the configured limit" do
    name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
    start_supervised!({SlotSupplier, name: name, slots: 2})

    assert :ok = SlotSupplier.acquire(name)
    assert %{limit: 2, reserved: 1, used: 0, waiting: 0} = SlotSupplier.status(name)
    SlotSupplier.release(name)
    SlotSupplier.release(name)
    Process.sleep(5)
    assert %{limit: 2, reserved: 0, used: 0, waiting: 0} = SlotSupplier.status(name)
  end

  test "queues callers after all slots are used" do
    name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
    start_supervised!({SlotSupplier, name: name, slots: 1})
    assert :ok = SlotSupplier.acquire(name)

    task = Task.async(fn -> SlotSupplier.acquire(name) end)
    Process.sleep(10)
    assert %{reserved: 1, waiting: 1} = SlotSupplier.status(name)
    SlotSupplier.release(name)
    assert :ok = Task.await(task)
  end

  describe "holders" do
    test "a slot whose holder dies without releasing is returned" do
      name = start_slots(1)
      holder = hold(name)

      assert %{reserved: 1, used: 1} = eventually(name, &(&1.used == 1))

      Process.exit(holder, :kill)

      assert %{reserved: 0, used: 0} = eventually(name, &(&1.reserved == 0))
      assert :ok = SlotSupplier.acquire(name)
    end

    test "the freed slot goes to whoever was waiting for it" do
      name = start_slots(1)
      holder = hold(name)
      assert %{used: 1} = eventually(name, &(&1.used == 1))

      waiter = Task.async(fn -> SlotSupplier.acquire(name) end)
      assert %{waiting: 1} = eventually(name, &(&1.waiting == 1))

      Process.exit(holder, :kill)
      assert :ok = Task.await(waiter, 1_000)
    end

    test "a holder that released before exiting is not released twice" do
      name = start_slots(2)
      owner = self()

      holder =
        spawn(fn ->
          :ok = SlotSupplier.acquire(name)
          SlotSupplier.occupy(name, monitor?: true)
          SlotSupplier.release(name, :completed, occupied?: true)
          send(owner, :released)

          receive do
            :stop -> :ok
          end
        end)

      assert_receive :released, 1_000
      assert %{reserved: 0, used: 0} = eventually(name, &(&1.reserved == 0))

      assert :ok = SlotSupplier.acquire(name)
      assert :ok = SlotSupplier.acquire(name)
      assert %{reserved: 2} = SlotSupplier.status(name)

      Process.exit(holder, :kill)
      Process.sleep(20)

      assert %{reserved: 2, used: 0} = SlotSupplier.status(name)
      assert :full = SlotSupplier.try_acquire(name)
    end

    test "occupying without asking to be monitored leaves no monitor behind" do
      name = start_slots(1)
      owner = self()

      spawn(fn ->
        :ok = SlotSupplier.acquire(name)
        SlotSupplier.occupy(name)
        send(owner, :occupied)
      end)

      assert_receive :occupied, 1_000
      assert %{reserved: 1, used: 1} = eventually(name, &(&1.used == 1))
      Process.sleep(20)
      assert %{reserved: 1, used: 1} = SlotSupplier.status(name)
    end
  end

  defp start_slots(count) do
    name = {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
    start_supervised!(Supervisor.child_spec({SlotSupplier, name: name, slots: count}, id: name))
    name
  end

  defp hold(name) do
    owner = self()

    holder =
      spawn(fn ->
        :ok = SlotSupplier.acquire(name)
        SlotSupplier.occupy(name, monitor?: true)
        send(owner, {:holding, self()})

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:holding, ^holder}, 1_000
    holder
  end

  defp eventually(name, predicate, attempts \\ 200) do
    status = SlotSupplier.status(name)

    cond do
      predicate.(status) -> status
      attempts > 0 -> Process.sleep(5) && eventually(name, predicate, attempts - 1)
      true -> flunk("condition never became true, last status: #{inspect(status)}")
    end
  end
end
