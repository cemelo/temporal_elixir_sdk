defmodule Temporal.Worker.SlotSupplierPolicyTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.SlotSupplier
  alias Temporal.Worker.SlotSupplier.{Fixed, ResourceBased}

  defp name, do: :"slots_#{System.unique_integer([:positive])}"

  defp start(options) do
    name = name()
    start_supervised!(Supervisor.child_spec({SlotSupplier, [name: name] ++ options}, id: name))
    name
  end

  describe "Fixed" do
    test "grants up to the limit and refuses beyond it" do
      {:ok, state} = Fixed.init(max: 2)
      info = %{type: :activity, task_queue: nil, sticky?: false}

      assert {:ok, state} = Fixed.try_reserve(state, info)
      assert {:ok, state} = Fixed.try_reserve(state, info)
      assert {:full, state} = Fixed.try_reserve(state, info)

      state = Fixed.release(state, :completed)
      assert {:ok, _state} = Fixed.try_reserve(state, info)
    end

    test "release never drops below zero" do
      {:ok, state} = Fixed.init(max: 1)
      state = Fixed.release(state, :completed)

      assert Fixed.status(state).reserved == 0
    end

    test "is the default policy, so `slots:` keeps working" do
      supplier = start(slots: 1)

      assert :ok = SlotSupplier.try_acquire(supplier)
      assert :full = SlotSupplier.try_acquire(supplier)
      assert %{limit: 1, reserved: 1, used: 0, waiting: 0} = SlotSupplier.status(supplier)
    end
  end

  describe "ResourceBased" do
    defp sampler(cpu, memory), do: fn -> %{cpu: cpu, memory: memory} end

    test "grants while under both targets" do
      {:ok, state} =
        ResourceBased.init(
          sampler: sampler(0.1, 0.1),
          min_slots: 0,
          max_slots: 10,
          ramp_throttle_ms: 0
        )

      info = %{type: :activity, task_queue: nil, sticky?: false}

      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:ok, _state} = ResourceBased.try_reserve(state, info)
    end

    test "refuses once CPU is over target" do
      {:ok, state} =
        ResourceBased.init(
          sampler: sampler(0.95, 0.1),
          target_cpu_usage: 0.9,
          min_slots: 0,
          ramp_throttle_ms: 0
        )

      assert {:full, _state} =
               ResourceBased.try_reserve(state, %{
                 type: :activity,
                 task_queue: nil,
                 sticky?: false
               })
    end

    test "refuses once memory is over target" do
      {:ok, state} =
        ResourceBased.init(
          sampler: sampler(0.1, 0.95),
          target_memory_usage: 0.8,
          min_slots: 0,
          ramp_throttle_ms: 0
        )

      assert {:full, _state} =
               ResourceBased.try_reserve(state, %{
                 type: :activity,
                 task_queue: nil,
                 sticky?: false
               })
    end

    test "min_slots is honoured even when the machine is saturated" do
      {:ok, state} =
        ResourceBased.init(sampler: sampler(0.99, 0.99), min_slots: 2, ramp_throttle_ms: 0)

      info = %{type: :activity, task_queue: nil, sticky?: false}

      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:full, _state} = ResourceBased.try_reserve(state, info)
    end

    test "max_slots is never exceeded even when the machine is idle" do
      {:ok, state} =
        ResourceBased.init(
          sampler: sampler(0.0, 0.0),
          min_slots: 0,
          max_slots: 2,
          ramp_throttle_ms: 0
        )

      info = %{type: :activity, task_queue: nil, sticky?: false}

      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:full, _state} = ResourceBased.try_reserve(state, info)
    end

    test "ramp throttle prevents a burst before load registers" do
      {:ok, state} =
        ResourceBased.init(
          sampler: sampler(0.0, 0.0),
          min_slots: 0,
          max_slots: 100,
          ramp_throttle_ms: 10_000
        )

      info = %{type: :activity, task_queue: nil, sticky?: false}

      assert {:ok, state} = ResourceBased.try_reserve(state, info)
      assert {:full, _state} = ResourceBased.try_reserve(state, info)
    end

    test "rejects min_slots above max_slots" do
      assert_raise ArgumentError, ~r/must not exceed :max_slots/, fn ->
        ResourceBased.init(sampler: sampler(0.0, 0.0), min_slots: 10, max_slots: 5)
      end
    end

    test "rejects a target outside (0, 1]" do
      assert_raise ArgumentError, ~r/must be a fraction in \(0, 1\]/, fn ->
        ResourceBased.init(sampler: sampler(0.0, 0.0), target_cpu_usage: 1.5)
      end
    end

    test "raises with instructions when :os_mon is absent and no sampler is given" do
      assert_raise ArgumentError, ~r/needs the :os_mon application/, fn ->
        ResourceBased.init([])
      end
    end
  end

  describe "custom policies" do
    defmodule QueueDepthPolicy do
      @moduledoc false
      @behaviour Temporal.Worker.SlotSupplier.Policy

      @impl true
      def init(options), do: {:ok, %{owner: Keyword.fetch!(options, :owner), used: 0}}

      @impl true
      def try_reserve(state, slot_info) do
        send(state.owner, {:reserve, slot_info})
        {:ok, %{state | used: state.used + 1}}
      end

      @impl true
      def release(state, outcome) do
        send(state.owner, {:release, outcome})
        %{state | used: state.used - 1}
      end

      @impl true
      def status(state), do: %{limit: :infinity, used: state.used}
    end

    test "a custom policy receives slot_info and outcome" do
      supplier = start(policy: {QueueDepthPolicy, owner: self()})

      assert :ok = SlotSupplier.acquire(supplier, %{type: :workflow, sticky?: true})
      assert_receive {:reserve, %{type: :workflow, sticky?: true}}

      SlotSupplier.release(supplier, :timed_out)
      assert_receive {:release, :timed_out}
    end

    test "slot_info is normalised so a policy always sees the full shape" do
      supplier = start(policy: {QueueDepthPolicy, owner: self()})

      SlotSupplier.acquire(supplier)

      assert_receive {:reserve, %{type: :activity, task_queue: nil, sticky?: false}}
    end
  end

  describe "waiter queue" do
    test "a queued caller is served when a slot frees" do
      supplier = start(slots: 1)
      :ok = SlotSupplier.acquire(supplier)

      task = Task.async(fn -> SlotSupplier.acquire(supplier) end)
      Process.sleep(20)
      assert %{waiting: 1} = SlotSupplier.status(supplier)

      SlotSupplier.release(supplier)
      assert :ok = Task.await(task, 1_000)
    end

    test "a waiter that dies while queued never strands its slot" do
      supplier = start(slots: 1)
      :ok = SlotSupplier.acquire(supplier)

      {pid, ref} = spawn_monitor(fn -> SlotSupplier.acquire(supplier) end)
      Process.sleep(20)
      assert %{waiting: 1} = SlotSupplier.status(supplier)

      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, _, :killed}
      Process.sleep(20)

      SlotSupplier.release(supplier)

      assert :ok = SlotSupplier.try_acquire(supplier)
    end
  end
end
