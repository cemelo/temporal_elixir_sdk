defmodule Temporal.Worker.TunerTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.SlotSupplier
  alias Temporal.Worker.SlotSupplier.ResourceBased

  defmodule RecordingPolicy do
    @moduledoc false
    @behaviour Temporal.Worker.SlotSupplier.Policy

    @impl true
    def init(options) do
      send(Keyword.fetch!(options, :owner), {:policy_init, Keyword.fetch!(options, :label)})
      {:ok, %{used: 0}}
    end

    @impl true
    def try_reserve(state, _info), do: {:ok, %{state | used: state.used + 1}}

    @impl true
    def release(state, _outcome), do: %{state | used: state.used - 1}

    @impl true
    def status(state), do: %{limit: :infinity, used: state.used}
  end

  defp start_worker(options) do
    id = "worker_#{System.unique_integer([:positive])}"

    defaults = [
      id: id,
      task_queue: "tq",
      connection: %Temporal.Client.Connection{
        channel: nil,
        target: "localhost:7233",
        namespace: "ns",
        identity: "test"
      },
      workflows: %{},
      activities: %{},
      nexus_services: %{},
      workflow_pollers: 0,
      activity_pollers: 0,
      nexus_pollers: 0
    ]

    start_supervised!(
      Supervisor.child_spec(
        {Temporal.Worker.Supervisor, Keyword.merge(defaults, options)},
        id: id
      )
    )

    id
  end

  test "each task type can use a different policy" do
    start_worker(
      tuner: [
        workflow: {RecordingPolicy, owner: self(), label: :workflow},
        activity: {RecordingPolicy, owner: self(), label: :activity}
      ]
    )

    assert_receive {:policy_init, :workflow}
    assert_receive {:policy_init, :activity}
  end

  test "task types without a tuner entry keep the fixed default" do
    id = start_worker(tuner: [activity: {RecordingPolicy, owner: self(), label: :activity}])

    assert_receive {:policy_init, :activity}

    assert %{limit: 100} =
             SlotSupplier.status(
               {:via, Registry, {Temporal.Worker.Registry, {id, :workflow_slots}}}
             )
  end

  test "max_concurrent_* still configures a fixed limit" do
    id = start_worker(max_concurrent_activities: 7)

    assert %{limit: 7, reserved: 0, used: 0} =
             SlotSupplier.status(
               {:via, Registry, {Temporal.Worker.Registry, {id, :activity_slots}}}
             )
  end

  test "a resource-based tuner is accepted and reports its bounds" do
    id =
      start_worker(
        tuner: [
          activity:
            {ResourceBased,
             sampler: fn -> %{cpu: 0.1, memory: 0.1} end, min_slots: 2, max_slots: 50}
        ]
      )

    assert %{limit: 50, min: 2} =
             SlotSupplier.status(
               {:via, Registry, {Temporal.Worker.Registry, {id, :activity_slots}}}
             )
  end

  describe "a resource-based tuner under contention" do
    test "climbs past :min_slots on an idle machine" do
      slots =
        start_resource_based(
          sampler: fn -> %{cpu: 0.05, memory: 0.05} end,
          min_slots: 3,
          max_slots: 50,
          ramp_throttle_ms: 5
        )

      waiters = for _ <- 1..8, do: acquirer(slots)

      for _ <- 1..8, do: assert_receive({:acquired, _pid}, 2_000)

      assert %{reserved: 8, used: 0, waiting: 0, min: 3} = SlotSupplier.status(slots)

      Enum.each(waiters, &send(&1, :stop))
    end

    test "grants after its ramp throttle even with :min_slots 0 and no slot outstanding" do
      slots =
        start_resource_based(
          sampler: fn -> %{cpu: 0.05, memory: 0.05} end,
          min_slots: 0,
          max_slots: 10,
          ramp_throttle_ms: 40
        )

      assert :ok = SlotSupplier.acquire(slots)

      queued = Task.async(fn -> SlotSupplier.acquire(slots) end)
      assert :ok = Task.await(queued, 2_000)

      assert %{reserved: 2} = SlotSupplier.status(slots)
    end

    test "stops re-checking once the queue drains" do
      slots =
        start_resource_based(
          sampler: fn -> %{cpu: 0.05, memory: 0.05} end,
          min_slots: 0,
          max_slots: 1,
          ramp_throttle_ms: 0
        )

      assert :ok = SlotSupplier.acquire(slots)
      waiter = acquirer(slots)
      assert %{waiting: 1} = eventually(fn -> SlotSupplier.status(slots) end, &(&1.waiting == 1))

      SlotSupplier.release(slots)
      assert_receive {:acquired, ^waiter}, 1_000

      supplier = GenServer.whereis(slots)
      eventually(fn -> :queue.is_empty(:sys.get_state(supplier).waiting) end, & &1)
      Process.sleep(60)
      assert :sys.get_state(supplier).retry_timer == nil
    end
  end

  defp start_resource_based(policy_options) do
    id = start_worker(tuner: [activity: {ResourceBased, policy_options}])
    {:via, Registry, {Temporal.Worker.Registry, {id, :activity_slots}}}
  end

  defp acquirer(slots) do
    owner = self()

    spawn(fn ->
      :ok = SlotSupplier.acquire(slots)
      send(owner, {:acquired, self()})

      receive do
        :stop -> :ok
      end
    end)
  end

  defp eventually(fun, predicate, attempts \\ 200) do
    value = fun.()

    cond do
      predicate.(value) -> value
      attempts > 0 -> Process.sleep(5) && eventually(fun, predicate, attempts - 1)
      true -> flunk("condition never became true, last value: #{inspect(value)}")
    end
  end
end
