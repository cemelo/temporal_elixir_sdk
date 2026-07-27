defmodule Temporal.Worker.PollerScalerTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Taskqueue.V1.PollerScalingDecision
  alias Temporal.Worker.PollerScaler

  defmodule FakeSupervisor do
    @moduledoc false
    use Supervisor

    def start_link(_), do: Supervisor.start_link(__MODULE__, :ok)

    @impl true
    def init(:ok), do: Supervisor.init([], strategy: :one_for_one)
  end

  defmodule InertPoller do
    @moduledoc false
    use GenServer

    def start_link(_options), do: GenServer.start_link(__MODULE__, :ok)

    @impl true
    def init(:ok), do: {:ok, :ok}
  end

  defp start_scaler(options \\ []) do
    {scaler, _supervisor} = start_scaler_with_supervisor(options)
    scaler
  end

  defp start_scaler_with_supervisor(options) do
    supervisor = start_supervised!({FakeSupervisor, []})
    name = :"scaler_#{System.unique_integer([:positive])}"

    for {type, count} <- Keyword.get(options, :static_counts, %{}), index <- 1..count//1 do
      {:ok, _pid} =
        Supervisor.start_child(
          supervisor,
          Supervisor.child_spec({InertPoller, []}, id: {InertPoller, type, index})
        )
    end

    start_supervised!(
      Supervisor.child_spec(
        {PollerScaler,
         [
           name: name,
           supervisor: supervisor,
           poller_module: InertPoller,
           worker_options: [
             id: :w,
             task_queue: "tq",
             connection: %Temporal.Client.Connection{
               channel: nil,
               target: "t",
               namespace: "ns",
               identity: "i"
             }
           ]
         ] ++ options},
        id: name
      )
    )

    {name, supervisor}
  end

  defp child_ids(supervisor) do
    supervisor
    |> Supervisor.which_children()
    |> Enum.map(fn {id, _pid, _type, _modules} -> id end)
    |> Enum.sort()
  end

  defp decision(delta), do: %PollerScalingDecision{poll_request_delta_suggestion: delta}

  defp restart(scaler) do
    pid = GenServer.whereis(scaler)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 1_000
    await_restart(scaler, pid, 200)
  end

  defp await_restart(_scaler, old, 0), do: flunk("scaler #{inspect(old)} was never restarted")

  defp await_restart(scaler, old, attempts) do
    case GenServer.whereis(scaler) do
      nil ->
        Process.sleep(5)
        await_restart(scaler, old, attempts - 1)

      ^old ->
        Process.sleep(5)
        await_restart(scaler, old, attempts - 1)

      pid ->
        pid
    end
  end

  test "a positive suggestion starts pollers immediately" do
    scaler = start_scaler(max_pollers: 5)

    PollerScaler.report(scaler, :workflow, decision(2))
    _ = PollerScaler.status(scaler)

    assert %{workflow: 2} = PollerScaler.status(scaler)
  end

  test "scale-up is bounded by max_pollers" do
    scaler = start_scaler(max_pollers: 3)

    PollerScaler.report(scaler, :workflow, decision(10))
    assert %{workflow: 3} = PollerScaler.status(scaler)
  end

  test "scale-down is bounded by min_pollers" do
    scaler = start_scaler(min_pollers: 2, max_pollers: 5, scale_down_interval_ms: 0)

    PollerScaler.report(scaler, :workflow, decision(5))
    assert %{workflow: 5} = PollerScaler.status(scaler)

    PollerScaler.report(scaler, :workflow, decision(-10))
    assert %{workflow: 2} = PollerScaler.status(scaler)
  end

  test "scale-down is throttled so a lull does not tear down capacity" do
    scaler = start_scaler(min_pollers: 0, max_pollers: 5, scale_down_interval_ms: 60_000)

    PollerScaler.report(scaler, :workflow, decision(4))
    assert %{workflow: 4} = PollerScaler.status(scaler)

    PollerScaler.report(scaler, :workflow, decision(-1))
    assert %{workflow: 3} = PollerScaler.status(scaler)

    PollerScaler.report(scaler, :workflow, decision(-1))
    assert %{workflow: 3} = PollerScaler.status(scaler)
  end

  test "task types scale independently" do
    scaler = start_scaler(max_pollers: 5)

    PollerScaler.report(scaler, :workflow, decision(2))
    PollerScaler.report(scaler, :activity, decision(1))

    assert %{workflow: 2, activity: 1} = PollerScaler.status(scaler)
  end

  test "a zero suggestion changes nothing" do
    scaler = start_scaler(max_pollers: 5)

    PollerScaler.report(scaler, :workflow, decision(2))
    PollerScaler.report(scaler, :workflow, decision(0))

    assert %{workflow: 2} = PollerScaler.status(scaler)
  end

  test "a nil scaler or nil decision is a no-op, so autoscaling stays off by default" do
    assert :ok = PollerScaler.report(nil, :workflow, decision(5))

    scaler = start_scaler()
    assert :ok = PollerScaler.report(scaler, :workflow, nil)
    assert PollerScaler.status(scaler) == %{}
  end

  test "an unrecognised decision shape is ignored rather than crashing the poll loop" do
    scaler = start_scaler()

    assert :ok = PollerScaler.report(scaler, :workflow, %{unexpected: true})
    assert PollerScaler.status(scaler) == %{}
  end

  describe "alongside the supervisor's own pollers" do
    test "counts start from the pollers already declared, so the first scale-up gets past them" do
      {scaler, supervisor} =
        start_scaler_with_supervisor(static_counts: %{workflow: 1}, max_pollers: 5)

      assert %{workflow: 1} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(2))

      assert %{workflow: 3} = PollerScaler.status(scaler)

      assert child_ids(supervisor) == [
               {InertPoller, :workflow, 1},
               {InertPoller, {:dynamic, :workflow}, 2},
               {InertPoller, {:dynamic, :workflow}, 3}
             ]
    end

    test "scale-down removes the poller it added last, not the one before it" do
      {scaler, supervisor} =
        start_scaler_with_supervisor(
          static_counts: %{workflow: 1},
          max_pollers: 5,
          scale_down_interval_ms: 0
        )

      PollerScaler.report(scaler, :workflow, decision(2))
      assert %{workflow: 3} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(-1))
      assert %{workflow: 2} = PollerScaler.status(scaler)

      assert child_ids(supervisor) == [
               {InertPoller, :workflow, 1},
               {InertPoller, {:dynamic, :workflow}, 2}
             ]
    end

    test "counts survive the scaler's own restart, because they are read from the supervisor" do
      {scaler, supervisor} =
        start_scaler_with_supervisor(
          static_counts: %{workflow: 1},
          max_pollers: 5,
          scale_down_interval_ms: 0
        )

      PollerScaler.report(scaler, :workflow, decision(2))
      assert %{workflow: 3} = PollerScaler.status(scaler)

      restart(scaler)

      assert %{workflow: 3} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(-1))
      assert %{workflow: 2} = PollerScaler.status(scaler)

      assert child_ids(supervisor) == [
               {InertPoller, :workflow, 1},
               {InertPoller, {:dynamic, :workflow}, 2}
             ]

      PollerScaler.report(scaler, :workflow, decision(1))
      assert %{workflow: 3} = PollerScaler.status(scaler)
    end

    test "a scale-up onto an index that is declared but stopped restarts it instead of doing nothing" do
      {scaler, supervisor} = start_scaler_with_supervisor(max_pollers: 5)

      PollerScaler.report(scaler, :workflow, decision(1))
      assert %{workflow: 1} = PollerScaler.status(scaler)

      id = {InertPoller, {:dynamic, :workflow}, 1}
      :ok = Supervisor.terminate_child(supervisor, id)
      assert %{} == PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(1))

      assert %{workflow: 1} = PollerScaler.status(scaler)
      assert child_ids(supervisor) == [id]
    end

    test "a suggestion this scaler is already at the floor for does not start the throttle" do
      {scaler, supervisor} =
        start_scaler_with_supervisor(
          static_counts: %{workflow: 1},
          max_pollers: 5,
          scale_down_interval_ms: 60_000
        )

      PollerScaler.report(scaler, :workflow, decision(-1))
      assert %{workflow: 1} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(2))
      assert %{workflow: 3} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(-1))
      assert %{workflow: 2} = PollerScaler.status(scaler)

      PollerScaler.report(scaler, :workflow, decision(-1))
      assert %{workflow: 2} = PollerScaler.status(scaler)

      assert child_ids(supervisor) == [
               {InertPoller, :workflow, 1},
               {InertPoller, {:dynamic, :workflow}, 2}
             ]
    end

    test "the declared pollers are a hard floor, below what :min_pollers would allow" do
      {scaler, supervisor} =
        start_scaler_with_supervisor(
          static_counts: %{workflow: 2},
          min_pollers: 0,
          max_pollers: 5,
          scale_down_interval_ms: 0
        )

      PollerScaler.report(scaler, :workflow, decision(-10))

      assert %{workflow: 2} = PollerScaler.status(scaler)

      assert child_ids(supervisor) == [
               {InertPoller, :workflow, 1},
               {InertPoller, :workflow, 2}
             ]
    end
  end
end
