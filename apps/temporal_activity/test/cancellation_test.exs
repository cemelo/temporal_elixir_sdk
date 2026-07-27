defmodule Temporal.Activity.CancellationTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.{Cancellation, CancellationDetails}

  defp start_broker do
    {:ok, pid} = Cancellation.start([])
    pid
  end

  test "exits with the cancellation details, so any monitor fires" do
    broker = start_broker()
    ref = Process.monitor(broker)

    Cancellation.notify(broker, :worker_shutdown)

    assert_receive {:DOWN, ^ref, :process, ^broker,
                    {:temporal_cancelled, %CancellationDetails{reason: :worker_shutdown}}}
  end

  test "stays alive until cancelled" do
    broker = start_broker()
    ref = Process.monitor(broker)

    refute_receive {:DOWN, ^ref, :process, _, _}, 50
    assert Process.alive?(broker)
  end

  test "details/1 keeps answering after the broker has reported and gone" do
    broker = start_broker()
    ref = Process.monitor(broker)

    Cancellation.notify(broker, :not_found)
    assert_receive {:DOWN, ^ref, :process, _, {:temporal_cancelled, _details}}
    refute Process.alive?(broker)

    assert %CancellationDetails{reason: :not_found} = Cancellation.details(broker)
  end

  test "a stopped Activity is not remembered as cancelled" do
    broker = start_broker()
    ref = Process.monitor(broker)

    Cancellation.notify(broker, :paused)
    assert_receive {:DOWN, ^ref, :process, _, _}

    Cancellation.stop(broker)

    assert Cancellation.details(broker) == nil
  end

  test "runs a registered callback off the caller's process" do
    broker = start_broker()
    owner = self()

    Cancellation.on_cancel(broker, fn details -> send(owner, {:cancelled, details, self()}) end)
    Cancellation.notify(broker, :paused)

    assert_receive {:cancelled, %CancellationDetails{reason: :paused}, runner}
    refute runner == self()
    refute runner == broker
  end

  test "runs every callback even when one raises" do
    broker = start_broker()
    owner = self()

    Cancellation.on_cancel(broker, fn _ -> raise "boom" end)
    Cancellation.on_cancel(broker, fn _ -> send(owner, :second_ran) end)
    Cancellation.notify(broker, :reset)

    assert_receive :second_ran
  end

  test "a callback registered after cancellation still runs" do
    broker = start_broker()
    owner = self()
    ref = Process.monitor(broker)

    Cancellation.notify(broker, :not_found)
    assert_receive {:DOWN, ^ref, :process, _, _}

    assert :ok = Cancellation.on_cancel(broker, fn details -> send(owner, {:late, details}) end)
    assert_receive {:late, %CancellationDetails{reason: :not_found}}, 1_000
  end

  test "a callback registered against a finished Activity does not run" do
    broker = start_broker()
    owner = self()

    Cancellation.stop(broker)

    assert :ok = Cancellation.on_cancel(broker, fn _ -> send(owner, :late) end)
    refute_receive :late, 50
  end

  test "cancellation is idempotent, so cleanup does not run twice" do
    broker = start_broker()
    owner = self()

    Cancellation.on_cancel(broker, fn _ -> send(owner, :ran) end)
    Cancellation.notify(broker, :cancel_requested)
    Cancellation.notify(broker, :worker_shutdown)

    assert_receive :ran
    refute_receive :ran, 50
  end

  test "nil broker is a no-op everywhere, so a mock context never crashes" do
    assert :ok = Cancellation.notify(nil, :cancel_requested)
    assert :ok = Cancellation.on_cancel(nil, fn _ -> :ok end)
    assert Cancellation.details(nil) == nil
    assert :ok = Cancellation.stop(nil)
  end

  test "details/1 reports nil before cancellation" do
    assert Cancellation.details(start_broker()) == nil
  end

  test "stop/1 ends the broker without a cancellation exit" do
    broker = start_broker()
    ref = Process.monitor(broker)

    Cancellation.stop(broker)

    assert_receive {:DOWN, ^ref, :process, ^broker, :normal}
  end
end
