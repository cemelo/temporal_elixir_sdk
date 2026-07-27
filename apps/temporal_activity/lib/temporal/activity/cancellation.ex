defmodule Temporal.Activity.Cancellation do
  @moduledoc """
  Push-based cancellation for Activity code.

  Polling for cancellation only works if the Activity reaches a polling point. An Activity blocked
  in `:gen_tcp.recv/2`, an HTTP call, or a database query never does — it runs to its timeout no
  matter how promptly the server asked it to stop.

  This is a separate process per Activity that observes cancellation *for* the Activity, so
  reacting to it does not depend on the Activity being able to look. It exits with
  `{:temporal_cancelled, details}`, which makes it usable with anything that can monitor a process:

      token = Temporal.Activity.Context.cancellation_token()
      ref = Process.monitor(token)

      receive do
        {:DOWN, ^ref, :process, _, {:temporal_cancelled, details}} -> cleanup(details)
        {:http_response, body} -> body
      end

  Or, for the common case of needing to break a blocking call, register a callback. It runs in its
  own process — the Activity process being blocked is the entire problem, so the cleanup cannot run
  there:

      {:ok, conn} = MyHttp.connect(url)
      Temporal.Activity.Context.on_cancel(fn _details -> MyHttp.close(conn) end)
      MyHttp.await_response(conn)

  The cooperative API (`cancellation_requested?/0`, `heartbeat/1`, `sleep/1`) is unchanged and
  still works; this is additive.

  ## Remembering a cancellation the broker has already reported

  Signalling by exiting is what makes the monitor idiom above work, but a process that has exited
  can no longer answer questions: monitoring an already-dead process delivers `:noproc`, not the
  reason it carried. `on_cancel/2` therefore used to drop, silently, every callback registered
  after the broker was gone — and that is not a narrow race but the ordinary case, since an
  Activity that opens a connection and registers its cleanup a moment after cancellation arrived
  must still close it.

  The outcome is recorded outside the broker, in a table that outlives it, so `on_cancel/2` and
  `details/1` answer for the whole life of the Activity. `stop/1` clears the record, which is what
  keeps "gone because it was cancelled" distinguishable from "gone because the Activity finished".

  ## Which sources actually push

  Be precise about this, because it decides whether the example above helps you:

    * **Server cancellation** pushes. The heartbeat manager runs in its own process, so when a
      heartbeat response reports `cancel_requested` it notifies the broker directly — the Activity
      does not have to be able to look. This requires the Activity to have called `heartbeat/1` at
      least once, which is Temporal's own precondition for receiving cancellation at all; the
      TypeScript SDK documents the same constraint.
    * **Worker shutdown** does not push. It delivers `{:temporal_activity_cancel, :worker_shutdown}`
      to the Activity's mailbox, which is only converted to a broker notification once the Activity
      next enters `heartbeat/1`, `sleep/1`, or `cancellation_requested?/0`. An Activity blocked in a
      socket read will not observe it until the forced-shutdown kill.

  So an Activity that heartbeats gets genuine push-based cancellation from the server. One that
  never heartbeats gets the same cooperative behaviour as before.

  ## Why a plain process

  Not a `GenServer`, and not linked to the Activity. The exit *reason* carries the signal, so a
  link would propagate it and kill the Activity outright — destroying the cooperative path and any
  cleanup it was about to run — and a `GenServer` would log a crash report for every routine
  cancellation. It monitors the Activity instead, so it still goes away when the Activity does,
  including when the Activity is killed during a forced Worker shutdown.
  """

  alias Temporal.Activity.CancellationDetails

  @call_timeout 5_000

  @records __MODULE__.Records

  @doc "Starts a cancellation broker for one Activity."
  @spec start(keyword()) :: {:ok, pid()}
  def start(options \\ []) do
    owner = Keyword.get(options, :owner)

    {:ok,
     spawn(fn ->
       if is_pid(owner), do: Process.monitor(owner)
       loop([])
     end)}
  end

  @doc """
  Records cancellation and notifies everything watching.

  Idempotent: the first cancellation wins, so a server cancel followed by a Worker shutdown does
  not run cleanup twice.
  """
  @spec notify(pid() | nil, term()) :: :ok
  def notify(nil, _reason), do: :ok

  def notify(broker, reason) when is_pid(broker) do
    send(broker, {:cancel, CancellationDetails.from_term(reason)})
    :ok
  end

  @doc """
  Registers a callback to run when cancellation arrives.

  Runs immediately, in a separate process, if cancellation has already happened — otherwise a
  callback registered a moment too late would never run at all. That is not a narrow race but the
  ordinary case: an Activity that opens a connection and registers its cleanup a moment after the
  server cancelled it must still close that connection.
  """
  @spec on_cancel(pid() | nil, (CancellationDetails.t() -> term())) :: :ok
  def on_cancel(nil, _fun), do: :ok

  def on_cancel(broker, fun) when is_pid(broker) and is_function(fun, 1) do
    ref = Process.monitor(broker)
    send(broker, {:on_cancel, self(), ref, fun})

    receive do
      {:registered, ^ref} ->
        Process.demonitor(ref, [:flush])
        :ok

      {:DOWN, ^ref, :process, _pid, {:temporal_cancelled, details}} ->
        run(fun, details)

      {:DOWN, ^ref, :process, _pid, _reason} ->
        case recorded(broker) do
          nil -> :ok
          details -> run(fun, details)
        end
    after
      @call_timeout ->
        Process.demonitor(ref, [:flush])
        :ok
    end
  end

  @doc """
  The cancellation details, or `nil` if not cancelled.

  Answers for as long as the Activity is running, whether or not the broker that reported the
  cancellation is still alive.
  """
  @spec details(pid() | nil) :: CancellationDetails.t() | nil
  def details(nil), do: nil

  def details(broker) when is_pid(broker) do
    ref = Process.monitor(broker)
    send(broker, {:details, self(), ref})

    receive do
      {:details, ^ref, details} ->
        Process.demonitor(ref, [:flush])
        details

      {:DOWN, ^ref, :process, _pid, {:temporal_cancelled, details}} ->
        details

      {:DOWN, ^ref, :process, _pid, _reason} ->
        recorded(broker)
    after
      @call_timeout ->
        Process.demonitor(ref, [:flush])
        nil
    end
  end

  @doc """
  Stops the broker; called when the Activity finishes normally.

  Also forgets the recorded cancellation, if there is one. The Activity is over, so nothing may
  answer for it any more -- and the record must not outlive it.
  """
  @spec stop(pid() | nil) :: :ok
  def stop(nil), do: :ok

  def stop(broker) when is_pid(broker) do
    send(broker, :stop)
    :ets.delete(records(), broker)
    :ok
  end

  defp loop(callbacks) do
    receive do
      {:cancel, details} ->
        :ets.insert(records(), {self(), details})
        Enum.each(callbacks, &run(&1, details))
        exit({:temporal_cancelled, details})

      {:on_cancel, from, ref, fun} ->
        send(from, {:registered, ref})
        loop([fun | callbacks])

      {:details, from, ref} ->
        send(from, {:details, ref, nil})
        loop(callbacks)

      :stop ->
        exit(:normal)

      {:DOWN, _ref, :process, _pid, _reason} ->
        exit(:normal)
    end
  end

  defp recorded(broker) do
    case :ets.lookup(records(), broker) do
      [{^broker, details}] -> details
      [] -> nil
    end
  end

  # This package has no application process, so the table is owned lazily.
  defp records do
    case :ets.whereis(@records) do
      :undefined -> create_records()
      table -> table
    end
  end

  defp create_records do
    caller = self()
    ref = make_ref()

    spawn(fn ->
      table =
        try do
          {:ok, :ets.new(@records, [:named_table, :public, :set, read_concurrency: true])}
        rescue
          ArgumentError -> :exists
        end

      case table do
        {:ok, table} ->
          send(caller, {ref, table})
          Process.sleep(:infinity)

        :exists ->
          send(caller, {ref, :ets.whereis(@records)})
      end
    end)

    receive do
      {^ref, table} -> table
    after
      @call_timeout -> :ets.whereis(@records)
    end
  end

  defp run(fun, details) do
    spawn(fn -> fun.(details) end)
    :ok
  end
end
