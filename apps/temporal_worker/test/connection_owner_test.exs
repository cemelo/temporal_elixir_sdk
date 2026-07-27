defmodule Temporal.Worker.ConnectionOwnerTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Worker.ConnectionOwner
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  defmodule StartupFailure do
    def start_link(_options), do: {:error, :startup_failure}

    def child_spec(options) do
      %{id: __MODULE__, start: {__MODULE__, :start_link, [options]}}
    end
  end

  test "a Worker-owned connection owner is the first child so it terminates last" do
    connection_owner = ConnectionOwner.new(connection())

    children =
      worker_children(owns_connection?: true, connection_owner: connection_owner)

    assert [
             %{
               id: :connection_owner,
               start: {ConnectionOwner, :start_link, [^connection_owner]}
             }
             | _other_children
           ] = children

    assert Enum.count(children, &(&1.id == :connection_owner)) == 1
  end

  test "a caller-owned connection does not create a connection owner child" do
    children = worker_children(owns_connection?: false)

    refute Enum.any?(children, &(&1.id == :connection_owner))
  end

  test "closes the connection exactly once on orderly supervisor shutdown" do
    test = self()
    ref = make_ref()
    connection = connection()
    connection_owner = owner(connection, test, ref)

    {:ok, supervisor} =
      Supervisor.start_link(
        [Supervisor.child_spec({ConnectionOwner, connection_owner}, id: :connection_owner)],
        strategy: :one_for_one
      )

    assert :ok = Supervisor.stop(supervisor)
    assert_receive {^ref, :connection_closed, ^connection}

    assert :ok = ConnectionOwner.close(connection_owner)
    refute_receive {^ref, :connection_closed, _connection}
  end

  test "closes exactly once when supervisor startup fails after the owner starts" do
    test = self()
    ref = make_ref()
    connection = connection()
    connection_owner = owner(connection, test, ref)

    children = [
      Supervisor.child_spec({ConnectionOwner, connection_owner}, id: :connection_owner),
      {StartupFailure, []}
    ]

    previous_trap_exit = Process.flag(:trap_exit, true)

    assert {:error, {:shutdown, {:failed_to_start_child, StartupFailure, :startup_failure}}} =
             Supervisor.start_link(children, strategy: :one_for_one)

    receive do
      {:EXIT, _supervisor,
       {:shutdown, {:failed_to_start_child, StartupFailure, :startup_failure}}} ->
        :ok
    after
      0 -> :ok
    end

    Process.flag(:trap_exit, previous_trap_exit)
    assert_receive {^ref, :connection_closed, ^connection}

    # Worker.start_link/1 performs this fallback for failures before the owner child starts.
    assert :ok = ConnectionOwner.close(connection_owner)
    refute_receive {^ref, :connection_closed, _connection}
  end

  defp worker_children(options) do
    {:ok, {_flags, children}} =
      WorkerSupervisor.init(
        Keyword.merge(
          [
            id: "connection-owner-test",
            connection: connection(),
            task_queue: "connection-owner-test",
            workflow_pollers: 0,
            activity_pollers: 0,
            nexus_pollers: 0,
            sticky_execution: false
          ],
          options
        )
      )

    children
  end

  defp owner(connection, test, ref) do
    ConnectionOwner.new(connection, fn received ->
      send(test, {ref, :connection_closed, received})
    end)
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker"
    }
  end
end
