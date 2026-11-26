defmodule Temporal.Testing.TestWorkflowEnvironmentWatchdogTest do
  use ExUnit.Case, async: true

  alias Temporal.Testing.TestWorkflowEnvironment

  @moduletag :unix

  test "closing the port ends the server" do
    seconds = unique_seconds()
    port = TestWorkflowEnvironment.open_port(System.find_executable("sleep"), [seconds])
    server = await_server_pid(seconds)

    Port.close(port)

    assert await_exit(server)
  end

  test "terminating the supervising shell ends the server" do
    seconds = unique_seconds()
    port = TestWorkflowEnvironment.open_port(System.find_executable("sleep"), [seconds])
    server = await_server_pid(seconds)
    {:os_pid, shell} = Port.info(port, :os_pid)

    System.cmd("kill", ["-TERM", Integer.to_string(shell)])

    assert await_exit(server)
  end

  test "a writer killed outright still ends the server" do
    seconds = unique_seconds()
    writer_seconds = unique_seconds()
    sleep = System.find_executable("sleep")

    pipeline =
      ~s(#{sleep} #{writer_seconds} | sh -c "$1" temporal-server #{sleep} #{seconds})

    port =
      Port.open({:spawn_executable, System.find_executable("sh")}, [
        :binary,
        args: ["-c", pipeline, "pipeline", TestWorkflowEnvironment.watchdog_script()]
      ])

    on_exit(fn -> if Port.info(port), do: Port.close(port) end)

    server = await_server_pid(seconds)
    writer = await_server_pid(writer_seconds)

    System.cmd("kill", ["-KILL", writer])

    assert await_exit(server)
  end

  defp unique_seconds, do: Integer.to_string(600_000 + System.unique_integer([:positive]))

  defp await_server_pid(seconds, attempts \\ 50) do
    case System.cmd("pgrep", ["-f", "^[^ ]*sleep #{seconds}$"]) do
      {output, 0} ->
        output |> String.split() |> List.first()

      _missing when attempts > 0 ->
        Process.sleep(50)
        await_server_pid(seconds, attempts - 1)

      _missing ->
        flunk("sleep #{seconds} never started")
    end
  end

  defp await_exit(pid, attempts \\ 100) do
    case System.cmd("kill", ["-0", pid], stderr_to_stdout: true) do
      {_output, 0} when attempts > 0 ->
        Process.sleep(50)
        await_exit(pid, attempts - 1)

      {_output, 0} ->
        false

      _gone ->
        true
    end
  end
end
