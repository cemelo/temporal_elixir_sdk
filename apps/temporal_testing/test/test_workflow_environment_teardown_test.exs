defmodule Temporal.Testing.TestWorkflowEnvironmentTeardownTest do
  use ExUnit.Case, async: false

  @moduletag :capture_log

  alias Temporal.Testing.TestWorkflowEnvironment

  setup do
    directory =
      Path.join(
        System.tmp_dir!(),
        "temporal-teardown-#{System.unique_integer([:positive])}"
      )

    File.mkdir_p!(directory)
    File.write!(Path.join(directory, "state"), "data")
    on_exit(fn -> File.rm_rf(directory) end)

    %{directory: directory}
  end

  describe "teardown/1 step isolation" do
    test "a failing client close does not skip the rest of teardown", context do
      environment = %TestWorkflowEnvironment{
        mode: :local,
        client: :not_a_client,
        data_dir: context.directory
      }

      assert :ok = TestWorkflowEnvironment.teardown(environment)
      refute File.exists?(context.directory)
    end

    test "a failing container removal does not skip the data directory", context do
      environment = %TestWorkflowEnvironment{
        mode: :sandbox,
        container: {"/nonexistent/docker", "temporal-elixir-missing"},
        data_dir: context.directory
      }

      assert :ok = TestWorkflowEnvironment.teardown(environment)
      refute File.exists?(context.directory)
    end

    test "a failing port stop does not skip the container or the data directory", context do
      log = tmp_path("docker-#{unique()}.log")
      docker = fake_docker(log, 0)
      on_exit(fn -> File.rm_rf(docker) && File.rm_rf(log) end)

      environment = %TestWorkflowEnvironment{
        mode: :local,
        process: :not_a_port,
        container: {docker, "teardown-container"},
        data_dir: context.directory
      }

      assert :ok = TestWorkflowEnvironment.teardown(environment)
      assert File.read!(log) =~ "rm -f teardown-container"
      refute File.exists?(context.directory)
    end

    test "an empty environment is still a no-op" do
      assert :ok = TestWorkflowEnvironment.teardown(%TestWorkflowEnvironment{})
    end
  end

  describe "sandbox container tracking" do
    setup do
      on_exit(fn -> :persistent_term.erase({TestWorkflowEnvironment, :containers}) end)
      :ok
    end

    test "a container whose removal failed stays tracked and is swept by stop_all/0" do
      log = tmp_path("docker-#{unique()}.log")
      docker = fake_docker(log, 1)
      on_exit(fn -> File.rm_rf(docker) && File.rm_rf(log) end)

      assert {:error, {:server_start_timeout, _reason}} =
               TestWorkflowEnvironment.create_sandbox(docker: docker, startup_timeout: 50)

      assert [{^docker, name}] = TestWorkflowEnvironment.tracked_containers()
      assert name =~ "temporal-elixir-"

      assert :ok = TestWorkflowEnvironment.stop_all()
      assert TestWorkflowEnvironment.tracked_containers() == []

      lines = log |> File.read!() |> String.split("\n", trim: true)
      assert Enum.count(lines, &(&1 == "rm -f #{name}")) == 2
    end

    test "a removed container is forgotten" do
      log = tmp_path("docker-#{unique()}.log")
      docker = fake_docker(log, 0)
      on_exit(fn -> File.rm_rf(docker) && File.rm_rf(log) end)

      assert {:error, {:server_start_timeout, _reason}} =
               TestWorkflowEnvironment.create_sandbox(docker: docker, startup_timeout: 50)

      assert TestWorkflowEnvironment.tracked_containers() == []
      assert File.read!(log) =~ "rm -f temporal-elixir-"
    end

    test "teardown/1 forgets the container it removed" do
      log = tmp_path("docker-#{unique()}.log")
      docker = fake_docker(log, 0)
      on_exit(fn -> File.rm_rf(docker) && File.rm_rf(log) end)

      :persistent_term.put({TestWorkflowEnvironment, :containers}, [{docker, "kept"}])

      assert :ok =
               TestWorkflowEnvironment.teardown(%TestWorkflowEnvironment{
                 mode: :sandbox,
                 container: {docker, "kept"}
               })

      assert TestWorkflowEnvironment.tracked_containers() == []
    end
  end

  defp unique, do: System.unique_integer([:positive])

  defp tmp_path(name), do: Path.join(System.tmp_dir!(), name)

  defp fake_docker(log, rm_status) do
    path = tmp_path("fake-docker-#{unique()}")

    File.write!(path, """
    #!/bin/sh
    echo "$*" >> #{log}
    case "$1" in
      rm) exit #{rm_status} ;;
      *) exit 0 ;;
    esac
    """)

    File.chmod!(path, 0o755)
    path
  end
end
