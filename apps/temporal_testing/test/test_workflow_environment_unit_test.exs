defmodule Temporal.Testing.TestWorkflowEnvironmentUnitTest do
  use ExUnit.Case, async: true

  alias Temporal.Testing.TestWorkflowEnvironment

  test "non-time-skipping environments use wall-clock sleep and time" do
    environment = %TestWorkflowEnvironment{mode: :existing}
    started_at = System.monotonic_time(:millisecond)

    assert :ok = TestWorkflowEnvironment.sleep(environment, 1)
    assert System.monotonic_time(:millisecond) - started_at >= 1
    assert {:ok, %DateTime{}} = TestWorkflowEnvironment.current_time(environment)
  end

  test "sandbox reports missing Docker and command startup failures" do
    assert {:error, :docker_not_found} =
             TestWorkflowEnvironment.create_sandbox(docker: nil)

    false_executable = System.find_executable("false")

    if false_executable do
      assert {:error, {:docker_failed, status, _output}} =
               TestWorkflowEnvironment.create_sandbox(docker: false_executable)

      assert status != 0
    end
  end

  test "local and time-skipping startup report an executable that exits early" do
    false_executable = System.find_executable("false")

    if false_executable do
      data_dir =
        Path.join(
          System.tmp_dir!(),
          "temporal-failed-local-#{System.unique_integer([:positive])}"
        )

      assert {:error, {:server_exited, status}} =
               TestWorkflowEnvironment.create_local(
                 executable: false_executable,
                 data_dir: data_dir,
                 startup_timeout: 1_000
               )

      assert status != 0
      refute File.exists?(data_dir)

      assert {:error, {:server_exited, status}} =
               TestWorkflowEnvironment.create_time_skipping(
                 executable: false_executable,
                 startup_timeout: 1_000
               )

      assert status != 0
    end
  end

  describe "connect_options/2" do
    test "forwards only client-relevant keys" do
      options =
        TestWorkflowEnvironment.connect_options("127.0.0.1:1234",
          namespace: "custom",
          rpc_timeout: 1_000,
          search_attributes: [Foo: :keyword],
          db_filename: "state.sqlite",
          ui_port: 8080,
          log_level: "debug",
          extra_args: ["--flag"],
          startup_timeout: 5_000,
          executable: "/bin/true",
          ip: "0.0.0.0",
          port: 1234,
          data_dir: "/tmp/x",
          image: "temporalio/temporal:latest",
          docker: "/usr/bin/docker"
        )

      assert options[:target] == "127.0.0.1:1234"
      assert options[:namespace] == "custom"
      assert options[:rpc_timeout] == 1_000

      for key <- [
            :search_attributes,
            :db_filename,
            :ui_port,
            :log_level,
            :extra_args,
            :startup_timeout,
            :executable,
            :ip,
            :port,
            :data_dir,
            :image,
            :docker
          ] do
        refute Keyword.has_key?(options, key), "#{key} should not reach the client"
      end
    end

    test "installs the assertion interceptor unless it is turned off" do
      assert Temporal.Testing.AssertionInterceptor in TestWorkflowEnvironment.connect_options(
               "localhost:7233"
             )[:interceptors]

      assert TestWorkflowEnvironment.connect_options("localhost:7233",
               assertion_interceptor: false
             )[:interceptors] == []

      refute Keyword.has_key?(
               TestWorkflowEnvironment.connect_options("localhost:7233"),
               :assertion_interceptor
             )
    end
  end

  describe "worker_options/2" do
    setup do
      connection = %Temporal.Client.Connection{
        channel: :fake,
        target: "127.0.0.1:7233",
        namespace: "default",
        identity: "test"
      }

      %{
        connection: connection,
        environment: %TestWorkflowEnvironment{
          mode: :existing,
          client: %Temporal.Client{connection: connection}
        }
      }
    end

    test "defaults workflow_failure_error_types so an assertion fails the execution", context do
      options = TestWorkflowEnvironment.worker_options(context.environment, task_queue: "q")

      assert options[:workflow_failure_error_types] == [Temporal.Failure.ApplicationError]
      assert options[:task_queue] == "q"
    end

    test "adds to a caller's list rather than replacing it, and never duplicates", context do
      assert TestWorkflowEnvironment.worker_options(context.environment,
               workflow_failure_error_types: [:nondeterminism]
             )[:workflow_failure_error_types] ==
               [:nondeterminism, Temporal.Failure.ApplicationError]

      assert TestWorkflowEnvironment.worker_options(context.environment,
               workflow_failure_error_types: [Temporal.Failure.ApplicationError]
             )[:workflow_failure_error_types] == [Temporal.Failure.ApplicationError]
    end

    test "supplies the environment's connection and lets a caller override it", context do
      assert TestWorkflowEnvironment.worker_options(context.environment)[:connection] ==
               context.connection

      assert TestWorkflowEnvironment.worker_options(context.environment, connection: :other)[
               :connection
             ] == :other
    end
  end

  test "teardown removes owned temporary data and tolerates an empty environment" do
    directory =
      Path.join(
        System.tmp_dir!(),
        "temporal-environment-unit-#{System.unique_integer([:positive])}"
      )

    File.mkdir_p!(directory)
    File.write!(Path.join(directory, "state"), "data")

    assert :ok =
             TestWorkflowEnvironment.teardown(%TestWorkflowEnvironment{data_dir: directory})

    refute File.exists?(directory)
    assert :ok = TestWorkflowEnvironment.teardown(%TestWorkflowEnvironment{})
  end
end
