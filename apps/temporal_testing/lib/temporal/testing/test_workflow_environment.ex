defmodule Temporal.Testing.TestWorkflowEnvironment do
  @moduledoc """
  Manages an existing server, Temporal CLI dev server, Docker sandbox, or time-skipping test server.

  The API follows TypeScript's `TestWorkflowEnvironment`: `create_local/1`,
  `create_time_skipping/1`, `create_from_existing_server/1`, `sleep/2`,
  `current_time/1`, `workflow/1`, `workflow_result/3`, `supports_time_skipping?/1`, and
  `teardown/1`.

  Wait for Workflows through `workflow/1` rather than `environment.client`: a time-skipping server
  holds its clock still for the duration of every client call, so an ordinary wait is a wait in
  real time.

  Start Workers through `start_worker/2` (or `worker_options/2`) rather than
  `Temporal.Worker.start_link/1` directly: it supplies the environment's connection and the
  `:workflow_failure_error_types` setting without which a failed assertion inside Workflow code
  hangs the test instead of failing it. See `worker_options/2`.
  """

  require Logger

  alias Temporal.Client
  alias Temporal.Client.Service
  alias Temporal.Common.Duration
  alias Temporal.Failure.ApplicationError
  alias Temporal.Testing.{AssertionInterceptor, Downloader, TestService}
  alias Temporal.Testing.TimeSkippingWorkflowClient

  defstruct [:mode, :target, :client, :process, :container, :data_dir, owns_server?: false]
  @type t :: %__MODULE__{}

  def create_from_existing_server(options \\ []) do
    target = Keyword.get(options, :target, "localhost:7233")

    with {:ok, client} <- Client.connect(connect_options(target, options)) do
      {:ok, %__MODULE__{mode: :existing, target: target, client: client}}
    end
  end

  @doc """
  Starts an ephemeral Temporal CLI dev server and connects a client to it.

  Server options are named rather than hand-built CLI flags, so a test does not have to know the
  dev server's command line:

    * `:namespace` — a Namespace to create at startup, and the one the returned client uses.
      Defaults to `"default"`.
    * `:search_attributes` — custom Search Attributes to register, as `[Name: :keyword]` or
      `[{"Name", :keyword}]`. Types: `:text`, `:keyword`, `:int`, `:double`, `:bool`,
      `:datetime`, `:keyword_list`. Registering them at startup is the only way to use them in a
      test — the dev server rejects an unregistered attribute on a Workflow start.
    * `:db_filename` — persist to this SQLite file instead of running in memory, so a restarted
      environment sees the previous run's Executions.
    * `:ip` — address to bind, default `127.0.0.1`.
    * `:port` — defaults to a free port.
    * `:ui` / `:ui_port` — serve the Web UI. Off unless either is set; `:ui_port` defaults to
      `port + 1000`.
    * `:log_format` / `:log_level` — passed through to the server.
    * `:extra_args` — appended verbatim, after every derived flag, so it can override them.

  Anything else is forwarded to `Temporal.Client.connect/1`.
  """
  def create_local(options \\ []) do
    with {:ok, executable} <- Downloader.ensure_executable(:cli, options) do
      port = Keyword.get_lazy(options, :port, &free_port/0)
      ip = Keyword.get(options, :ip, "127.0.0.1")
      target = "#{ip}:#{port}"
      data_dir = Keyword.get_lazy(options, :data_dir, &temporary_directory/0)

      process = open_port(executable, dev_server_args(port, ip, options))

      with :ok <- await_server(target, process, Keyword.get(options, :startup_timeout, 15_000)),
           {:ok, client} <- Client.connect(connect_options(target, options)) do
        {:ok,
         %__MODULE__{
           mode: :local,
           target: target,
           client: client,
           process: process,
           data_dir: data_dir,
           owns_server?: true
         }}
      else
        error ->
          stop_process(process)
          File.rm_rf(data_dir)
          error
      end
    end
  end

  def create_time_skipping(options \\ []) do
    with {:ok, executable} <- Downloader.ensure_executable(:test_server, options) do
      port = Keyword.get_lazy(options, :port, &free_port/0)
      target = "127.0.0.1:#{port}"

      process =
        open_port(executable, [Integer.to_string(port)] ++ Keyword.get(options, :extra_args, []))

      with :ok <- await_server(target, process, Keyword.get(options, :startup_timeout, 15_000)),
           {:ok, client} <- Client.connect(connect_options(target, options)) do
        {:ok,
         %__MODULE__{
           mode: :time_skipping,
           target: target,
           client: client,
           process: process,
           owns_server?: true
         }}
      else
        error ->
          stop_process(process)
          error
      end
    end
  end

  def create_sandbox(options \\ []) do
    docker = Keyword.get(options, :docker, System.find_executable("docker"))
    if is_nil(docker), do: {:error, :docker_not_found}, else: start_sandbox(docker, options)
  end

  defp start_sandbox(docker, options) do
    port = Keyword.get_lazy(options, :port, &free_port/0)
    name = "temporal-elixir-#{System.unique_integer([:positive])}"
    image = Keyword.get(options, :image, Temporal.Testing.Downloader.default_docker_image())

    args =
      ["run", "--rm", "--detach", "--name", name, "--publish", "#{port}:7233", image] ++
        dev_server_args(7233, "0.0.0.0", options)

    case System.cmd(docker, args, stderr_to_stdout: true) do
      {_, 0} ->
        target = "127.0.0.1:#{port}"
        container = {docker, name}
        track_container(container)

        with :ok <- await_server(target, nil, Keyword.get(options, :startup_timeout, 30_000)),
             {:ok, client} <- Client.connect(connect_options(target, options)) do
          {:ok,
           %__MODULE__{
             mode: :sandbox,
             target: target,
             client: client,
             container: container,
             owns_server?: true
           }}
        else
          error ->
            remove_container(container)
            error
        end

      {output, status} ->
        {:error, {:docker_failed, status, output}}
    end
  end

  @doc """
  Worker options for this environment, with the defaults a test needs.

  Two of them, and both exist because a Worker's production defaults are wrong for a test:

    * `:connection` — the environment's own, so a Worker joins the server the test just started.
    * `:workflow_failure_error_types` — extended with `Temporal.Failure.ApplicationError`.

  The second is what makes an assertion inside Workflow code observable. A raise anywhere in the
  Workflow body or a Signal handler fails the *Workflow Task*, and the server redelivers a failed
  Workflow Task forever: the test does not fail, it hangs until its own timeout, and the assertion
  message is buried under retries. `:workflow_failure_error_types` is the only switch that turns
  that into a terminal `FailWorkflowExecution`, and it defaults to `[]` — so
  `Temporal.Testing.AssertionInterceptor` converting the assertion into an `ApplicationError`
  accomplishes nothing on its own.

  Ending the execution is destructive and therefore off by default in production; under a test
  environment a wedged Workflow is strictly worse than a failed one.

      {:ok, worker} =
        TestWorkflowEnvironment.start_worker(environment,
          task_queue: queue,
          workflows: [MyWorkflow]
        )

  Pass `workflow_failure_error_types:` explicitly to add to it; `ApplicationError` is appended
  rather than replacing what was given.
  """
  @spec worker_options(t(), keyword()) :: keyword()
  def worker_options(%__MODULE__{} = environment, options \\ []) do
    options
    |> Keyword.put_new_lazy(:connection, fn -> environment.client.connection end)
    |> Keyword.update(:workflow_failure_error_types, [ApplicationError], fn types ->
      if ApplicationError in types, do: types, else: types ++ [ApplicationError]
    end)
  end

  @doc """
  Starts a `Temporal.Worker` against this environment, using `worker_options/2`.
  """
  @spec start_worker(t(), keyword()) :: Supervisor.on_start()
  def start_worker(%__MODULE__{} = environment, options \\ []),
    do: Temporal.Worker.start_link(worker_options(environment, options))

  @doc """
  Whether this environment's server can skip time.

  The behaviour of `sleep/2` and `workflow_result/3` differs between the two, and a test that has
  to know which it got should ask rather than match on the struct.
  """
  @spec supports_time_skipping?(t()) :: boolean()
  def supports_time_skipping?(%__MODULE__{mode: mode}), do: mode == :time_skipping

  @doc """
  A Workflow client whose result-waiting lets the server's clock advance.

  See `Temporal.Testing.TimeSkippingWorkflowClient`. Returned for every environment, so a test
  written against a time-skipping server runs unchanged against a real one.
  """
  @spec workflow(t()) :: TimeSkippingWorkflowClient.t()
  def workflow(%__MODULE__{} = environment), do: TimeSkippingWorkflowClient.new(environment)

  @doc """
  Advances the clock by `duration`, or really sleeps when the server cannot skip time.

  Answers `:ok` in both modes. A test that sleeps does not care which server it is talking to, and
  returning the raw response in only one of them makes every caller match on two shapes.
  """
  @spec sleep(t(), Duration.input()) :: :ok | {:error, term()}
  def sleep(%__MODULE__{mode: :time_skipping} = environment, duration) do
    request = %TestService.SleepRequest{duration: Duration.to_proto(duration)}

    with {:ok, _response} <-
           test_service_rpc(environment, :unlock_time_skipping_with_sleep, request,
             timeout: 60_000
           ) do
      :ok
    end
  end

  def sleep(_environment, duration) do
    Process.sleep(Duration.to_milliseconds(duration))
    :ok
  end

  def current_time(%__MODULE__{mode: :time_skipping} = environment) do
    with {:ok, response} <-
           test_service_rpc(environment, :get_current_time, %Google.Protobuf.Empty{}) do
      %Google.Protobuf.Timestamp{seconds: seconds, nanos: nanos} = response.time
      {:ok, DateTime.from_unix!(seconds * 1_000_000_000 + nanos, :nanosecond)}
    end
  end

  def current_time(_environment), do: {:ok, DateTime.utc_now()}

  @doc """
  Runs `fun` with the server's clock free to advance, restoring the lock afterwards.

  The test server locks time skipping for the duration of every client call, so anything that
  waits on a Workflow waits in real time unless the lock is lifted around it. On an environment
  that cannot skip time this is just `fun.()`.
  """
  @spec with_time_skipping(t(), (-> result)) :: result when result: term()
  def with_time_skipping(%__MODULE__{mode: :time_skipping} = environment, fun) do
    {:ok, _response} =
      test_service_rpc(
        environment,
        :unlock_time_skipping,
        %TestService.UnlockTimeSkippingRequest{}
      )

    try do
      fun.()
    after
      _ =
        test_service_rpc(environment, :lock_time_skipping, %TestService.LockTimeSkippingRequest{})
    end
  end

  def with_time_skipping(%__MODULE__{}, fun), do: fun.()

  @doc "Waits for a Workflow's result, letting the server skip time while it waits."
  @spec workflow_result(t(), Temporal.Client.WorkflowHandle.t(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def workflow_result(%__MODULE__{} = environment, handle, options \\ []) do
    with_time_skipping(environment, fn ->
      Temporal.Client.WorkflowHandle.result(handle, options)
    end)
  end

  defp test_service_rpc(environment, rpc, request, options \\ []) do
    Service.rpc(environment.client.connection, TestService.Stub, rpc, request, options)
  end

  @doc """
  Releases everything this environment owns: client, server process, container, data directory.

  Every step is independent. Teardown runs from an `on_exit` callback against resources that may
  already be half-gone — a closed channel, a killed server, a removed container — and a bare
  sequence abandoned the rest the moment one of them raised. The server outliving the test run,
  still holding its port, is the expensive failure; a client that could not close is not.
  """
  @spec teardown(t()) :: :ok
  def teardown(%__MODULE__{} = environment) do
    guard("closing the client", fn ->
      if environment.client, do: Client.close(environment.client)
    end)

    guard("stopping the server process", fn ->
      if environment.process, do: stop_process(environment.process)
    end)

    guard("removing the container", fn ->
      if environment.container, do: remove_container(environment.container)
    end)

    guard("removing the data directory", fn ->
      if environment.data_dir, do: File.rm_rf(environment.data_dir)
    end)

    :ok
  end

  defp guard(step, fun) do
    _ = fun.()
    :ok
  catch
    kind, reason ->
      Logger.warning(
        "Temporal test environment teardown failed while #{step}\n" <>
          Exception.format(kind, reason, __STACKTRACE__)
      )

      :ok
  end

  @doc """
  Creates a Nexus Endpoint scoped to this environment and returns its name and server id.

  Every live Nexus test needs an Endpoint, and building one by hand means reaching for the
  Operator client, inventing a unique name, and remembering to delete it. A name collision between
  two test files is not a test failure but a confusing routing bug — operations reach the other
  file's Worker — so the name is made unique unless one is given.

    * `:name` — defaults to a unique `"test-endpoint-<n>"`.
    * `:task_queue` — the Task Queue a Worker in this environment serves. Required unless `:url`.
    * `:namespace` — defaults to the environment client's Namespace.
    * `:url` — an external target instead of a Worker.

  Prefer `with_nexus_endpoint/3` when the Endpoint is only needed for the duration of a block; it
  deletes the Endpoint even if the block raises.
  """
  @spec create_nexus_endpoint(t(), keyword()) ::
          {:ok, %{id: String.t(), name: String.t()}} | {:error, term()}
  def create_nexus_endpoint(%__MODULE__{} = environment, options \\ []) do
    name =
      Keyword.get_lazy(options, :name, fn ->
        "test-endpoint-#{System.unique_integer([:positive])}"
      end)

    operator = Temporal.Client.operator(environment.client)

    with {:ok, endpoint} <-
           Temporal.Nexus.Endpoint.create(operator, name, endpoint_target(environment, options)) do
      {:ok, %{id: endpoint.id, name: name}}
    end
  end

  defp endpoint_target(environment, options) do
    case Keyword.get(options, :url) do
      nil ->
        [
          worker: [
            namespace: Keyword.get(options, :namespace, environment.client.connection.namespace),
            task_queue: Keyword.fetch!(options, :task_queue)
          ]
        ]

      url ->
        [external: [url: url]]
    end
  end

  @doc """
  Deletes an Endpoint created by `create_nexus_endpoint/2`.

  A missing Endpoint is not an error: cleanup runs after a test that may already have deleted it,
  and a teardown that fails on that is worse than one that does nothing.
  """
  @spec delete_nexus_endpoint(t(), String.t()) :: :ok | {:error, term()}
  def delete_nexus_endpoint(%__MODULE__{} = environment, id) do
    operator = Temporal.Client.operator(environment.client)

    case Temporal.Nexus.Endpoint.delete(operator, id) do
      {:ok, _response} ->
        :ok

      {:error, reason} ->
        if Temporal.Client.Error.grpc_status(reason) == 5, do: :ok, else: {:error, reason}
    end
  end

  @doc """
  Runs `fun` with a Nexus Endpoint, deleting it afterwards whether or not `fun` raises.

      TestWorkflowEnvironment.with_nexus_endpoint(environment, [task_queue: queue], fn endpoint ->
        Workflow.start_nexus(endpoint.name, "service", "operation", %{})
      end)

  Returns whatever `fun` returns, or the `{:error, reason}` from creating the Endpoint.
  """
  @spec with_nexus_endpoint(t(), keyword(), (%{id: String.t(), name: String.t()} -> result)) ::
          result | {:error, term()}
        when result: term()
  def with_nexus_endpoint(%__MODULE__{} = environment, options \\ [], fun) do
    case create_nexus_endpoint(environment, options) do
      {:ok, endpoint} ->
        try do
          fun.(endpoint)
        after
          delete_nexus_endpoint(environment, endpoint.id)
        end

      error ->
        error
    end
  end

  @doc """
  The `temporal server start-dev` arguments `create_local/1` derives from `options`.

  Exposed so the derived flags can be asserted without downloading and starting a server.
  """
  @spec dev_server_args(pos_integer(), String.t(), keyword()) :: [String.t()]
  def dev_server_args(port, ip \\ "127.0.0.1", options \\ []) do
    ["server", "start-dev", "--ip", ip, "--port", Integer.to_string(port)] ++
      ui_args(port, options) ++
      namespace_args(options) ++
      db_args(options) ++
      search_attribute_args(options) ++
      log_args(options) ++
      Keyword.get(options, :extra_args, [])
  end

  defp ui_args(port, options) do
    ui_port = Keyword.get(options, :ui_port)

    case {Keyword.get(options, :ui, ui_port != nil), ui_port} do
      {false, _} -> ["--headless"]
      {true, nil} -> ["--ui-port", Integer.to_string(port + 1000)]
      {true, ui_port} -> ["--ui-port", Integer.to_string(ui_port)]
    end
  end

  defp namespace_args(options) do
    case Keyword.get(options, :namespace) do
      nil -> []
      namespace -> ["--namespace", to_string(namespace)]
    end
  end

  defp db_args(options) do
    case Keyword.get(options, :db_filename) do
      nil -> []
      filename -> ["--db-filename", filename]
    end
  end

  @search_attribute_types %{
    text: "Text",
    keyword: "Keyword",
    int: "Int",
    double: "Double",
    bool: "Bool",
    datetime: "Datetime",
    keyword_list: "KeywordList"
  }

  defp search_attribute_args(options) do
    options
    |> Keyword.get(:search_attributes, [])
    |> Enum.flat_map(fn {name, type} ->
      ["--search-attribute", "#{name}=#{search_attribute_type!(type)}"]
    end)
  end

  defp search_attribute_type!(type) do
    case Map.fetch(@search_attribute_types, type) do
      {:ok, name} ->
        name

      :error ->
        raise ArgumentError,
              "unknown Search Attribute type #{inspect(type)}, expected one of " <>
                inspect(Map.keys(@search_attribute_types))
    end
  end

  defp log_args(options) do
    format = Keyword.get(options, :log_format)
    level = Keyword.get(options, :log_level)

    if(format, do: ["--log-format", to_string(format)], else: []) ++
      if(level, do: ["--log-level", to_string(level)], else: [])
  end

  @client_options [
    :namespace,
    :identity,
    :api_key,
    :retry,
    :data_converter,
    :payload_codecs,
    :external_storage,
    :encode_common_attributes,
    :interceptors,
    :metadata,
    :rpc_timeout,
    :long_poll_timeout,
    :tls,
    :keepalive,
    :keepalive_timeout,
    :proxy,
    :adapter_opts,
    :plugins,
    :lazy
  ]

  @doc """
  The `Temporal.Client.connect/1` options an environment derives from `options` for `target`.

  Only client-relevant keys are forwarded; server and downloader options stay with the server.
  Exposed alongside `dev_server_args/3` so both halves of an environment's configuration can be
  asserted without starting anything.
  """
  @spec connect_options(String.t(), keyword()) :: keyword()
  def connect_options(target, options \\ []) do
    interceptors = Keyword.get(options, :interceptors, [])

    interceptors =
      if Keyword.get(options, :assertion_interceptor, true) and
           AssertionInterceptor not in interceptors do
        [AssertionInterceptor | interceptors]
      else
        interceptors
      end

    options
    |> Keyword.take(@client_options)
    |> Keyword.merge(target: target, interceptors: interceptors)
  end

  @watchdog """
  exec 3<&0
  "$@" 0</dev/null 3<&- &
  server=$!
  trap 'kill -TERM "$server" 2>/dev/null; wait "$server"; exit 143' TERM INT HUP
  {
    while read -r _line; do :; done
    kill -TERM "$server" 2>/dev/null
    sleep 2
    kill -KILL "$server" 2>/dev/null
  } 0<&3 >/dev/null 2>&1 &
  watcher=$!
  exec 3<&-
  wait "$server"
  status=$?
  kill "$watcher" 2>/dev/null
  exit "$status"
  """

  @doc false
  def watchdog_script, do: @watchdog

  @doc false
  def open_port(executable, args) do
    {command, args} = supervised_command(executable, args)

    port =
      Port.open({:spawn_executable, command}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        args: args
      ])

    if os_pid = os_pid(port), do: track_server(os_pid)
    port
  end

  defp supervised_command(executable, args) do
    case {:os.type(), System.find_executable("sh")} do
      {{:unix, _name}, sh} when is_binary(sh) ->
        {sh, ["-c", @watchdog, "temporal-server", executable | args]}

      _other ->
        {executable, args}
    end
  end

  defp await_server(target, process, timeout) do
    [host, port] = String.split(target, ":")
    deadline = System.monotonic_time(:millisecond) + timeout
    do_await_server(String.to_charlist(host), String.to_integer(port), process, deadline)
  end

  defp do_await_server(host, port, process, deadline) do
    case :gen_tcp.connect(host, port, [:binary, active: false], 200) do
      {:ok, socket} ->
        :gen_tcp.close(socket)
        :ok

      {:error, reason} ->
        if System.monotonic_time(:millisecond) < deadline do
          receive do
            {^process, {:exit_status, status}} when not is_nil(process) ->
              {:error, {:server_exited, status}}

            {^process, {:data, _output}} when not is_nil(process) ->
              do_await_server(host, port, process, deadline)
          after
            100 -> do_await_server(host, port, process, deadline)
          end
        else
          {:error, {:server_start_timeout, reason}}
        end
    end
  end

  defp free_port do
    {:ok, socket} = :gen_tcp.listen(0, [:binary, active: false])
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    port
  end

  @scratch_root "temporal-elixir-test-envs"

  defp temporary_directory do
    sweep_stale_directories()

    path =
      System.tmp_dir!()
      |> Path.join(@scratch_root)
      |> Path.join("env-#{System.unique_integer([:positive])}")

    File.mkdir_p!(path)
    path
  end

  defp sweep_stale_directories do
    root = Path.join(System.tmp_dir!(), @scratch_root)
    cutoff = System.os_time(:second) - 3_600

    case File.ls(root) do
      {:ok, entries} ->
        for entry <- entries,
            path = Path.join(root, entry),
            stale?(path, cutoff),
            do: File.rm_rf(path)

      {:error, _reason} ->
        :ok
    end
  end

  defp stale?(path, cutoff) do
    case File.stat(path, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} -> mtime < cutoff
      {:error, _reason} -> false
    end
  end

  defp stop_process(port) do
    os_pid = os_pid(port)
    safe_port_close(port)

    if os_pid do
      kill(os_pid)
      forget_server(os_pid)
    end

    :ok
  end

  defp remove_container({docker, name} = container) do
    case System.cmd(docker, ["rm", "-f", name], stderr_to_stdout: true) do
      {_output, 0} ->
        forget_container(container)
        :ok

      {output, status} ->
        {:error, {status, output}}
    end
  end

  @servers {__MODULE__, :servers}
  @containers {__MODULE__, :containers}

  @doc """
  Stops every server this VM started that is still running, and removes every sandbox container.

  A safety net, not the normal path: `teardown/1` is. It exists because teardown lives in each
  suite's `on_exit`, alongside whatever else that suite has to clean up, and ExUnit abandons the
  rest of a callback the moment one step raises. A Worker that fails to shut down therefore takes
  the server teardown with it, and the server keeps running for as long as the VM does.

  Call it from `ExUnit.after_suite/1`. On Unix a server never outlives the VM: it runs under a
  shell that stops it once the VM's end of the port closes, however the VM exits.
  """
  @spec stop_all() :: :ok
  def stop_all do
    for os_pid <- tracked_servers(), alive?(os_pid), do: kill(os_pid)

    for container <- tracked_containers() do
      guard("removing a tracked container", fn -> remove_container(container) end)
    end

    :persistent_term.erase(@servers)
    :persistent_term.erase(@containers)
    :ok
  end

  defp track_server(os_pid),
    do: :persistent_term.put(@servers, [os_pid | tracked_servers()])

  defp forget_server(os_pid),
    do: :persistent_term.put(@servers, tracked_servers() -- [os_pid])

  defp tracked_servers, do: :persistent_term.get(@servers, [])

  @doc """
  The `{docker, name}` sandbox containers this VM started and has not removed.

  Exposed so a suite can assert its own cleanup; `stop_all/0` is what acts on them.
  """
  @spec tracked_containers() :: [{String.t(), String.t()}]
  def tracked_containers, do: :persistent_term.get(@containers, [])

  defp track_container(container),
    do: :persistent_term.put(@containers, [container | tracked_containers()])

  defp forget_container(container),
    do: :persistent_term.put(@containers, tracked_containers() -- [container])

  defp os_pid(port) do
    case Port.info(port, :os_pid) do
      {:os_pid, os_pid} -> os_pid
      _other -> nil
    end
  rescue
    ArgumentError -> nil
  end

  defp kill(os_pid) do
    _ = System.cmd("kill", ["-TERM", Integer.to_string(os_pid)], stderr_to_stdout: true)

    unless await_exit(os_pid, System.monotonic_time(:millisecond) + 2_000) do
      _ = System.cmd("kill", ["-KILL", Integer.to_string(os_pid)], stderr_to_stdout: true)
    end

    :ok
  end

  defp await_exit(os_pid, deadline) do
    cond do
      not alive?(os_pid) -> true
      System.monotonic_time(:millisecond) >= deadline -> false
      true -> (Process.sleep(50) && false) || await_exit(os_pid, deadline)
    end
  end

  defp alive?(os_pid) do
    {_output, status} =
      System.cmd("kill", ["-0", Integer.to_string(os_pid)], stderr_to_stdout: true)

    status == 0
  end

  defp safe_port_close(port) do
    if Port.info(port), do: Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end
end
