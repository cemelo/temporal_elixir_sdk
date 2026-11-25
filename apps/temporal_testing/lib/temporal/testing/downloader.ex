defmodule Temporal.Testing.Downloader do
  @moduledoc """
  Obtains the Temporal binaries the end-to-end suite runs against.

  Two artifacts are involved: the `temporal` CLI, whose dev server backs
  `Temporal.Testing.TestWorkflowEnvironment.create_local/1`, and `temporal-test-server`, which backs
  `create_time_skipping/1`.

  ## Versions are pinned

  A third pin, `:cli_preview`, names a prerelease CLI whose embedded server is newer than the
  stable one. Only the live tests for features no stable server implements yet use it; override
  it with `TEMPORAL_CLI_PREVIEW_VERSION`.

  Both default to a version constant checked into this repository rather than to whatever the
  download service currently considers newest. A suite that runs on every commit must not change
  what it is testing against because an unrelated release happened. Override per artifact with
  `TEMPORAL_CLI_VERSION` and `TEMPORAL_TEST_SERVER_VERSION`.

  Versions are `v`-prefixed — `v1.10.1`, not `1.10.1`, which the download service rejects. The
  unpinned aliases `default` and `latest` are still accepted and are the only values subject to
  cache expiry, since a pinned version is immutable and re-downloading it is pure waste.

  A `temporal` or `temporal-test-server` already on `PATH` is therefore *not* used. It is whatever
  the developer happened to install, and silently substituting it makes the suite test a version
  nobody chose — the exact outcome pinning exists to prevent. Pass `use_path_executable: true` to
  opt in, or `executable: path` to name one outright.

  ## Checksums

  The download service publishes no checksum alongside its artifacts, so there is nothing to verify
  against automatically. A caller that has obtained a digest out of band can pass
  `checksum: {:sha256, hex}` and it will be enforced. Absent that, no integrity claim is made — this
  module does not pretend otherwise.
  """

  @cli_version "v1.10.1"
  @test_server_version "v1.41.1"
  # A prerelease CLI embedding a server newer than the stable one, for the few live tests that
  # cover features no stable server implements yet. Pinned for the same reason the others are.
  @cli_preview_version "v1.9.4-time-skipping"

  @unpinned_ttl_seconds 7 * 24 * 60 * 60
  @unpinned ["default", "latest"]
  @lock_timeout_ms 120_000
  @lock_stale_ms 300_000

  @type kind :: :cli | :test_server
  @type version_kind :: kind() | :cli_preview

  @doc "The version used when a caller does not specify one."
  @spec default_version(version_kind()) :: String.t()
  def default_version(:cli), do: System.get_env("TEMPORAL_CLI_VERSION") || @cli_version

  def default_version(:cli_preview),
    do: System.get_env("TEMPORAL_CLI_PREVIEW_VERSION") || @cli_preview_version

  def default_version(:test_server),
    do: System.get_env("TEMPORAL_TEST_SERVER_VERSION") || @test_server_version

  @doc """
  The Docker image `create_sandbox/1` runs when a caller does not name one.

  It is the pinned CLI version's image rather than `latest`, for the same reason the downloaded
  binaries are pinned: the sandbox suite and the local suite should test the same server.
  """
  @spec default_docker_image() :: String.t()
  def default_docker_image, do: "temporalio/temporal:" <> String.trim_leading(@cli_version, "v")

  @doc """
  Whether the executables the integration suite needs can be obtained.

  Returns `:ok` when every `kind` is already installed, already cached, or downloads
  successfully, and `{:error, {kind, reason}}` for the first one that cannot be obtained.
  Deliberately not named `available?/1` — it answers with a reason rather than a boolean, because a
  caller that is about to skip a whole test suite needs to say *why*.

  This performs the download if the executable is missing, so the first call on a clean machine is
  slow. That is intended: the alternative is discovering the failure inside `setup`, once per test.
  """
  @spec check_available([kind()], keyword()) :: :ok | {:error, term()}
  def check_available(kinds \\ [:cli, :test_server], options \\ []) do
    Enum.reduce_while(kinds, :ok, fn kind, :ok ->
      case ensure_executable(kind, options) do
        {:ok, _path} -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, {kind, reason}}}
      end
    end)
  end

  @doc """
  The path to `kind`'s executable, downloading the pinned version if it is not already cached.

  `executable: path` uses that binary and nothing else. `use_path_executable: true` allows one
  found on `PATH` — off by default, because an unpinned binary is not what the suite claims to be
  testing against. `force_download: true` ignores both and the cache.
  """
  @spec ensure_executable(kind(), keyword()) :: {:ok, String.t()} | {:error, term()}
  def ensure_executable(kind, options \\ []) do
    path_executable =
      if Keyword.get(options, :use_path_executable, false) and
           not Keyword.get(options, :force_download, false) do
        System.find_executable(if(kind == :cli, do: "temporal", else: "temporal-test-server"))
      end

    case Keyword.get(options, :executable) || path_executable do
      path when is_binary(path) -> {:ok, path}
      nil -> download(kind, options)
    end
  end

  defp download(kind, options) do
    version = Keyword.get(options, :version) || default_version(kind)

    cache_dir =
      Keyword.get(options, :cache_dir, Path.join(System.tmp_dir!(), "temporal-elixir-sdk"))

    File.mkdir_p!(cache_dir)
    name = if kind == :cli, do: "temporal-#{version}", else: "temporal-test-server-#{version}"
    output = Path.join(cache_dir, name)

    if usable?(output, version, options) do
      {:ok, output}
    else
      with_lock(output, fn ->
        if usable?(output, version, options) do
          {:ok, output}
        else
          http_get = Keyword.get(options, :http_get, &get/1)
          do_download(kind, version, output, http_get, options)
        end
      end)
    end
  end

  defp usable?(output, version, options) do
    cond do
      Keyword.get(options, :force_download, false) -> false
      not File.regular?(output) -> false
      version not in @unpinned -> true
      true -> fresh?(output)
    end
  end

  defp fresh?(output) do
    case File.stat(output, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} ->
        System.os_time(:second) - mtime < @unpinned_ttl_seconds

      _error ->
        false
    end
  end

  defp do_download(kind, version, output, http_get, options) do
    :inets.start()
    :ssl.start()
    artifact = if kind == :cli, do: "cli", else: "temporal-test-server"

    platform =
      case :os.type() do
        {:win32, _name} -> "windows"
        {:unix, :darwin} -> "darwin"
        _other -> "linux"
      end

    arch =
      if :erlang.system_info(:system_architecture)
         |> to_string()
         |> String.contains?(["aarch64", "arm64"]) do
        "arm64"
      else
        "amd64"
      end

    info_url =
      "https://temporal.download/#{artifact}/#{version}?platform=#{platform}&arch=#{arch}&preferred_format=tar.gz&sdk-name=temporal-sdk-elixir&sdk-version=0.1.0"

    with {:ok, info_body} <- http_get.(info_url),
         {:ok, info} <- Jason.decode(info_body),
         archive_url when is_binary(archive_url) <- info["archiveUrl"] || info["archive_url"],
         file when is_binary(file) <- info["fileToExtract"] || info["file_to_extract"],
         {:ok, archive} <- http_get.(archive_url),
         :ok <- verify_checksum(archive, Keyword.get(options, :checksum)),
         :ok <- extract(archive, file, output) do
      File.chmod!(output, 0o755)
      {:ok, output}
    else
      {:error, {:temporal_checksum_mismatch, _} = mismatch} ->
        File.rm(output)
        {:error, mismatch}

      error ->
        File.rm(output)
        {:error, {:temporal_download_failed, error}}
    end
  end

  defp verify_checksum(_archive, nil), do: :ok

  defp verify_checksum(archive, {algorithm, expected}) do
    actual = algorithm |> :crypto.hash(archive) |> Base.encode16(case: :lower)

    if actual == String.downcase(expected) do
      :ok
    else
      {:error,
       {:temporal_checksum_mismatch,
        %{algorithm: algorithm, expected: String.downcase(expected), actual: actual}}}
    end
  end

  defp with_lock(output, fun) do
    lock = output <> ".lock"
    deadline = System.monotonic_time(:millisecond) + @lock_timeout_ms

    case acquire(lock, deadline) do
      :ok ->
        try do
          fun.()
        after
          File.rmdir(lock)
        end

      {:error, :timeout} ->
        fun.()
    end
  end

  defp acquire(lock, deadline) do
    case File.mkdir(lock) do
      :ok ->
        :ok

      {:error, :eexist} ->
        cond do
          stale?(lock) -> File.rmdir(lock) && acquire(lock, deadline)
          System.monotonic_time(:millisecond) >= deadline -> {:error, :timeout}
          true -> Process.sleep(25) && acquire(lock, deadline)
        end

      {:error, _reason} ->
        {:error, :timeout}
    end
  end

  defp stale?(lock) do
    case File.stat(lock, time: :posix) do
      {:ok, %File.Stat{mtime: mtime}} ->
        System.os_time(:second) - mtime > div(@lock_stale_ms, 1000)

      _error ->
        false
    end
  end

  defp get(url) do
    request = {String.to_charlist(url), []}

    http_options = [
      autoredirect: true,
      timeout: 30_000,
      connect_timeout: 10_000,
      ssl: [verify: :verify_peer, cacertfile: String.to_charlist(CAStore.file_path())]
    ]

    case :httpc.request(:get, request, http_options, body_format: :binary) do
      {:ok, {{_, status, _}, _, body}} when status in 200..299 -> {:ok, body}
      other -> {:error, other}
    end
  end

  defp extract(archive, file, output) do
    temp = output <> ".extract-#{System.unique_integer([:positive])}"
    File.mkdir_p!(temp)

    try do
      case :erl_tar.extract({:binary, archive}, [:compressed, {:cwd, String.to_charlist(temp)}]) do
        :ok ->
          source = Path.join(temp, file)
          File.mkdir_p!(Path.dirname(output))
          File.cp!(source, output)
          :ok

        error ->
          error
      end
    after
      File.rm_rf(temp)
    end
  end
end
