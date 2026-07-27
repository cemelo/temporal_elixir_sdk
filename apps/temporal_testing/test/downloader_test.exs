defmodule Temporal.Testing.DownloaderTest do
  use ExUnit.Case, async: true

  alias Temporal.Testing.Downloader

  defp tmp_dir(label),
    do: Path.join(System.tmp_dir!(), "temporal-#{label}-#{System.unique_integer([:positive])}")

  defp age!(path, days) do
    seconds = System.os_time(:second) - days * 24 * 60 * 60

    mtime =
      seconds
      |> DateTime.from_unix!()
      |> DateTime.to_naive()
      |> NaiveDateTime.to_erl()

    File.touch!(path, mtime)
  end

  defp fixture(label) do
    root = tmp_dir(label)
    source = Path.join(root, "source")
    cache = Path.join(root, "cache")
    File.mkdir_p!(source)
    File.write!(Path.join(source, "temporal"), "#!/bin/sh\necho temporal\n")

    File.cd!(source, fn ->
      :ok = :erl_tar.create(~c"archive.tar.gz", [~c"temporal"], [:compressed])
    end)

    archive = File.read!(Path.join(source, "archive.tar.gz"))
    on_exit(fn -> File.rm_rf(root) end)

    http_get = fn url ->
      if String.starts_with?(url, "https://temporal.download/") do
        {:ok,
         Jason.encode!(%{
           "archiveUrl" => "https://download.test/archive.tar.gz",
           "fileToExtract" => "temporal"
         })}
      else
        {:ok, archive}
      end
    end

    %{cache: cache, archive: archive, http_get: http_get}
  end

  test "uses an explicitly configured executable without downloading" do
    assert {:ok, "/custom/temporal"} =
             Downloader.ensure_executable(:cli, executable: "/custom/temporal")
  end

  test "downloads metadata, extracts the requested file, and marks it executable" do
    root = Path.join(System.tmp_dir!(), "temporal-download-#{System.unique_integer([:positive])}")
    source = Path.join(root, "source")
    cache = Path.join(root, "cache")
    File.mkdir_p!(source)
    File.write!(Path.join(source, "temporal"), "#!/bin/sh\necho temporal\n")

    archive_path = Path.join(source, "archive.tar.gz")

    File.cd!(source, fn ->
      assert :ok = :erl_tar.create(~c"archive.tar.gz", [~c"temporal"], [:compressed])
    end)

    archive = File.read!(archive_path)
    owner = self()

    http_get = fn url ->
      send(owner, {:download_url, url})

      if String.starts_with?(url, "https://temporal.download/") do
        {:ok,
         Jason.encode!(%{
           "archiveUrl" => "https://download.test/archive.tar.gz",
           "fileToExtract" => "temporal"
         })}
      else
        {:ok, archive}
      end
    end

    on_exit(fn -> File.rm_rf(root) end)

    assert {:ok, executable} =
             Downloader.ensure_executable(:cli,
               cache_dir: cache,
               version: "fixture",
               force_download: true,
               http_get: http_get
             )

    assert File.read!(executable) == "#!/bin/sh\necho temporal\n"
    assert {:ok, stat} = File.stat(executable)
    assert Bitwise.band(stat.mode, 0o111) != 0
    assert_receive {:download_url, info_url}
    assert info_url =~ "/cli/fixture?"
    assert info_url =~ "platform="
    assert info_url =~ "arch="
    assert_receive {:download_url, "https://download.test/archive.tar.gz"}
  end

  test "wraps metadata, HTTP, and archive failures" do
    cache =
      Path.join(
        System.tmp_dir!(),
        "temporal-download-errors-#{System.unique_integer([:positive])}"
      )

    on_exit(fn -> File.rm_rf(cache) end)

    assert {:error, {:temporal_download_failed, {:error, :offline}}} =
             Downloader.ensure_executable(:test_server,
               cache_dir: cache,
               version: "offline",
               force_download: true,
               http_get: fn _ -> {:error, :offline} end
             )

    assert {:error, {:temporal_download_failed, {:error, %Jason.DecodeError{}}}} =
             Downloader.ensure_executable(:cli,
               cache_dir: cache,
               version: "invalid-json",
               force_download: true,
               http_get: fn _ -> {:ok, "not-json"} end
             )

    responses = start_supervised!({Agent, fn -> [:metadata, :archive] end})

    http_get = fn _url ->
      case Agent.get_and_update(responses, fn [next | rest] -> {next, rest} end) do
        :metadata ->
          {:ok,
           Jason.encode!(%{
             "archive_url" => "https://download.test/corrupt",
             "file_to_extract" => "temporal-test-server"
           })}

        :archive ->
          {:ok, "not-a-tarball"}
      end
    end

    assert {:error, {:temporal_download_failed, _reason}} =
             Downloader.ensure_executable(:test_server,
               cache_dir: cache,
               version: "corrupt",
               force_download: true,
               http_get: http_get
             )
  end

  describe "version pinning" do
    test "defaults to the versions checked into the repo" do
      assert "v" <> _ = Downloader.default_version(:cli)
      assert "v" <> _ = Downloader.default_version(:test_server)
    end

    test "environment variables override the pinned versions" do
      System.put_env("TEMPORAL_CLI_VERSION", "v9.9.9")
      System.put_env("TEMPORAL_TEST_SERVER_VERSION", "v8.8.8")

      on_exit(fn ->
        System.delete_env("TEMPORAL_CLI_VERSION")
        System.delete_env("TEMPORAL_TEST_SERVER_VERSION")
      end)

      assert Downloader.default_version(:cli) == "v9.9.9"
      assert Downloader.default_version(:test_server) == "v8.8.8"
    end

    test "different versions do not share a cache entry" do
      cache = tmp_dir("pin-collision")
      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      File.write!(Path.join(cache, "temporal-v1.0.0"), "old")

      assert {:ok, path} = Downloader.ensure_executable(:cli, cache_dir: cache, version: "v1.0.0")
      assert File.read!(path) == "old"

      assert {:error, _} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "v2.0.0",
                 http_get: fn _ -> {:error, :offline} end
               )
    end
  end

  describe "executables on PATH" do
    test "the pinned binary wins over one on PATH unless PATH is opted into" do
      directory = tmp_dir("path-binary")
      File.mkdir_p!(directory)
      on_exit(fn -> File.rm_rf(directory) end)

      global = Path.join(directory, "temporal")
      File.write!(global, "#!/bin/sh\necho global\n")
      File.chmod!(global, 0o755)

      original_path = System.get_env("PATH")
      on_exit(fn -> System.put_env("PATH", original_path) end)
      System.put_env("PATH", directory <> ":" <> original_path)

      cache = tmp_dir("path-binary-cache")
      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      pinned = Path.join(cache, "temporal-v1.0.0")
      File.write!(pinned, "pinned")

      assert {:ok, ^pinned} =
               Downloader.ensure_executable(:cli, cache_dir: cache, version: "v1.0.0")

      assert {:ok, ^global} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "v1.0.0",
                 use_path_executable: true
               )
    end
  end

  describe "cache expiry" do
    test "a pinned version never expires" do
      cache = tmp_dir("ttl-pinned")
      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      path = Path.join(cache, "temporal-v1.0.0")
      File.write!(path, "cached")
      age!(path, 400)

      assert {:ok, ^path} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "v1.0.0",
                 http_get: fn _ -> flunk("a pinned version must not be re-downloaded") end
               )
    end

    test "an unpinned version expires and refreshes" do
      cache = tmp_dir("ttl-unpinned")
      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      path = Path.join(cache, "temporal-default")
      File.write!(path, "stale")
      age!(path, 8)

      assert {:error, {:temporal_download_failed, {:error, :refreshed}}} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "default",
                 http_get: fn _ -> {:error, :refreshed} end
               )
    end

    test "an unpinned version within the TTL is reused" do
      cache = tmp_dir("ttl-fresh")
      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      path = Path.join(cache, "temporal-default")
      File.write!(path, "fresh")
      age!(path, 1)

      assert {:ok, ^path} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "default",
                 http_get: fn _ -> flunk("a fresh cache entry must not be re-downloaded") end
               )
    end
  end

  describe "checksum verification" do
    test "a matching checksum passes" do
      %{cache: cache, http_get: http_get, archive: archive} = fixture("checksum-ok")
      expected = :crypto.hash(:sha256, archive) |> Base.encode16(case: :lower)

      assert {:ok, _path} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "v1.0.0",
                 http_get: http_get,
                 checksum: {:sha256, expected}
               )
    end

    test "a mismatched checksum fails and leaves no partial binary" do
      %{cache: cache, http_get: http_get} = fixture("checksum-bad")

      assert {:error, {:temporal_checksum_mismatch, _details}} =
               Downloader.ensure_executable(:cli,
                 cache_dir: cache,
                 version: "v1.0.0",
                 http_get: http_get,
                 checksum: {:sha256, String.duplicate("0", 64)}
               )

      refute File.exists?(Path.join(cache, "temporal-v1.0.0"))
    end
  end

  describe "concurrent downloads" do
    test "two racing callers produce one download and one intact binary" do
      %{cache: cache, archive: archive} = fixture("race")
      owner = self()

      http_get = fn url ->
        if String.starts_with?(url, "https://temporal.download/") do
          send(owner, :metadata_fetch)
          Process.sleep(60)

          {:ok,
           Jason.encode!(%{
             "archiveUrl" => "https://download.test/archive.tar.gz",
             "fileToExtract" => "temporal"
           })}
        else
          {:ok, archive}
        end
      end

      options = [cache_dir: cache, version: "v1.0.0", http_get: http_get]

      results =
        [
          Task.async(fn -> Downloader.ensure_executable(:cli, options) end),
          Task.async(fn -> Downloader.ensure_executable(:cli, options) end)
        ]
        |> Task.await_many(15_000)

      assert [{:ok, path}, {:ok, path}] = results
      assert File.read!(path) == "#!/bin/sh\necho temporal\n"

      assert_received :metadata_fetch
      refute_received :metadata_fetch
    end
  end

  describe "check_available/2" do
    test "is :ok when every executable is obtainable" do
      cache =
        Path.join(System.tmp_dir!(), "temporal-available-#{System.unique_integer([:positive])}")

      File.mkdir_p!(cache)
      on_exit(fn -> File.rm_rf(cache) end)

      File.write!(Path.join(cache, "temporal-pinned"), "cached")
      File.write!(Path.join(cache, "temporal-test-server-pinned"), "cached")

      assert :ok =
               Downloader.check_available([:cli, :test_server],
                 cache_dir: cache,
                 version: "pinned"
               )
    end

    test "reports which executable failed and why" do
      cache =
        Path.join(System.tmp_dir!(), "temporal-unavailable-#{System.unique_integer([:positive])}")

      on_exit(fn -> File.rm_rf(cache) end)

      assert {:error, {:cli, {:temporal_download_failed, {:error, :offline}}}} =
               Downloader.check_available([:cli],
                 cache_dir: cache,
                 version: "offline",
                 force_download: true,
                 http_get: fn _ -> {:error, :offline} end
               )
    end

    test "halts on the first failure rather than trying every kind" do
      cache =
        Path.join(System.tmp_dir!(), "temporal-halt-#{System.unique_integer([:positive])}")

      on_exit(fn -> File.rm_rf(cache) end)

      owner = self()

      http_get = fn url ->
        send(owner, {:attempted, url})
        {:error, :offline}
      end

      assert {:error, {:cli, _reason}} =
               Downloader.check_available([:cli, :test_server],
                 cache_dir: cache,
                 version: "halt",
                 force_download: true,
                 http_get: http_get
               )

      assert_receive {:attempted, url}
      assert url =~ "/cli/halt?"
      refute_receive {:attempted, _}, 50
    end
  end

  test "reuses cached CLI and test-server executables" do
    cache =
      Path.join(System.tmp_dir!(), "temporal-downloader-#{System.unique_integer([:positive])}")

    File.mkdir_p!(cache)
    on_exit(fn -> File.rm_rf(cache) end)

    cli = Path.join(cache, "temporal-test-version")
    test_server = Path.join(cache, "temporal-test-server-test-version")
    File.write!(cli, "cached")
    File.write!(test_server, "cached")

    assert {:ok, ^cli} =
             Downloader.ensure_executable(:cli, cache_dir: cache, version: "test-version")

    assert {:ok, ^test_server} =
             Downloader.ensure_executable(:test_server,
               cache_dir: cache,
               version: "test-version"
             )
  end
end
