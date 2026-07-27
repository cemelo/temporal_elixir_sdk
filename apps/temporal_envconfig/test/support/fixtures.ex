defmodule Temporal.EnvConfig.Fixtures do
  @moduledoc false

  @dir Path.expand("../fixtures", __DIR__)

  def dir, do: @dir
  def path(name), do: Path.join(@dir, name)
  def cert_path(name), do: Path.join([@dir, "certs", name])
  def read(name), do: File.read!(path(name))
  def read_cert(name), do: File.read!(cert_path(name))

  def source(name), do: {:path, path(name)}

  @doc "A unique, self-cleaning scratch directory. Unique per call, so tests stay `async: true`."
  def tmp_dir(context) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "temporal-envconfig-#{context}-#{System.unique_integer([:positive])}"
      )

    File.mkdir_p!(dir)
    ExUnit.Callbacks.on_exit(fn -> File.rm_rf(dir) end)
    dir
  end

  @doc "Writes `contents` to `path` under `dir`, creating intermediate directories."
  def write!(dir, path, contents) do
    full = Path.join(dir, path)
    full |> Path.dirname() |> File.mkdir_p!()
    File.write!(full, contents)
    full
  end
end
