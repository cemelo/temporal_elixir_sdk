defmodule TemporalCloud.MixProject do
  use Mix.Project

  @version "0.2.0"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      app: :temporal_cloud,
      version: @version,
      elixir: "~> 1.17",
      deps: deps(),
      description: "Temporal Cloud operations client",
      package: package(),
      source_url: @source_url,
      docs: docs()
    ]
  end

  def application, do: [extra_applications: [:logger, :ssl]]

  defp deps do
    [
      {:temporal_common, "~> 0.2.0", in_umbrella: true},
      {:temporal_proto, "~> 0.2.0", in_umbrella: true},
      {:grpc, "~> 1.0"},
      {:gun, "~> 2.4"},
      {:castore, "~> 1.0"}
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url},
      files: ["lib", "mix.exs", "README.md"]
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md"],
      source_url: @source_url,
      source_ref: "v#{@version}"
    ]
  end
end
