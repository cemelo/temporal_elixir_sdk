defmodule TemporalCommon.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      app: :temporal_common,
      version: @version,
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      deps: deps(),
      description: "Shared data converters, failures, interceptors and utilities",
      package: package(),
      source_url: @source_url,
      docs: docs()
    ]
  end

  def application, do: [extra_applications: [:logger, :crypto]]

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_env), do: ["lib"]

  defp deps do
    [
      {:temporal_proto, "~> 0.1.0", in_umbrella: true},
      {:jason, "~> 1.4"},
      {:telemetry, "~> 1.3"}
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
