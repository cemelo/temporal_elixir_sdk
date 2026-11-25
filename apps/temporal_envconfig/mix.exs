defmodule TemporalEnvconfig.MixProject do
  use Mix.Project

  @version "0.2.0"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      app: :temporal_envconfig,
      version: @version,
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      deps: deps(),
      description: "Temporal client configuration from TOML profiles and TEMPORAL_* env vars",
      package: package(),
      source_url: @source_url,
      docs: docs()
    ]
  end

  def application, do: [extra_applications: [:logger]]

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_env), do: ["lib"]

  defp deps do
    [
      {:temporal_common, "~> 0.2.0", in_umbrella: true},
      {:temporal_client, "~> 0.2.0", in_umbrella: true},
      {:toml, "~> 0.7"}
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
