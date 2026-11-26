defmodule TemporalElixirSdk.MixProject do
  use Mix.Project

  @version "0.2.1"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      apps_path: "apps",
      version: @version,
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      name: "Temporal Elixir SDK",
      source_url: @source_url,
      docs: [
        main: "readme",
        extras: [
          "README.md",
          "docs/architecture.md",
          "docs/capabilities.md",
          "docs/typescript_sdk_comparison.md"
        ]
      ]
    ]
  end

  def cli do
    [
      preferred_envs: [
        check: :test,
        coverage: :test,
        "test.unit": :test,
        "test.integration": :test,
        "test.sandbox": :test,
        "test.ci": :test
      ]
    ]
  end

  defp deps do
    [
      {:ex_doc, "~> 0.38", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false}
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "compile"],
      check: ["format --check-formatted", "compile --warnings-as-errors", "test"],
      coverage: ["run scripts/coverage.exs"],
      # `mix test` runs unit *and* integration tests. These narrow it:
      #   test.unit        — fast inner loop, no server download
      #   test.integration — only the end-to-end tests
      #   test.sandbox     — only the Docker-backed tests (opt-in, needs Docker)
      #   test.ci          — everything except sandbox, failing if integration could not run
      "test.unit": ["test --exclude integration --exclude sandbox"],
      "test.integration": ["test --only integration"],
      "test.sandbox": ["test --only sandbox"],
      "test.ci": ["run scripts/require_integration.exs", "test"]
    ]
  end
end
