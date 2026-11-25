defmodule TemporalTest.MixProject do
  use Mix.Project

  @version "0.2.0"

  def project do
    [
      app: :temporal_test,
      version: @version,
      elixir: "~> 1.17",
      deps: deps(),
      publish: false,
      test_paths: ["test"]
    ]
  end

  def application, do: [extra_applications: [:logger]]

  defp deps do
    [
      {:temporal, "~> 0.2.0", in_umbrella: true},
      {:temporal_testing, "~> 0.2.0", in_umbrella: true}
    ]
  end
end
