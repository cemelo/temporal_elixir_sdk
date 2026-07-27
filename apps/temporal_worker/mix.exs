defmodule TemporalWorker.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      app: :temporal_worker,
      version: @version,
      elixir: "~> 1.17",
      deps: deps(),
      description: "OTP-native Temporal workflow, activity and Nexus workers",
      package: package(),
      source_url: @source_url,
      docs: docs()
    ]
  end

  def application do
    [extra_applications: [:logger], mod: {Temporal.Worker.Application, []}]
  end

  defp deps do
    [
      {:temporal_activity, "~> 0.1.0", in_umbrella: true},
      {:temporal_client, "~> 0.1.0", in_umbrella: true},
      {:temporal_common, "~> 0.1.0", in_umbrella: true},
      {:temporal_nexus, "~> 0.1.0", in_umbrella: true},
      {:temporal_proto, "~> 0.1.0", in_umbrella: true},
      {:temporal_workflow, "~> 0.1.0", in_umbrella: true}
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
