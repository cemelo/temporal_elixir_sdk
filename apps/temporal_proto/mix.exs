defmodule TemporalProto.MixProject do
  use Mix.Project

  @version "0.2.1"
  @source_url "https://github.com/cemelo/temporal_elixir_sdk"

  def project do
    [
      app: :temporal_proto,
      version: @version,
      elixir: "~> 1.17",
      deps: deps(),
      description: "Temporal server and Cloud API protobuf types for the native Elixir SDK",
      package: package(),
      source_url: @source_url,
      docs: docs()
    ]
  end

  def application, do: [extra_applications: [:logger]]

  defp deps do
    [
      {:protobuf, "~> 0.17"},
      {:grpc, "~> 1.0"}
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
