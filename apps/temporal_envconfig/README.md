# Temporal EnvConfig

Client connection configuration from `temporal.toml` profiles and `TEMPORAL_*` environment
variables, for the native Temporal Elixir SDK. The same file the Temporal CLI and the Go, Python,
Java, .NET, Ruby and TypeScript SDKs read.

Installed separately from the `temporal` facade, mirroring `@temporalio/envconfig`: applications
that assemble their connection options in code should not carry a TOML parser.

## Installation

```elixir
{:temporal_envconfig, "~> 0.1.0"}
```

## Usage

```elixir
{:ok, options} = Temporal.EnvConfig.connect_options()
{:ok, client} = Temporal.Client.connect(options)
```

or, as a plugin:

```elixir
Temporal.Client.connect(plugins: [{Temporal.EnvConfig.Plugin, profile: "prod"}])
```

See `Temporal.EnvConfig` for the file locations, the full TOML-key and environment-variable
mapping, and the four places this deliberately does not reproduce the TypeScript SDK's behaviour.

Source: <https://github.com/cemelo/temporal_elixir_sdk>
