# Temporal Proto

Temporal API protobuf types for the native Temporal Elixir SDK, covering both the server API
(`Temporal.Api.*`) and the Cloud Operations API (`Temporal.Api.Cloud.*`).

The modules under `lib/temporal/` are generated and checked in. To regenerate them against a
newer Temporal API, bump the two tags at the top of `scripts/gen_protos.sh` and run it from the
nix devshell:

```console
$ ./scripts/gen_protos.sh
```

## Installation

```elixir
{:temporal_proto, "~> 0.1.0"}
```

Most applications can install the aggregate `temporal` package instead.

Source: <https://github.com/cemelo/temporal_elixir_sdk>
