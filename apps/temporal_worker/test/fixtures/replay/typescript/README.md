# TypeScript-generated replay fixtures

These Event Histories were produced by running real `@temporalio/worker` Workflows against a
Temporal dev server, then re-encoding each `History` through protobuf so the fixture carries
exactly what the TypeScript SDK writes to the wire.

They exist to check the Elixir Workflow Runtime against *another SDK's* history rather than only
against histories this SDK produced itself.

## Regenerating

```sh
cd generator
npm install
npx tsc
FIXTURE_DIR=.. TEMPORAL_ADDRESS=127.0.0.1:7233 node lib/generate.js
```

A Temporal dev server must be listening on `TEMPORAL_ADDRESS`. The generator writes one `.json`
per case; `.bin` and `.result.json` files it also produces are not checked in.

## What the fixtures pin

| Fixture | Covers |
| --- | --- |
| `activity.json` | one Activity, one result |
| `two_activities.json` | two Activities in sequence, command ordering across Workflow Tasks |
| `timer.json` | a durable timer forcing a second Workflow Task |
| `retry.json` | an Activity the server retried to attempt 3 |
| `signal_query.json` | a Signal delivered mid-execution plus a Query handler |
| `payloads.json` | every JSON type, for bidirectional payload interoperability |

## Divergences these fixtures made visible

* **Operation IDs.** TypeScript numbers Activities and timers from `1`; Elixir generates
  `activity-1` and `timer-1`. IDs are part of command identity, so replaying another SDK's history
  requires passing `:id`.
* **`use_workflow_build_id`.** The TypeScript SDK sets it to `true` on scheduled Activities by
  default; Elixir defaults to `false`, matching the parent Erlang SDK. It is an option, so it does
  not affect replay — but it was what first revealed that this SDK was comparing far more than
  `sdk-core` does.
* **Top-level `nil`.** Elixir encodes it as `binary/null`, the same encoding TypeScript uses for
  `undefined`. Nested inside a structure it stays a JSON `null`.
