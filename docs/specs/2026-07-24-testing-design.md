# Testing Framework — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/testing`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Testing framework" (5 gaps, 1 rated High) + top-gap #8
**Build order:** TE-1 should land **before** the other eight specs' integration tests are written,
since it is what makes them run at all.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| TE-1 | Integration coverage is opt-in and silently skipped by default | High | No |
| TE-2 | Replay testing lives in the wrong app and is unwrapped | Medium | No |
| TE-3 | Mock cancellation lacks a structured cause taxonomy | Medium | **Yes** (reason term becomes a struct) |
| TE-4 | No Workflow-assertion-to-failure interceptor | Medium | No |
| TE-5 | Ephemeral-server cache has no TTL or version pinning | Medium | No |

## TE-1 — Integration tests that actually run

### Current state

```elixir
# apps/temporal_test/test/test_helper.exs
unless System.get_env("TEMPORAL_INTEGRATION") == "1" do
  ExUnit.configure(exclude: [:integration, :sandbox])
end
```

All 22 tests exercising `TestWorkflowEnvironment` end to end are tagged `:integration` or `:sandbox`
and excluded from a plain `mix test`. Only 14 lower-level unit tests run by default. `mix.exs:52-53`
provides `test.integration` and `test.sandbox` aliases, but nothing runs them unless someone
remembers to.

The comparison calls this "the sharpest default-run asymmetry found across the whole comparison" —
TS's `packages/test` globs unconditionally include the equivalent tests, so every `npm test`
downloads and starts a real time-skipping server.

The consequence is not abstract: **the SDK's own test-environment tooling is validated by tests that
do not run**, and every integration test the other eight specs call for would inherit the same fate.

### Design

Split the two tags, because they are not the same thing and conflating them is what makes the
all-or-nothing exclusion feel necessary:

* **`:integration`** — needs the ephemeral time-skipping server, which
  `Temporal.Testing.Downloader` fetches automatically. No external setup. **Runs by default.**
* **`:sandbox`** — needs Docker (`create_sandbox/1`). **Stays excluded by default**; Docker is a
  real environmental prerequisite that not every contributor or CI job has.

So the default `mix test` becomes: unit tests + ephemeral-server integration tests. `:sandbox` keeps
its opt-in alias.

**Graceful degradation.** If the ephemeral server cannot be downloaded or started — offline, blocked
egress — integration tests **skip with an explicit message**, they do not fail and do not silently
pass. Detect once in `test_helper.exs` and configure the exclusion dynamically:

```elixir
case Temporal.Testing.Downloader.available?() do
  :ok -> :ok
  {:error, reason} ->
    IO.warn("Skipping integration tests: #{inspect(reason)}")
    ExUnit.configure(exclude: [:integration])
end
```

The distinction that matters: a *reported* skip with a reason, versus today's silent exclusion.
`TEMPORAL_INTEGRATION=0` remains available to force the old behavior for a fast inner loop.

**CI.** A job that asserts integration tests actually ran — the skip path must not become the
permanent state. Assert on a non-zero integration test count, not just a green exit code.

### Test plan

* Default `mix test` executes the previously-excluded 22.
* Offline simulation produces a warned skip, not a failure and not a silent pass.
* `:sandbox` tests remain excluded by default and run under `mix test.sandbox`.
* CI check fails if the integration count is zero.

## TE-2 — Replay testing in the testing package

### Current state

`Temporal.Worker.Replayer` lives in `apps/temporal_worker`, is not documented in
`apps/temporal_testing`, and is not wrapped there. It is a user-facing *testing* tool sitting in the
runtime app — a user writing replay tests has no reason to look for it where it is.

Its capability is not the problem. The comparison rates it **richer than TS's replay API**: it does
field-by-field diffing of terminal commands and reports exactly which attribute mismatched, versus
TS's generic `DeterminismViolationError`.

### Design

Keep the implementation in `temporal_worker` — it depends on the Workflow executor and moving it
would invert the dependency. Add `Temporal.Testing.Replayer` as the documented public entry point,
delegating to it, with the ergonomics a test author wants:

```elixir
Temporal.Testing.Replayer.replay_history(MyWorkflow, history)
Temporal.Testing.Replayer.replay_file(MyWorkflow, "test/fixtures/history.json")
Temporal.Testing.Replayer.replay_stream(MyWorkflow, histories)   # halts on first mismatch
```

`replay_stream/2` pairs with `Workflow.stream_histories/3` from `client-design.md` CL-2, which is
the bulk-replay workflow: pull every execution matching a query from a live namespace and replay
them all against new code before deploying it. That combination is the highest-value replay-testing
story either SDK offers, and neither currently documents it.

Add an ExUnit helper:

```elixir
import Temporal.Testing.Replayer
assert_replays(MyWorkflow, history)
```

failing with the Replayer's field-level diff rather than a bare boolean — which is the whole point of
the richer diffing already implemented.

### Test plan

* Each entry point replays a good history and fails a diverged one.
* Failure message includes the field-level diff.
* `replay_stream/2` halts on first mismatch and reports which history failed.
* `assert_replays/2` integrates with ExUnit failure formatting.

## TE-3 — Structured mock cancellation causes

### Current state

`MockActivityEnvironment.cancel/2` carries an opaque reason term. TS has a six-way
`ActivityCancellationDetails` taxonomy.

### Design

Accept the same `%Temporal.Activity.CancellationDetails{}` struct defined in `activity-design.md`
AC-3, so the mock environment and the real Activity path share one taxonomy. A test that asserts on
`:worker_shutdown` in the mock is then asserting on the same value production emits.

```elixir
MockActivityEnvironment.cancel(env, :worker_shutdown)
MockActivityEnvironment.cancel(env, reason: :paused, message: "paused by operator")
```

A bare atom is expanded to the struct. This is the only sensible shape — a mock with its own
parallel reason vocabulary would let tests pass against values production never produces.

Preserve `reset/1`, which TS has no equivalent of and which the comparison identifies as an
Elixir-only strength (TS's reuse accumulates cancellation state).

### Test plan

* Each of the six reasons round-trips to `Context.cancellation_details/0` inside the mock.
* Bare atom and keyword forms both work.
* `reset/1` clears cancellation state.

## TE-4 — Assertion errors as Application failures

### Current state

An `ExUnit.AssertionError` raised inside a Workflow under test is converted to a generic failure and
— worse — is **retried**, because nothing marks it non-retryable. A failing assertion inside a
Workflow therefore hangs the test until timeout instead of failing it, with the real assertion
message buried. TS converts `assert.AssertionError` into a clean, non-retryable `ApplicationFailure`.

### Design

`Temporal.Testing.AssertionInterceptor`, installed by default by `TestWorkflowEnvironment`:
catches `ExUnit.AssertionError` from Workflow and Activity execution and re-raises it as a
non-retryable `Temporal.Failure.ApplicationError` with `type: "AssertionError"`, preserving the
formatted assertion message.

The non-retryable flag is the load-bearing part. Preserving the message is what makes the test
output readable.

Add `Temporal.Testing.assertion_error?/1` so a test can assert that a Workflow failed *because of*
an assertion rather than for another reason.

### Test plan

* A failing assertion in a Workflow fails the test promptly rather than retrying to timeout.
* The original assertion message survives to the test output.
* Same for an Activity.
* Non-assertion errors are unaffected and still retry.

## TE-5 — Ephemeral server cache TTL and version pinning

### Current state

`Temporal.Testing.Downloader` caches a binary forever until the cache directory is cleared by hand.
TS has cache expiry plus version pinning through environment variables.

### Design

* **Version pinning** — `TEMPORAL_TEST_SERVER_VERSION` and `TEMPORAL_CLI_VERSION`, defaulting to a
  version constant checked into the repo rather than "latest". A test suite whose server version
  drifts underneath it is a genuinely miserable failure to debug; pinning by default is the correct
  posture and is what makes CI reproducible.
* **Cache TTL** — default 7 days for a `latest` resolution, infinite for a pinned version. A pinned
  version is immutable, so re-downloading it is pure waste; only an unpinned resolution can go
  stale.
* **Checksum verification** on download, failing loudly on mismatch. This runs on developer machines
  and in CI and fetches an executable over the network — verifying it is not optional.
* **Concurrent-download safety** — a lock file, so parallel `mix test` runs across umbrella apps do
  not race to write the same binary. This is a real failure mode in umbrella projects and this
  repository is one.

### Test plan

* Pinned version is honored and never re-downloaded.
* Unpinned cache expires after TTL and refreshes.
* Checksum mismatch fails with a clear error and does not leave a partial binary.
* Concurrent downloads produce one binary and no corruption.

## Cross-cutting: the test-posture question

The recurring pattern across all nine specs is that this SDK's suite is fast, deterministic, and
almost entirely unit-level, mocking the RPC boundary, while TS leans on integration tests against a
real or time-skipping server. That makes this suite cheaper to run — a genuine advantage worth
keeping — but it means several features have **never been verified against a live server in either
SDK's test tree**:

* Worker Deployment/Versioning routing (`worker-design.md` WK-2)
* Batch operations
* Operator search-attributes and Nexus-endpoint CRUD
* Cloud resource operations
* Workflow pause / reset / delete / update-options

TE-1 is the enabler for closing these. The recommended posture, applied across the other specs:

* **Unit tests stay the default** for anything deterministic — this is the strength, not a
  deficiency.
* **Add an integration test only where the failure mode is invisible to a mock** — real status
  codes, real server-side routing, real credential rejection, real cross-Worker interaction.
* **Never convert an existing unit test to an integration test.** Add alongside.

## Dependencies

```
activity-design.md (AC-3 CancellationDetails)
  └─> TE-3 (shared taxonomy)

client-design.md (CL-2 stream_histories)
  └─> TE-2 (bulk replay)

TE-1 ──> every other spec's integration tests
```

## Out of scope

* Replacing ExUnit.
* Removing the Docker sandbox environment (`create_sandbox/1`), which has no TS counterpart and is
  worth keeping.
