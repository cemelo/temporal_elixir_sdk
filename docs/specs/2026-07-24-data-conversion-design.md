# Data Conversion, Proto & Core Runtime — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/common` + `sdk-core` semantics
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Data conversion, proto & core runtime" (5 gaps, 3 rated High)
**Build order:** **First.** WS-2 (`SerializationContext`) is a breaking change to `Temporal.Common.PayloadCodec`
that `client-design.md` and `activity-design.md` both depend on. Nothing else should land before it.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| DC-1 | Failure `message`/`stack_trace` never encrypted (`encodedAttributes` unimplemented) | High | No |
| DC-2 | `PayloadCodec` has no `SerializationContext` | High | **Yes** |
| DC-3 | Memo fields bypass the codec chain | High | No |
| DC-4 | `RetryPolicy` has no validation and no tests | Medium | **Yes** (rejects previously-accepted input) |
| DC-5 | No protobuf payload converter | Medium | No |

## DC-1 — Encoded failure attributes

### Current state

`Temporal.Common.FailureConverter.to_failure/3`
(`apps/temporal_common/lib/temporal/common/failure/converter.ex:11`) writes `message` and
`stack_trace` as plain struct fields on `Temporal.Api.Failure.V1.Failure`. `from_failure/2`
(`:128`) reads them back directly. The codec chain is applied to `details` payloads but never to
these two fields, so a configured encryption codec leaves both in plaintext on the wire.

This is also a cross-SDK interop gap in both directions: TS, Go, Java, and Python all understand
`encoded_attributes`, so a failure this SDK writes is readable by them when it should not be, and a
failure they write arrives here with an empty `message` and the real content stranded inside an
`encoded_attributes` payload this SDK ignores.

### Design

Mirror `sdk-core`'s `encoded_attributes` contract exactly.

**Encoding** (`to_failure/3`), applied once at the outermost conversion and recursively to every
`cause`:

1. Build the `Failure` struct as today.
2. If the converter has a non-empty codec chain, JSON-encode
   `%{"message" => message, "stack_trace" => stack_trace}` into a single `Payload`, run it through
   the codec chain, and assign it to `failure.encoded_attributes`.
3. Overwrite `failure.message` with the constant `"Encoded failure"` and `failure.stack_trace`
   with `""`.

The literal `"Encoded failure"` is required — it is what other SDKs match on. Do not substitute a
more descriptive string.

**Decoding** (`from_failure/2`), before any other field is read:

1. If `failure.encoded_attributes` is present, run it back through the codec chain in reverse and
   JSON-decode it.
2. Take `message` and `stack_trace` from the decoded map; fall back to the struct fields if the key
   is missing.
3. If decoding fails, do **not** raise. Keep the placeholder message and attach
   `{:encoded_attributes_error, reason}` to the resulting error struct's metadata. A codec that
   cannot decrypt a historical failure must not make the Workflow Task unreplayable.

Recursion through `cause` chains must apply the same treatment at every level. The existing
recursive-codec test is the model to extend.

### Public API

No new public functions. `FailureConverter.to_failure/3` and `from_failure/2` keep their
signatures; the codec chain reaches them through the converter argument as it does now.

### Test plan

* Round-trip with a codec: `message`/`stack_trace` absent from the serialized `Failure`, restored
  after `from_failure/2`.
* Round-trip without a codec: `encoded_attributes` is `nil`, fields stay plain (no behavior change
  for the default configuration).
* Nested `cause` chain three deep, every level encoded and restored.
* Fixture test: a `Failure` produced by the TS SDK with `encoded_attributes` set decodes correctly
  here. Add to the existing `typescript_interop_test.exs` fixture set.
* Decode failure (wrong key) degrades to placeholder + metadata, does not raise.

## DC-2 — SerializationContext on PayloadCodec

### Current state

```elixir
# apps/temporal_common/lib/temporal/common/payload_codec.ex:11
@callback encode([Payload.t()]) :: {:ok, [Payload.t()]} | {:error, term()}
@callback decode([Payload.t()]) :: {:ok, [Payload.t()]} | {:error, term()}
```

`PayloadCodec.encode/2` and `decode/2` fold the codec list with no context argument. A codec cannot
know which namespace, Workflow, or Activity a payload belongs to, which blocks the standard
multi-tenant pattern of selecting an encryption key per namespace — a first-class TS use case.

### Design

**Breaking change** (approved: pre-1.0, replace rather than parallel-callback).

Introduce `Temporal.Common.SerializationContext`:

```elixir
defmodule Temporal.Common.SerializationContext do
  defstruct [:namespace, :workflow_id, :workflow_type, :run_id,
             :activity_id, :activity_type, :task_queue]
end
```

Widen both callbacks to arity 2:

```elixir
@callback encode([Payload.t()], SerializationContext.t()) :: {:ok, [Payload.t()]} | {:error, term()}
@callback decode([Payload.t()], SerializationContext.t()) :: {:ok, [Payload.t()]} | {:error, term()}
```

The dispatcher `PayloadCodec.encode/3`/`decode/3` threads the context through the fold. Every call
site must supply a context; where a call site genuinely has no context (a bare
`Temporal.Common.Payloads` call in a test), pass `%SerializationContext{}` with all fields `nil`
rather than making the argument optional. An always-present struct with nil fields is easier for
codec authors to pattern-match than an argument that may or may not arrive.

Context population by call site:

| Call site | Populated fields |
|---|---|
| Client RPCs | `namespace`, `workflow_id`, `run_id`, `workflow_type`, `task_queue` where the request carries them |
| Workflow Task execution | all Workflow fields from `Temporal.Workflow.Context` |
| Activity execution | Workflow fields + `activity_id`, `activity_type` |
| Nexus | `namespace`, `task_queue` |

Note the deliberate asymmetry with `Temporal.Common.ConversionContext` (which already exists for
data converters). Do not merge them — the two run at different layers and TS keeps them distinct.

### Compatibility

Any existing custom codec breaks at compile time with an undefined-callback warning and at runtime
with `UndefinedFunctionError`. This is the intended, loud failure. `Temporal.Common.PayloadCodec.Zlib`
is the only in-tree implementation and is updated as part of this work. Document the migration in
the changelog as: add a second parameter, ignore it if unused.

### Test plan

* Codec receives the correct context at each of the four call-site categories above.
* Per-namespace key selection works end to end: two namespaces, two keys, cross-decode fails.
* Codec ordering under context (encode order vs. reverse decode order) is preserved — this is the
  `test-custom-payload-codec.ts` equivalent the comparison notes is missing entirely.
* `Zlib` codec round-trips under the new arity.

## DC-3 — Memo through the codec chain

### Current state

```elixir
# apps/temporal_common/lib/temporal/common/payloads.ex:13
def memo(values, converter \\ Temporal.Common.DataConverter.ErlangTerm) do
  %Memo{fields: DataConverter.encode_map(converter, Map.new(values))}
end
```

`encode_map/2` is the data-converter layer. The codec chain sits above it and is never invoked, so
an encryption codec silently fails to protect Memo — the failure mode is silent, which is the worst
kind for an encryption feature.

### Design

Route `memo/2` through the full chain: data converter, then codec, with the serialization context
from DC-2. Add the symmetric `decode_memo/2`.

**Header stays plaintext.** `Payloads.header/2` (`:17`) must *not* be changed. TS deliberately
excludes Header from codec encoding because Header carries trace context and interceptor metadata
that infrastructure needs to read without codec keys. Encoding it would break OTel propagation.
Add a comment at `header/2` recording this so the asymmetry is not "fixed" later by mistake.

### Test plan

* Memo written with an encryption codec is unreadable in the raw proto and readable after decode.
* Header written with the same codec is readable in the raw proto (the asymmetry is asserted, not
  incidental).
* Memo round-trip through `upsert_memo` in a Workflow, verified at the command level.

## DC-4 — RetryPolicy validation

### Current state

`Temporal.Common.RetryPolicy.to_proto/1` forwards every value to the server unvalidated. Zero
dedicated tests. TS's `compileRetryPolicy` throws on non-positive backoff coefficients, zero
intervals, and inverted min/max intervals.

### Design

Add `validate!/1`, called from `to_proto/1` before construction. Rules, matching TS:

| Condition | Error |
|---|---|
| `backoff_coefficient < 1.0` | `ArgumentError` — "backoff_coefficient must be >= 1.0" |
| `initial_interval` <= 0 | `ArgumentError` — "initial_interval must be positive" |
| `maximum_interval` <= 0 when set | `ArgumentError` — "maximum_interval must be positive" |
| `maximum_interval < initial_interval` | `ArgumentError` — "maximum_interval must be >= initial_interval" |
| `maximum_attempts < 0` | `ArgumentError` — "maximum_attempts must be >= 0" |

`maximum_attempts: 0` stays legal — it means unlimited, and that is load-bearing.

Raise rather than return `{:error, _}`: `to_proto/1` is called deep inside option construction
where a tuple return would be threaded through a dozen call sites, and a malformed retry policy is
a programming error, not a runtime condition.

### Compatibility

Breaking for anyone currently passing a malformed policy — but such a policy is already rejected by
the server or silently misbehaves, so the change converts a remote failure into a local one.

### Test plan

Eight cases mirroring TS's suite: one per rule above, plus a valid policy and the
`maximum_attempts: 0` case. This module currently has no test file; create one.

## DC-5 — Protobuf payload converter

### Current state

Default converters are `ErlangTerm` (BEAM-only, ETF) and `JSON`. There is no path for a Workflow in
this SDK to exchange a protobuf message with a Workflow or Activity in another SDK.

### Design

Add `Temporal.Common.DataConverter.Protobuf`, handling both encodings other SDKs emit:

* `binary/protobuf` — raw `Message.encode/1` output, `messageType` metadata carrying the fully
  qualified proto name.
* `json/protobuf` — protobuf-JSON, same metadata key.

Decoding resolves `messageType` to a module through a configurable registry rather than by deriving
a module name from the string. Deriving invites remote-controlled atom creation from a wire value;
the registry is an explicit allowlist:

```elixir
config :temporal_common, protobuf_types: %{
  "myapp.v1.OrderRequest" => MyApp.V1.OrderRequest
}
```

An unregistered `messageType` returns `{:error, {:unknown_protobuf_type, name}}` — it does not fall
through to another converter, because a silent fallback would hand Workflow code the wrong shape.

Not added to the default converter chain. Opt in explicitly; ordering matters and the default chain
should not change behavior for existing users.

### Test plan

* Round-trip both encodings.
* Cross-SDK fixture: a payload captured from the TS SDK's protobuf converter decodes here.
* Unregistered type returns the error tuple and does not create an atom (assert via
  `:erlang.system_info(:atom_count)` delta, or by asserting the error rather than a decode).

## Dependencies

```
DC-2 (SerializationContext)
  ├─> DC-1  (codec chain needs context at the failure layer)
  ├─> DC-3  (memo encoding needs context)
  ├─> client-design.md   WS "codec context at RPC boundary"
  └─> activity-design.md WS "codec context in Activity execution"

DC-4, DC-5 are independent and can land in any order.
```

## Out of scope

* Replacing `ErlangTerm` as the default converter. It is a documented Elixir-only strength and the
  migration path to JSON already exists.
* Merging `ConversionContext` and `SerializationContext`.
