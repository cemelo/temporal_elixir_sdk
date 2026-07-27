# Data Conversion Parity Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the five data-conversion parity gaps in `docs/specs/2026-07-24-data-conversion-design.md`, starting with the `SerializationContext` change that gates the client and activity specs.

**Architecture:** A new `Temporal.Common.SerializationContext` struct is threaded through the payload-codec chain, widening `PayloadCodec`'s callbacks from arity 1 to arity 2. The three existing codec call sites (`ConversionContext`, `Temporal.Client.Connection`, `Temporal.Workflow.Codec`) each gain a `:serialization_context` field they pass down. With context available, failure `message`/`stack_trace` move behind `encoded_attributes` and Memo fields route through the codec chain. Two independent items — retry-policy validation and a protobuf converter — follow.

**Tech Stack:** Elixir umbrella, ExUnit, `protobuf` (Elixir), `jason`.

## Global Constraints

- **Target semantics are `sdk-core`/TypeScript**, not the Erlang SDK. Where a wire format is involved, match what other SDKs emit and parse.
- **Breaking changes are permitted** (pre-1.0). Prefer replacing a signature over maintaining a parallel one.
- **Baseline is 465 tests, 0 failures.** Every task ends green. If a task's change breaks an unrelated test, fix it within that task — do not defer.
- **Never attach payload contents to logs, spans, or error messages.** Payload bodies are exactly what codecs exist to protect.
- **The `ErlangTerm` data converter stays the default.** Nothing in this plan changes the default converter chain.
- Run a single test file from the umbrella root as `mix test apps/temporal_common/test/<file>_test.exs`.
- Commit after every task with the message given in that task's final step.

## Spec coverage

| Spec gap | Tasks |
|---|---|
| DC-1 Encoded failure attributes | 6 |
| DC-2 SerializationContext on PayloadCodec | 1, 2, 3, 4 |
| DC-3 Memo through the codec chain | 5 |
| DC-4 RetryPolicy validation | 7 |
| DC-5 Protobuf payload converter | 8 |

## File Structure

**Create:**
- `apps/temporal_common/lib/temporal/common/serialization_context.ex` — the context struct. One responsibility: carry addressing metadata to codecs.
- `apps/temporal_common/lib/temporal/common/data_converter/protobuf.ex` — protobuf payload converter.
- `apps/temporal_common/test/serialization_context_test.exs`
- `apps/temporal_common/test/payload_codec_test.exs`
- `apps/temporal_common/test/retry_policy_test.exs`
- `apps/temporal_common/test/protobuf_converter_test.exs`
- `apps/temporal_common/test/support/recording_codec.ex` — test codec that records the contexts it was called with. Shared by tasks 2–5.

**Modify:**
- `apps/temporal_common/lib/temporal/common/payload_codec.ex` — callbacks to arity 2.
- `apps/temporal_common/lib/temporal/common/payload_codec/zlib.ex` — match new arity.
- `apps/temporal_common/lib/temporal/common/conversion_context.ex` — carry and forward context.
- `apps/temporal_common/lib/temporal/common/payloads.ex:13` — Memo through the codec chain.
- `apps/temporal_common/lib/temporal/common/failure/converter.ex:214` — encoded attributes.
- `apps/temporal_common/lib/temporal/common/retry_policy.ex` — validation.
- `apps/temporal_client/lib/temporal/client/connection.ex:96-113` — context field + forwarding.
- `apps/temporal_workflow/lib/temporal/workflow/codec.ex:17-32` — context field + forwarding.

---

### Task 1: SerializationContext struct

**Files:**
- Create: `apps/temporal_common/lib/temporal/common/serialization_context.ex`
- Test: `apps/temporal_common/test/serialization_context_test.exs`

**Interfaces:**
- Consumes: nothing.
- Produces: `%Temporal.Common.SerializationContext{namespace, workflow_id, workflow_type, run_id, activity_id, activity_type, task_queue}`, all fields defaulting to `nil`. `SerializationContext.empty/0` returns a struct with every field `nil`. `SerializationContext.new/1` builds one from a keyword list or map, ignoring unknown keys.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_common/test/serialization_context_test.exs
defmodule Temporal.Common.SerializationContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.SerializationContext

  test "empty/0 has every field nil" do
    context = SerializationContext.empty()

    assert context.namespace == nil
    assert context.workflow_id == nil
    assert context.workflow_type == nil
    assert context.run_id == nil
    assert context.activity_id == nil
    assert context.activity_type == nil
    assert context.task_queue == nil
  end

  test "new/1 builds from a keyword list" do
    context = SerializationContext.new(namespace: "ns", workflow_id: "wf-1")

    assert context.namespace == "ns"
    assert context.workflow_id == "wf-1"
    assert context.run_id == nil
  end

  test "new/1 builds from a map and ignores unknown keys" do
    context = SerializationContext.new(%{namespace: "ns", nonsense: "x"})

    assert context.namespace == "ns"
    refute Map.has_key?(context, :nonsense)
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/serialization_context_test.exs`
Expected: FAIL — `Temporal.Common.SerializationContext.empty/0 is undefined (module Temporal.Common.SerializationContext is not available)`

- [ ] **Step 3: Write minimal implementation**

```elixir
# apps/temporal_common/lib/temporal/common/serialization_context.ex
defmodule Temporal.Common.SerializationContext do
  @moduledoc """
  Addressing metadata handed to a `Temporal.Common.PayloadCodec`.

  A codec receives this alongside the payloads it is encoding or decoding, so it can select
  behaviour per namespace, Workflow, or Activity — the standard multi-tenant key-selection
  pattern. Fields are populated on a best-effort basis: a call site that genuinely has no
  Workflow context passes `empty/0` rather than omitting the argument, so codec authors can
  always pattern-match a struct.

  Distinct from `Temporal.Common.ConversionContext`, which selects the converter and codec chain
  itself. This one describes *what is being converted*, not *how*.
  """

  defstruct [
    :namespace,
    :workflow_id,
    :workflow_type,
    :run_id,
    :activity_id,
    :activity_type,
    :task_queue
  ]

  @type t :: %__MODULE__{
          namespace: String.t() | nil,
          workflow_id: String.t() | nil,
          workflow_type: String.t() | nil,
          run_id: String.t() | nil,
          activity_id: String.t() | nil,
          activity_type: String.t() | nil,
          task_queue: String.t() | nil
        }

  @fields [
    :namespace,
    :workflow_id,
    :workflow_type,
    :run_id,
    :activity_id,
    :activity_type,
    :task_queue
  ]

  @spec empty() :: t()
  def empty, do: %__MODULE__{}

  @spec new(keyword() | map() | t()) :: t()
  def new(%__MODULE__{} = context), do: context

  def new(fields) do
    fields
    |> Map.new()
    |> Map.take(@fields)
    |> then(&struct(__MODULE__, &1))
  end
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_common/test/serialization_context_test.exs`
Expected: PASS — 3 tests, 0 failures

- [ ] **Step 5: Commit**

```bash
git add apps/temporal_common/lib/temporal/common/serialization_context.ex \
        apps/temporal_common/test/serialization_context_test.exs
git commit -m "feat(common): add SerializationContext for payload codecs"
```

---

### Task 2: PayloadCodec callbacks take a context

**Files:**
- Create: `apps/temporal_common/test/support/recording_codec.ex`
- Create: `apps/temporal_common/test/payload_codec_test.exs`
- Modify: `apps/temporal_common/lib/temporal/common/payload_codec.ex`
- Modify: `apps/temporal_common/lib/temporal/common/payload_codec/zlib.ex`
- Modify: `apps/temporal_common/lib/temporal/common/conversion_context.ex`
- Modify: `apps/temporal_client/lib/temporal/client/connection.ex:96-113`
- Modify: `apps/temporal_workflow/lib/temporal/workflow/codec.ex:17-32`

**Interfaces:**
- Consumes: `SerializationContext.empty/0`, `SerializationContext.new/1` from Task 1.
- Produces: `@callback encode([Payload.t()], SerializationContext.t())` and `@callback decode([Payload.t()], SerializationContext.t())`. Dispatchers become `PayloadCodec.encode(codecs, payloads, context)` and `PayloadCodec.decode(codecs, payloads, context)`, both arity 3, both still returning `{:ok, [Payload.t()]} | {:error, term()}`. `Temporal.Common.Test.RecordingCodec.contexts/0` returns the list of contexts the codec was called with, most recent last; `RecordingCodec.reset/0` clears it.

This is the breaking change. Codec ordering is unchanged: `encode` folds forward, `decode` folds in reverse.

- [ ] **Step 1: Write the recording test codec**

The umbrella app needs `elixirc_paths` to include `test/support` in the test environment. Check `apps/temporal_common/mix.exs` for an `elixirc_paths` entry; if absent, add these two lines to the `project/0` keyword list and the matching private function:

```elixir
# apps/temporal_common/mix.exs — inside project/0
elixirc_paths: elixirc_paths(Mix.env()),

# apps/temporal_common/mix.exs — add as a private function
defp elixirc_paths(:test), do: ["lib", "test/support"]
defp elixirc_paths(_env), do: ["lib"]
```

```elixir
# apps/temporal_common/test/support/recording_codec.ex
defmodule Temporal.Common.Test.RecordingCodec do
  @moduledoc false
  # Test codec that records every SerializationContext it is handed and passes payloads through
  # unchanged, so tests can assert on context propagation without also asserting on bytes.

  @behaviour Temporal.Common.PayloadCodec

  @key {__MODULE__, :contexts}

  def reset, do: Process.put(@key, [])

  def contexts, do: Process.get(@key, []) |> Enum.reverse()

  @impl true
  def encode(payloads, context) do
    record({:encode, context})
    {:ok, payloads}
  end

  @impl true
  def decode(payloads, context) do
    record({:decode, context})
    {:ok, payloads}
  end

  defp record(entry), do: Process.put(@key, [entry | Process.get(@key, [])])
end
```

- [ ] **Step 2: Write the failing test**

```elixir
# apps/temporal_common/test/payload_codec_test.exs
defmodule Temporal.Common.PayloadCodecTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.{PayloadCodec, SerializationContext}
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()
    :ok
  end

  defp payload, do: %Payload{metadata: %{"encoding" => "binary/plain"}, data: "hi"}

  test "encode/3 hands the context to each codec" do
    context = SerializationContext.new(namespace: "ns-1", workflow_id: "wf-1")

    assert {:ok, [_]} = PayloadCodec.encode([RecordingCodec], [payload()], context)
    assert [{:encode, ^context}] = RecordingCodec.contexts()
  end

  test "decode/3 hands the context to each codec" do
    context = SerializationContext.new(namespace: "ns-2")

    assert {:ok, [_]} = PayloadCodec.decode([RecordingCodec], [payload()], context)
    assert [{:decode, ^context}] = RecordingCodec.contexts()
  end

  test "encode folds forward and decode folds in reverse" do
    defmodule TagA do
      @behaviour Temporal.Common.PayloadCodec
      @impl true
      def encode(payloads, _ctx), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "A"})}
      @impl true
      def decode(payloads, _ctx), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "a"})}
    end

    defmodule TagB do
      @behaviour Temporal.Common.PayloadCodec
      @impl true
      def encode(payloads, _ctx), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "B"})}
      @impl true
      def decode(payloads, _ctx), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "b"})}
    end

    context = SerializationContext.empty()

    assert {:ok, [encoded]} = PayloadCodec.encode([TagA, TagB], [payload()], context)
    assert encoded.data == "hiAB"

    assert {:ok, [decoded]} = PayloadCodec.decode([TagA, TagB], [encoded], context)
    assert decoded.data == "hiABba"
  end

  test "an error halts the chain" do
    defmodule Failing do
      @behaviour Temporal.Common.PayloadCodec
      @impl true
      def encode(_payloads, _ctx), do: {:error, :nope}
      @impl true
      def decode(_payloads, _ctx), do: {:error, :nope}
    end

    context = SerializationContext.empty()

    assert {:error, :nope} = PayloadCodec.encode([Failing, RecordingCodec], [payload()], context)
    assert RecordingCodec.contexts() == []
  end
end
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/payload_codec_test.exs`
Expected: FAIL — `PayloadCodec.encode/3 is undefined or private`

- [ ] **Step 4: Widen the behaviour and dispatchers**

```elixir
# apps/temporal_common/lib/temporal/common/payload_codec.ex
defmodule Temporal.Common.PayloadCodec do
  @moduledoc """
  Optional binary transformation applied after payload conversion.

  Codecs are useful for compression and encryption. Unlike a data converter, a codec receives
  already encoded payloads and must preserve enough metadata to reverse the transformation.

  Both callbacks receive a `Temporal.Common.SerializationContext` describing what is being
  converted — namespace, Workflow, Activity — so a codec can select a key or a strategy per
  tenant. The context is always a struct; fields the call site could not determine are `nil`.
  """

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.SerializationContext

  @callback encode([Payload.t()], SerializationContext.t()) ::
              {:ok, [Payload.t()]} | {:error, term()}
  @callback decode([Payload.t()], SerializationContext.t()) ::
              {:ok, [Payload.t()]} | {:error, term()}

  @spec encode([module()], [Payload.t()], SerializationContext.t()) ::
          {:ok, [Payload.t()]} | {:error, term()}
  def encode(codecs, payloads, %SerializationContext{} = context) do
    Enum.reduce_while(codecs, {:ok, payloads}, fn codec, {:ok, current} ->
      case codec.encode(current, context) do
        {:ok, encoded} -> {:cont, {:ok, encoded}}
        error -> {:halt, error}
      end
    end)
  end

  @spec decode([module()], [Payload.t()], SerializationContext.t()) ::
          {:ok, [Payload.t()]} | {:error, term()}
  def decode(codecs, payloads, %SerializationContext{} = context) do
    codecs
    |> Enum.reverse()
    |> Enum.reduce_while({:ok, payloads}, fn codec, {:ok, current} ->
      case codec.decode(current, context) do
        {:ok, decoded} -> {:cont, {:ok, decoded}}
        error -> {:halt, error}
      end
    end)
  end
end
```

- [ ] **Step 5: Update the Zlib codec to the new arity**

In `apps/temporal_common/lib/temporal/common/payload_codec/zlib.ex`, change both function heads only — the bodies are unchanged:

```elixir
  @impl true
  def encode(payloads, _context) do
```

```elixir
  @impl true
  def decode(payloads, _context) do
```

- [ ] **Step 6: Update the three codec call sites**

All three pass `SerializationContext.empty()` for now. Tasks 3 and 4 replace those with real contexts; keeping this step mechanical means the breaking change lands green in one commit.

In `apps/temporal_common/lib/temporal/common/conversion_context.ex`, add `SerializationContext` to the existing alias and change the two codec calls:

```elixir
  alias Temporal.Common.{DataConverter, PayloadCodec, SerializationContext}
```

```elixir
    {:ok, payloads} = PayloadCodec.encode(payload_codecs, payloads, serialization_context(context))
```

```elixir
    {:ok, payloads} = PayloadCodec.decode(payload_codecs, payloads, serialization_context(context))
```

and add this private function at the end of the module, before the final `end`:

```elixir
  defp serialization_context(%{serialization_context: %SerializationContext{} = context}),
    do: context

  defp serialization_context(_context), do: SerializationContext.empty()
```

In `apps/temporal_client/lib/temporal/client/connection.ex`, change the two codec calls:

```elixir
    {:ok, payloads} =
      PayloadCodec.encode(connection.payload_codecs, payloads, serialization_context(connection))
```

```elixir
    {:ok, payloads} =
      PayloadCodec.decode(connection.payload_codecs, payloads, serialization_context(connection))
```

and add a private function at the end of the module, before the final `end`:

```elixir
  defp serialization_context(%__MODULE__{} = connection) do
    Temporal.Common.SerializationContext.new(namespace: connection.namespace)
  end
```

In `apps/temporal_workflow/lib/temporal/workflow/codec.ex`, add the alias and change the two codec calls:

```elixir
  alias Temporal.Common.{DataConverter, PayloadCodec, SerializationContext}
```

```elixir
    {:ok, payloads} = PayloadCodec.encode(codec.payload_codecs, payloads, codec.serialization_context)
```

```elixir
    {:ok, payloads} = PayloadCodec.decode(codec.payload_codecs, payloads, codec.serialization_context)
```

and give the struct the new field, defaulting to an empty context:

```elixir
  defstruct data_converter: Temporal.Common.DataConverter.ErlangTerm,
            payload_codecs: [],
            serialization_context: %SerializationContext{}
```

- [ ] **Step 7: Run the new test file to verify it passes**

Run: `mix test apps/temporal_common/test/payload_codec_test.exs`
Expected: PASS — 4 tests, 0 failures

- [ ] **Step 8: Run the full suite to confirm no regression**

Run: `mix test`
Expected: PASS — 469 tests, 0 failures (465 baseline + 3 from Task 1 + ... confirm the total rose and that failures are 0; if any pre-existing test fails, fix it here rather than deferring)

- [ ] **Step 9: Commit**

```bash
git add apps/temporal_common apps/temporal_client/lib/temporal/client/connection.ex \
        apps/temporal_workflow/lib/temporal/workflow/codec.ex
git commit -m "feat(common)!: pass SerializationContext to payload codecs

BREAKING CHANGE: PayloadCodec encode/1 and decode/1 become encode/2 and
decode/2, taking a Temporal.Common.SerializationContext. Custom codecs must
add a second parameter; ignore it if unused."
```

---

### Task 3: Populate context at the client boundary

**Files:**
- Modify: `apps/temporal_client/lib/temporal/client/connection.ex`
- Test: `apps/temporal_client/test/connection_codec_context_test.exs` (create)

**Interfaces:**
- Consumes: `PayloadCodec.encode/3`, `SerializationContext.new/1`.
- Produces: `Temporal.Client.Connection.with_serialization_context(connection, fields)` returning a connection whose codec calls carry those fields merged over the namespace. Later specs (`client-design.md`, `activity-design.md`) call this to add Workflow and Activity addressing.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_client/test/connection_codec_context_test.exs
defmodule Temporal.Client.ConnectionCodecContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()

    connection = %Connection{
      channel: nil,
      namespace: "ns-1",
      payload_codecs: [RecordingCodec]
    }

    {:ok, connection: connection}
  end

  test "encode passes the namespace", %{connection: connection} do
    Connection.encode(connection, ["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
    assert context.workflow_id == nil
  end

  test "with_serialization_context/2 adds fields over the namespace", %{connection: connection} do
    connection
    |> Connection.with_serialization_context(workflow_id: "wf-1", run_id: "r-1")
    |> Connection.encode(["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
    assert context.workflow_id == "wf-1"
    assert context.run_id == "r-1"
  end
end
```

`Temporal.Common.Test.RecordingCodec` is **already available here** — do not copy it. Umbrella
in-repo dependencies are compiled in the `:test` environment when running `mix test`, so
`temporal_common`'s `elixirc_paths(:test)` puts `test/support` into its ebin, and every app that
depends on it can use the module. Copying it produces a
`redefining module Temporal.Common.Test.RecordingCodec` warning. No `elixirc_paths` change is
needed in `apps/temporal_client/mix.exs`.

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_client/test/connection_codec_context_test.exs`
Expected: FAIL — `Connection.with_serialization_context/2 is undefined or private`

- [ ] **Step 3: Implement**

Add `:serialization_context` to the `Connection` struct with default `nil`, then replace the private
helper added in Task 2 with:

```elixir
  @doc """
  Returns a connection whose payload codecs receive `fields` in their serialization context.

  The connection's namespace is always included and cannot be overridden.
  """
  @spec with_serialization_context(t(), keyword() | map()) :: t()
  def with_serialization_context(%__MODULE__{} = connection, fields) do
    %{connection | serialization_context: Temporal.Common.SerializationContext.new(fields)}
  end

  defp serialization_context(%__MODULE__{serialization_context: nil} = connection) do
    Temporal.Common.SerializationContext.new(namespace: connection.namespace)
  end

  defp serialization_context(%__MODULE__{serialization_context: context} = connection) do
    %{context | namespace: connection.namespace}
  end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_client/test/connection_codec_context_test.exs`
Expected: PASS — 2 tests, 0 failures

- [ ] **Step 5: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures

- [ ] **Step 6: Commit**

```bash
git add apps/temporal_client
git commit -m "feat(client): populate serialization context from the connection"
```

---

### Task 4: Populate context in Workflow code

**Files:**
- Modify: `apps/temporal_workflow/lib/temporal/workflow/codec.ex`
- Modify: `apps/temporal_workflow/lib/temporal/workflow/runtime.ex:74` (the `Codec.from_options/1` call)
- Test: `apps/temporal_workflow/test/codec_context_test.exs` (create)

**Interfaces:**
- Consumes: `Temporal.Workflow.Codec` struct's `:serialization_context` field from Task 2.
- Produces: `Codec.from_options/1` populates `serialization_context` from `:namespace`, `:workflow_id`, `:workflow_type`, `:run_id`, and `:task_queue` options when present.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_workflow/test/codec_context_test.exs
defmodule Temporal.Workflow.CodecContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Workflow.Codec
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()
    :ok
  end

  test "from_options/1 populates the serialization context" do
    codec =
      Codec.from_options(
        payload_codecs: [RecordingCodec],
        namespace: "ns-1",
        workflow_id: "wf-1",
        workflow_type: "MyWorkflow",
        run_id: "r-1",
        task_queue: "tq-1"
      )

    assert codec.serialization_context.namespace == "ns-1"
    assert codec.serialization_context.workflow_id == "wf-1"
    assert codec.serialization_context.workflow_type == "MyWorkflow"
    assert codec.serialization_context.run_id == "r-1"
    assert codec.serialization_context.task_queue == "tq-1"
  end

  test "the context reaches the codec on encode" do
    codec = Codec.from_options(payload_codecs: [RecordingCodec], namespace: "ns-1")

    Codec.encode(codec, ["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
  end

  test "missing options leave fields nil" do
    codec = Codec.from_options(payload_codecs: [RecordingCodec])

    assert codec.serialization_context.namespace == nil
    assert codec.serialization_context.workflow_id == nil
  end
end
```

`RecordingCodec` is inherited from `temporal_common` — do not copy it and do not add an
`elixirc_paths` entry here. See the note in Task 3 Step 1.

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_workflow/test/codec_context_test.exs`
Expected: FAIL — the context fields are all `nil` because `from_options/1` does not populate them

- [ ] **Step 3: Implement**

```elixir
# apps/temporal_workflow/lib/temporal/workflow/codec.ex
  def from_options(options) do
    %__MODULE__{
      data_converter:
        Keyword.get(options, :data_converter, Temporal.Common.DataConverter.ErlangTerm),
      payload_codecs: Keyword.get(options, :payload_codecs, []),
      serialization_context:
        SerializationContext.new(
          namespace: Keyword.get(options, :namespace),
          workflow_id: Keyword.get(options, :workflow_id),
          workflow_type: Keyword.get(options, :workflow_type),
          run_id: Keyword.get(options, :run_id),
          task_queue: Keyword.get(options, :task_queue)
        )
    }
  end
```

`runtime_options/3` in `apps/temporal_worker/lib/temporal/worker/executor/workflow.ex:56-66`
currently supplies only `:namespace` and `:task_queue` of the five fields. Add the other three —
the values are on the task:

```elixir
  defp runtime_options(task, connection, options) do
    [
      namespace: Keyword.get(options, :namespace, connection.namespace),
      task_queue: Keyword.fetch!(options, :task_queue),
      workflow_id: task.workflow_execution.workflow_id,
      run_id: task.workflow_execution.run_id,
      workflow_type: task.workflow_type.name,
      data_converter: connection.data_converter,
      payload_codecs: connection.payload_codecs,
      query_only: query_only?(task),
      interceptors: connection.interceptors,
      local_activity_hooks: LocalActivity.hooks(connection, options)
    ]
  end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_workflow/test/codec_context_test.exs`
Expected: PASS — 3 tests, 0 failures

- [ ] **Step 5: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures

- [ ] **Step 6: Commit**

```bash
git add apps/temporal_workflow
git commit -m "feat(workflow): populate serialization context for Workflow payloads"
```

---

### Task 5: Memo through the codec chain, Header stays plaintext

**Files:**
- Modify: `apps/temporal_common/lib/temporal/common/payloads.ex:13-19`
- Test: `apps/temporal_common/test/payloads_memo_test.exs` (create)

**Interfaces:**
- Consumes: `ConversionContext.encode/2`, `PayloadCodec.encode/3`.
- Produces: `Payloads.memo/2` accepts a `ConversionContext.t()` (a converter module, or a map with `:data_converter`/`:payload_codecs`/`:serialization_context`) and routes values through both converter and codec chain. `Payloads.decode_memo/2` reverses it. `Payloads.header/2` is unchanged and deliberately bypasses codecs.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_common/test/payloads_memo_test.exs
defmodule Temporal.Common.PayloadsMemoTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.Payloads
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()

    context = %{
      data_converter: Temporal.Common.DataConverter.ErlangTerm,
      payload_codecs: [RecordingCodec]
    }

    {:ok, context: context}
  end

  test "memo/2 routes fields through the codec chain", %{context: context} do
    Payloads.memo([{"key", "value"}], context)

    assert [{:encode, _ctx}] = RecordingCodec.contexts()
  end

  test "header/2 does NOT route through the codec chain", %{context: context} do
    Payloads.header([{"key", "value"}], context)

    assert RecordingCodec.contexts() == [],
           "Header must stay plaintext so trace context and interceptor metadata " <>
             "remain readable without codec keys"
  end

  test "memo round-trips through decode_memo/2", %{context: context} do
    memo = Payloads.memo([{"key", "value"}], context)

    assert %{"key" => "value"} = Payloads.decode_memo(memo, context)
  end

  test "memo/2 still works with a bare converter module" do
    memo = Payloads.memo([{"key", "value"}], Temporal.Common.DataConverter.ErlangTerm)

    assert %{"key" => "value"} =
             Payloads.decode_memo(memo, Temporal.Common.DataConverter.ErlangTerm)
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/payloads_memo_test.exs`
Expected: FAIL — the memo test asserts a recorded encode but `RecordingCodec.contexts()` is `[]`, and `decode_memo/2` is undefined

- [ ] **Step 3: Implement**

```elixir
# apps/temporal_common/lib/temporal/common/payloads.ex
defmodule Temporal.Common.Payloads do
  @moduledoc "Builders for payload-backed Temporal common types."

  alias Temporal.Common.{ConversionContext, DataConverter}
  alias Temporal.Api.Common.V1.{Header, Memo, Payloads}

  def encode(values, converter \\ Temporal.Common.DataConverter.ErlangTerm),
    do: DataConverter.encode(converter, List.wrap(values))

  def decode(payloads, converter \\ Temporal.Common.DataConverter.ErlangTerm),
    do: DataConverter.decode(converter, payloads)

  @doc """
  Builds a `Memo`, routing every field through the data converter *and* the payload codec chain.

  Memo is codec-encoded; `header/2` deliberately is not. See the note there.
  """
  def memo(values, context \\ Temporal.Common.DataConverter.ErlangTerm) do
    fields =
      Map.new(values, fn {key, value} ->
        %Payloads{payloads: [payload]} = ConversionContext.encode(context, [value])
        {to_string(key), payload}
      end)

    %Memo{fields: fields}
  end

  @doc "Reverses `memo/2`."
  def decode_memo(memo, context \\ Temporal.Common.DataConverter.ErlangTerm)
  def decode_memo(nil, _context), do: %{}

  def decode_memo(%Memo{fields: fields}, context) do
    Map.new(fields, fn {key, payload} ->
      [value] = ConversionContext.decode(context, %Payloads{payloads: [payload]})
      {key, value}
    end)
  end

  # Header is deliberately NOT codec-encoded. It carries trace context (`_tracer-data`) and
  # interceptor metadata that infrastructure must read without codec keys — encoding it would
  # break OpenTelemetry propagation. TypeScript makes the same distinction. Do not "fix" this
  # to match `memo/2`.
  def header(values, converter \\ Temporal.Common.DataConverter.ErlangTerm) do
    %Header{fields: DataConverter.encode_map(converter, Map.new(values))}
  end

  def map_payloads(values, converter \\ Temporal.Common.DataConverter.ErlangTerm) do
    Map.new(values, fn {key, value} ->
      {to_string(key), %Payloads{payloads: [DataConverter.encode_one!(converter, value)]}}
    end)
  end
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_common/test/payloads_memo_test.exs`
Expected: PASS — 4 tests, 0 failures

- [ ] **Step 5: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures. `Payloads.memo/2` callers that passed a bare converter module still work because `ConversionContext.encode/2` accepts an atom.

- [ ] **Step 6: Commit**

```bash
git add apps/temporal_common
git commit -m "fix(common): route Memo fields through the payload codec chain

Memo was calling DataConverter.encode_map/2 directly, so an encryption codec
silently failed to protect it. Header stays plaintext by design."
```

---

### Task 6: Encoded failure attributes

**Files:**
- Modify: `apps/temporal_common/lib/temporal/common/failure/converter.ex:131,214`
- Test: `apps/temporal_common/test/failure_converter_test.exs` (extend)

**Interfaces:**
- Consumes: `ConversionContext.encode/2` and `decode/2`.
- Produces: no signature change. `to_failure/3` writes `encoded_attributes` and the literal message `"Encoded failure"` when a codec chain is configured; `from_failure/2` restores `message` and `stack_trace` from it.

The literal `"Encoded failure"` is what other SDKs match on. Do not change it.

- [ ] **Step 1: Write the failing test**

Append to `apps/temporal_common/test/failure_converter_test.exs`:

```elixir
  describe "encoded attributes" do
    alias Temporal.Common.Test.RecordingCodec

    setup do
      RecordingCodec.reset()

      context = %{
        data_converter: Temporal.Common.DataConverter.ErlangTerm,
        payload_codecs: [RecordingCodec]
      }

      {:ok, context: context}
    end

    test "message and stack trace move behind encoded_attributes", %{context: context} do
      error = %Temporal.Failure.ApplicationError{message: "boom", type: "MyError"}

      failure = Temporal.Common.FailureConverter.to_failure(error, [], context)

      assert failure.message == "Encoded failure"
      assert failure.stack_trace == ""
      assert failure.encoded_attributes != nil
    end

    test "from_failure restores them", %{context: context} do
      error = %Temporal.Failure.ApplicationError{message: "boom", type: "MyError"}

      restored =
        error
        |> Temporal.Common.FailureConverter.to_failure([], context)
        |> Temporal.Common.FailureConverter.from_failure(context)

      assert restored.message == "boom"
    end

    test "no codec chain leaves fields plain" do
      error = %Temporal.Failure.ApplicationError{message: "boom", type: "MyError"}

      failure =
        Temporal.Common.FailureConverter.to_failure(
          error,
          [],
          Temporal.Common.DataConverter.ErlangTerm
        )

      assert failure.message == "boom"
      assert failure.encoded_attributes == nil
    end

    test "nested causes are encoded at every level", %{context: context} do
      error = %Temporal.Failure.ApplicationError{
        message: "outer",
        type: "Outer",
        cause: %Temporal.Failure.ApplicationError{
          message: "middle",
          type: "Middle",
          cause: %Temporal.Failure.ApplicationError{message: "inner", type: "Inner"}
        }
      }

      failure = Temporal.Common.FailureConverter.to_failure(error, [], context)

      assert failure.message == "Encoded failure"
      assert failure.cause.message == "Encoded failure"
      assert failure.cause.cause.message == "Encoded failure"

      restored = Temporal.Common.FailureConverter.from_failure(failure, context)

      assert restored.message == "outer"
      assert restored.cause.message == "middle"
      assert restored.cause.cause.message == "inner"
    end

    test "undecodable attributes degrade instead of raising", %{context: context} do
      error = %Temporal.Failure.ApplicationError{message: "boom", type: "MyError"}
      failure = Temporal.Common.FailureConverter.to_failure(error, [], context)
      corrupted = %{failure | encoded_attributes: %{failure.encoded_attributes | data: "garbage"}}

      restored = Temporal.Common.FailureConverter.from_failure(corrupted, context)

      assert restored.message == "Encoded failure"
    end
  end
```

Copy `RecordingCodec` is already available in `temporal_common` from Task 2.

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/failure_converter_test.exs`
Expected: FAIL — `failure.message == "boom"`, `encoded_attributes` is `nil`

- [ ] **Step 3: Implement encoding**

Replace `failure/4` (line 214) in `apps/temporal_common/lib/temporal/common/failure/converter.ex`:

```elixir
  @encoded_message "Encoded failure"

  defp failure(error, stacktrace, info, converter) do
    message = Exception.message(error)
    stack_trace = Exception.format_stacktrace(stacktrace)

    base = %V1.Failure{
      message: message,
      source: @source,
      stack_trace: stack_trace,
      cause: cause(error, converter),
      failure_info: info
    }

    encode_attributes(base, message, stack_trace, converter)
  end

  defp encode_attributes(failure, message, stack_trace, converter) do
    if codecs?(converter) do
      %Payloads{payloads: [payload]} =
        ConversionContext.encode(converter, [
          %{"message" => message, "stack_trace" => stack_trace}
        ])

      %{failure | message: @encoded_message, stack_trace: "", encoded_attributes: payload}
    else
      failure
    end
  end

  defp codecs?(%{payload_codecs: [_ | _]}), do: true
  defp codecs?(_converter), do: false
```

Add `Payloads` to the aliases at the top of the module:

```elixir
  alias Temporal.Api.Common.V1.Payloads
```

- [ ] **Step 4: Implement decoding**

In `from_failure/2` (line 131), resolve the attributes before the `case`:

```elixir
  def from_failure(%V1.Failure{} = failure, converter) do
    failure = decode_attributes(failure, converter)
    cause = from_failure(failure.cause, converter)

    case failure.failure_info do
```

and add the helper near `codecs?/1`:

```elixir
  defp decode_attributes(%V1.Failure{encoded_attributes: nil} = failure, _converter), do: failure

  defp decode_attributes(%V1.Failure{encoded_attributes: payload} = failure, converter) do
    case ConversionContext.decode(converter, %Payloads{payloads: [payload]}) do
      [%{"message" => message} = attributes] ->
        %{
          failure
          | message: message,
            stack_trace: Map.get(attributes, "stack_trace", failure.stack_trace)
        }

      _other ->
        failure
    end
  rescue
    # A codec that cannot decrypt a historical failure must never make a Workflow Task
    # unreplayable. Keep the placeholder and move on.
    _error -> failure
  end
```

- [ ] **Step 5: Run test to verify it passes**

Run: `mix test apps/temporal_common/test/failure_converter_test.exs`
Expected: PASS — 12 tests, 0 failures (6 pre-existing + 6 new)

- [ ] **Step 6: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures

- [ ] **Step 7: Commit**

```bash
git add apps/temporal_common
git commit -m "feat(common): encrypt failure message and stack trace via encoded_attributes

Matches sdk-core's encoded_attributes contract so failures interoperate with
the TypeScript, Go, Java, and Python SDKs."
```

---

### Task 7: RetryPolicy validation

**Files:**
- Modify: `apps/temporal_common/lib/temporal/common/retry_policy.ex`
- Test: `apps/temporal_common/test/retry_policy_test.exs` (create)

**Interfaces:**
- Consumes: `Temporal.Common.Duration.to_milliseconds/1`.
- Produces: `RetryPolicy.validate!/1` raising `ArgumentError`, called from `to_proto/1`. `maximum_attempts: 0` stays legal and means unlimited.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_common/test/retry_policy_test.exs
defmodule Temporal.Common.RetryPolicyTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.RetryPolicy

  test "accepts a valid policy" do
    proto =
      RetryPolicy.to_proto(
        initial_interval: {1, :second},
        backoff_coefficient: 2.0,
        maximum_interval: {10, :second},
        maximum_attempts: 5
      )

    assert proto.backoff_coefficient == 2.0
  end

  test "maximum_attempts: 0 means unlimited and is legal" do
    proto = RetryPolicy.to_proto(maximum_attempts: 0)

    assert proto.maximum_attempts == 0
  end

  test "rejects a backoff coefficient below 1.0" do
    assert_raise ArgumentError, ~r/backoff_coefficient must be >= 1.0/, fn ->
      RetryPolicy.to_proto(backoff_coefficient: 0.5)
    end
  end

  test "rejects a zero initial interval" do
    assert_raise ArgumentError, ~r/initial_interval must be positive/, fn ->
      RetryPolicy.to_proto(initial_interval: {0, :second})
    end
  end

  test "rejects a negative initial interval" do
    assert_raise ArgumentError, ~r/initial_interval must be positive/, fn ->
      RetryPolicy.to_proto(initial_interval: {-1, :second})
    end
  end

  test "rejects a zero maximum interval" do
    assert_raise ArgumentError, ~r/maximum_interval must be positive/, fn ->
      RetryPolicy.to_proto(maximum_interval: {0, :second})
    end
  end

  test "rejects an inverted min/max interval" do
    assert_raise ArgumentError, ~r/maximum_interval must be >= initial_interval/, fn ->
      RetryPolicy.to_proto(initial_interval: {10, :second}, maximum_interval: {1, :second})
    end
  end

  test "rejects negative maximum_attempts" do
    assert_raise ArgumentError, ~r/maximum_attempts must be >= 0/, fn ->
      RetryPolicy.to_proto(maximum_attempts: -1)
    end
  end

  test "nil policy passes through" do
    assert RetryPolicy.to_proto(nil) == nil
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/retry_policy_test.exs`
Expected: FAIL — the six rejection tests fail because no `ArgumentError` is raised

- [ ] **Step 3: Implement**

In `apps/temporal_common/lib/temporal/common/retry_policy.ex`, replace the map clause of
`to_proto/1` and add validation:

```elixir
  def to_proto(options) when is_map(options) do
    validate!(options)

    %Temporal.Api.Common.V1.RetryPolicy{
      initial_interval: Duration.to_proto(Map.get(options, :initial_interval, {1, :second})),
      backoff_coefficient: Map.get(options, :backoff_coefficient, 2.0),
      maximum_interval: Duration.to_proto(Map.get(options, :maximum_interval)),
      maximum_attempts: Map.get(options, :maximum_attempts, 0),
      non_retryable_error_types: Map.get(options, :non_retryable_error_types, [])
    }
  end

  @doc """
  Raises `ArgumentError` if the policy is malformed.

  Matches TypeScript's `compileRetryPolicy`. `maximum_attempts: 0` means unlimited and is legal.
  Raising rather than returning a tuple is deliberate: `to_proto/1` is called deep inside option
  construction, and a malformed retry policy is a programming error, not a runtime condition.
  """
  @spec validate!(map()) :: :ok
  def validate!(options) do
    initial = milliseconds(Map.get(options, :initial_interval, {1, :second}))
    maximum = milliseconds(Map.get(options, :maximum_interval))
    coefficient = Map.get(options, :backoff_coefficient, 2.0)
    attempts = Map.get(options, :maximum_attempts, 0)

    if coefficient < 1.0 do
      raise ArgumentError, "backoff_coefficient must be >= 1.0, got: #{inspect(coefficient)}"
    end

    if is_integer(initial) and initial <= 0 do
      raise ArgumentError, "initial_interval must be positive, got: #{inspect(initial)}ms"
    end

    if is_integer(maximum) and maximum <= 0 do
      raise ArgumentError, "maximum_interval must be positive, got: #{inspect(maximum)}ms"
    end

    if is_integer(initial) and is_integer(maximum) and maximum < initial do
      raise ArgumentError,
            "maximum_interval must be >= initial_interval, " <>
              "got: #{maximum}ms < #{initial}ms"
    end

    if attempts < 0 do
      raise ArgumentError, "maximum_attempts must be >= 0, got: #{inspect(attempts)}"
    end

    :ok
  end

  defp milliseconds(nil), do: nil
  # Duration.to_milliseconds/1 has clauses for %Google.Protobuf.Duration{}, non-negative
  # integers, and {value, unit} tuples — a bare negative integer matches none of them and would
  # raise FunctionClauseError from inside the validator. Catch it here so the caller gets the
  # intended ArgumentError instead.
  defp milliseconds(value) when is_integer(value) and value < 0, do: value

  defp milliseconds(value) do
    Duration.to_milliseconds(value)
  rescue
    FunctionClauseError -> nil
  end
```

An unmeasurable interval returns `nil` and is skipped by the `is_integer/1` guards rather than
raising a confusing error from the validator.

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_common/test/retry_policy_test.exs`
Expected: PASS — 9 tests, 0 failures

- [ ] **Step 5: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures. If an existing test constructs a malformed policy, fix the test: it was asserting on behaviour the server rejects.

- [ ] **Step 6: Commit**

```bash
git add apps/temporal_common
git commit -m "feat(common)!: validate retry policies client-side

BREAKING CHANGE: malformed retry policies now raise ArgumentError locally
instead of being forwarded to the server."
```

---

### Task 8: Protobuf payload converter

**Files:**
- Create: `apps/temporal_common/lib/temporal/common/data_converter/protobuf.ex`
- Create: `apps/temporal_common/test/protobuf_converter_test.exs`

**Interfaces:**
- Consumes: the `Temporal.Common.DataConverter` behaviour, whose callbacks are
  `@callback to_payload(term()) :: {:ok, Payload.t()} | {:error, term()}` and
  `@callback from_payload(Payload.t()) :: {:ok, term()} | {:error, term()}`
  (`apps/temporal_common/lib/temporal/common/data_converter.ex:12-13`). Mirror
  `data_converter/json.ex`, which implements exactly these two.
- Produces: `Temporal.Common.DataConverter.Protobuf`, handling `binary/protobuf` and
  `json/protobuf` encodings with a `messageType` metadata key. Not added to the default chain.

**Verified facts this task depends on** — do not re-derive them:

- The protos come from the `temporalio` hex package (1.62.13), and generated modules **do not
  export `descriptor/0`**. There is no supported way to read a message's fully qualified name off
  the module, so the name comes from the registry in both directions: a forward map for decoding
  and its inverse for encoding. This also keeps encoding and decoding symmetric and avoids
  depending on `protobuf` internals.
- `Protobuf.encode/1`, `Protobuf.decode/2`, `Protobuf.JSON.encode/1`, and `Protobuf.JSON.decode/2`
  all exist and work on these modules. `Protobuf.JSON.encode/1` and `decode/2` return
  `{:ok, value}` tuples.

Decoding resolves `messageType` through the configured registry, never by deriving a module name
from the wire value — deriving would allow remote-controlled atom creation.

- [ ] **Step 1: Write the failing test**

```elixir
# apps/temporal_common/test/protobuf_converter_test.exs
defmodule Temporal.Common.DataConverter.ProtobufTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.DataConverter.Protobuf
  alias Temporal.Api.Common.V1.WorkflowType

  setup do
    Application.put_env(:temporal_common, :protobuf_types, %{
      "temporal.api.common.v1.WorkflowType" => WorkflowType
    })

    on_exit(fn -> Application.delete_env(:temporal_common, :protobuf_types) end)
  end

  test "round-trips binary/protobuf" do
    message = %WorkflowType{name: "MyWorkflow"}

    assert {:ok, payload} = Protobuf.to_payload(message)
    assert payload.metadata["encoding"] == "binary/protobuf"
    assert payload.metadata["messageType"] == "temporal.api.common.v1.WorkflowType"

    assert {:ok, decoded} = Protobuf.from_payload(payload)
    assert decoded.name == "MyWorkflow"
  end

  test "decodes json/protobuf" do
    {:ok, json} = Protobuf.JSON.encode(%WorkflowType{name: "MyWorkflow"})

    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{
        "encoding" => "json/protobuf",
        "messageType" => "temporal.api.common.v1.WorkflowType"
      },
      data: json
    }

    assert {:ok, decoded} = Protobuf.from_payload(payload)
    assert decoded.name == "MyWorkflow"
  end

  test "unregistered message type returns an error rather than creating an atom" do
    payload = %Temporal.Api.Common.V1.Payload{
      metadata: %{
        "encoding" => "binary/protobuf",
        "messageType" => "not.registered.Type"
      },
      data: <<>>
    }

    assert {:error, {:unknown_protobuf_type, "not.registered.Type"}} =
             Protobuf.from_payload(payload)
  end

  test "encoding an unregistered struct is an error" do
    defmodule Unregistered do
      defstruct [:x]
    end

    assert {:error, {:unregistered_protobuf_module, Unregistered}} =
             Protobuf.to_payload(%Unregistered{x: 1})
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test apps/temporal_common/test/protobuf_converter_test.exs`
Expected: FAIL — `Temporal.Common.DataConverter.Protobuf is not available`

- [ ] **Step 3: Implement**

```elixir
# apps/temporal_common/lib/temporal/common/data_converter/protobuf.ex
defmodule Temporal.Common.DataConverter.Protobuf do
  @moduledoc """
  Protobuf payload converter for cross-SDK message interop.

  Handles both encodings other SDKs emit: `binary/protobuf` and `json/protobuf`, each carrying
  the fully qualified message name in the `messageType` metadata key.

  Decoding resolves `messageType` through an explicit registry rather than deriving a module name
  from the wire value:

      config :temporal_common, protobuf_types: %{
        "myapp.v1.OrderRequest" => MyApp.V1.OrderRequest
      }

  An unregistered type returns `{:error, {:unknown_protobuf_type, name}}` and does not fall
  through to another converter — a silent fallback would hand Workflow code the wrong shape.

  Not part of the default converter chain. Opt in explicitly.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload

  @binary "binary/protobuf"
  @json "json/protobuf"

  @impl true
  def to_payload(%Payload{} = payload), do: {:ok, payload}

  def to_payload(%module{} = message) do
    case name_for(module) do
      nil ->
        {:error, {:unregistered_protobuf_module, module}}

      name ->
        {:ok,
         %Payload{
           metadata: %{"encoding" => @binary, "messageType" => name},
           data: Protobuf.encode(message)
         }}
    end
  end

  def to_payload(value), do: {:error, {:not_a_protobuf_message, value}}

  @impl true
  def from_payload(%Payload{metadata: metadata, data: data}) do
    name = Map.get(metadata, "messageType")

    case module_for(name) do
      nil ->
        {:error, {:unknown_protobuf_type, name}}

      module ->
        case Map.get(metadata, "encoding") do
          @binary -> {:ok, Protobuf.decode(data, module)}
          @json -> Protobuf.JSON.decode(data, module)
          other -> {:error, {:unsupported_protobuf_encoding, other}}
        end
    end
  end

  defp registry, do: Application.get_env(:temporal_common, :protobuf_types, %{})

  defp module_for(nil), do: nil
  defp module_for(name), do: Map.get(registry(), name)

  # The name comes from the registry's inverse rather than from the module, because generated
  # modules from the `temporalio` package do not export `descriptor/0`. Keeping both directions
  # registry-driven also means an unregistered module fails loudly on encode instead of
  # producing a payload no peer can decode.
  defp name_for(module) do
    Enum.find_value(registry(), fn
      {name, ^module} -> name
      _other -> nil
    end)
  end
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test apps/temporal_common/test/protobuf_converter_test.exs`
Expected: PASS — 4 tests, 0 failures

- [ ] **Step 5: Run the full suite**

Run: `mix test`
Expected: PASS — 0 failures

- [ ] **Step 6: Commit**

```bash
git add apps/temporal_common
git commit -m "feat(common): add protobuf payload converter for cross-SDK interop"
```

---

## Deferred to a follow-up plan

These are in the spec but need a live server or another spec's work first, and are tracked rather than dropped:

- **Cross-SDK fixture tests** for DC-1 (a TS-produced `Failure` with `encoded_attributes`) and DC-5 (a TS-produced protobuf payload). Both need fixtures captured from a running TS SDK; add to `typescript_interop_test.exs` once available.
- **Per-namespace key selection end-to-end test** (spec DC-2 test plan) — needs the integration harness from `testing-design.md` TE-1.
- **Activity-side context population** — belongs to `activity-design.md` AC-4, which adds the Activity fields this would read.
