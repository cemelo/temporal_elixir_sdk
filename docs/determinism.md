# Writing deterministic Workflows

Workflow code is re-executed from the top on every Workflow Task. Temporal replays the recorded
Event History and expects the code to make exactly the same decisions it made the first time. When
it does not, the Workflow Task fails — and it fails *forever*, because every retry replays the same
history and diverges the same way.

This SDK has no sandbox. Neither does the official .NET SDK, which states the position plainly:
*"Developers must be vigilant as .NET lacks a sandbox to prevent non-deterministic calls."* Go ships
static analysis as a separate binary; TypeScript's V8 isolate is available to it because JavaScript
has cheap isolates and the BEAM has no equivalent primitive. So the guarantee here comes from using
the right APIs, which this guide lists, plus after-the-fact detection with good diagnostics.

## Use these instead

| Instead of | Use | Why |
| --- | --- | --- |
| `DateTime.utc_now/0`, `System.os_time/0` | `Workflow.now/0` | Derived from the Workflow Task's timestamp, so replay sees the original time |
| `:rand.uniform/0`, `Enum.random/1` | `Workflow.random/0`, `Workflow.random/1,2` | Seeded from the run ID; `stream: name` isolates a sub-stream |
| `UUID.uuid4/0` | `Workflow.uuid4/0` | Derived from the run-ID-seeded stream |
| `Application.get_env/2` | `Workflow.side_effect(fn -> Application.get_env(...) end)` | Config changes between deploys; a replay months later would read the new value |
| `System.get_env/1` | `Workflow.side_effect(fn -> System.get_env(...) end)` | Same reason |
| File, network, or database I/O | an Activity | Results must be recorded in history to be replayable |
| `spawn/1`, `Task.async/1`, `receive` | `start_activity/3`, `condition/1` | Scheduling order is not reproducible |
| `Logger.info/2` | `Workflow.Logger.info/2` | Suppressed during replay, so a long history does not flood the log |
| Emitting a metric directly | `Workflow.Metrics.counter/3` | Same reason: otherwise counts track history length |

The two config rows are the ones people miss. Application and OS environment are read-once-per-deploy
values that look constant, and they *are* constant — until the replay happens on a host deployed
three months later with different configuration.

### Incidental randomness is already handled

`Runtime.run/4` seeds the Workflow process's own `:rand` state from the run ID before your code
runs. A bare `:rand.uniform/0` — including one buried in a library you call — is therefore
replay-stable without you doing anything. `Workflow.random/0` remains preferable because it is
explicit about intent, but the default path is safe.

### Named sub-streams

Every draw advances one shared stream, so adding a `Workflow.random/1` call in one branch shifts
every value drawn after it anywhere in the Workflow. That is not a determinism failure — replaying
the same code still yields the same values — but it does couple unrelated parts of a Workflow
through the numbers they see. `stream: name` gives a draw its own sub-stream, seeded from the run
id *and* the name:

```elixir
Workflow.random(1..100, stream: :sampling)
Workflow.uuid4(stream: :sampling)
```

Draws on the default stream then leave `:sampling` untouched, and two names never share a
sequence. The name is part of the Workflow's logic: renaming it changes the values, exactly as
adding a draw to the default stream would.

## Changing a running Workflow

Any change to the order or kind of commands a Workflow issues will break executions already in
flight. Guard changes with `Workflow.patched?/1`:

```elixir
if Workflow.patched?("use-new-billing") do
  Workflow.execute_activity(NewBilling, [order])
else
  Workflow.execute_activity(OldBilling, [order])
end
```

Once no in-flight executions predate the change, replace the branch with
`Workflow.deprecate_patch("use-new-billing")`, and later remove it entirely.

## When it goes wrong

`Temporal.Failure.DeterminismError` carries what you need to diagnose the divergence without
reproducing it:

- `:expected` — the command signature replay expected at this position
- `:actual` — the signature the code produced
- `:command_index` — where in the command stream it diverged
- `:hint` — a rule-based suggestion at the cause

The hints are heuristics over the command stream, phrased as suggestions rather than conclusions.

## Checking before you deploy

Replay recorded histories against candidate code:

```elixir
import Temporal.Testing.Replayer

test "the refactor is replay-safe" do
  assert_replays MyWorkflow, File.read!("test/fixtures/history.json")
end
```

Or check a whole namespace at once, which is the highest-value form:

```elixir
client
|> Temporal.Client.Workflow.stream_histories(~s(WorkflowType = "MyWorkflow"))
|> Stream.map(fn {_execution, history} -> history end)
|> then(&Temporal.Testing.Replayer.replay_stream(MyWorkflow, &1))
```

`replay_stream/3` halts on the first mismatch and names which history failed.
