# Reversibility: take back what a run did

A durable run changes other systems. Some changes can be taken back, such as
a price in a database. Some cannot, such as an email. This guide shows how to
undo a change in Harvest, and how to stop a run before a change that nobody
can undo.

Each Rust example compiles as written, and CI checks this.

## 1. Choose the mechanism

| You write | To undo a step | Read |
|---|---|---|
| A `#[workflow]` with fixed steps | `Saga`: each step names its compensation, and a failure runs them newest first | [Saga guide](saga.md) |
| A `#[dag]` | `.compensate(undo_fn)` on the node | [Saga for DAGs](saga.md#saga-for-dags--declarative-node-compensation-issue-780) |
| An agent whose model picks the steps | An undo token for each tool call, and a gate before a step that nobody can undo | The rest of this guide |

The difference is who knows the steps. In a workflow, you write each step
and its compensation together. In an agent, the model picks the next tool
call. So the tool declares how to undo itself, and the harness decides when a
person must approve.

These actions do **not** undo a change in another system:

- **A cancel.** It runs no compensation on its own, for a saga or an agent.
- **A reset or a live fork.** It can run the same writes again.
- **An erasure.** It removes the payloads that an undo needs, so a later undo
  gives `erased`.

## 2. See it run

The example `undo_agent_write` needs no API key and no network. An agent
holds two tools. `set_price` can be undone. `send_email` cannot.

```sh
cargo run -p autumn-harvest-agent --features sqlite --example undo_agent_write
```

It prints:

```text
act 1: undo in a live run
  price is 1200, and the email waits for a person
  a person rejects the email and undoes the price
  the model reads: [harvest] An undo ran before this turn. Newest first: call price_1 (round 0, position 0): restored; A restored call no longer has its effect, so do not build on its result. Read the state again before you act on it.
  price is 1000
act 2: the point of no return
  price is 1200, and the email waits for a person
  a person approves, and the email goes out
  calls still open to undo: 0
  undo after the run: refused (unit_committed)
  price is 1200
act 3: undo after the run ended
  the run ended, and the price is 1500
  calls still open to undo: 1
  undo after the run: restored
  price is 1200
act 4: somebody else wrote after the agent
  the agent set 1500, then a person set 1800
  undo after the run: conflict
  price is 1800
```

What each act shows:

1. **Undo in a live run.** `set_price` ran with no question, because it can
   be undone. `send_email` waited for a person, although the app policy
   allows it. The person rejects the email and undoes the price. The model
   then reads a note, so it does not build on a price that is gone.
2. **The point of no return.** The approved email is a step that nobody can
   undo. It commits the steps before it, so the price stays.
3. **Undo after the run ended.** The run took no such step, so its price
   call stayed open. A person undoes it after the end.
4. **A write of somebody else.** The price moved after the agent set it. The
   undo reports `conflict` and leaves the new price.

The source is
[`undo_agent_write.rs`](../crates/autumn-harvest-agent/examples/undo_agent_write.rs).
It is a good template for a tool of your own.

## 3. The three ideas

**Class.** `ToolEffect` says who can see a change. `Reversibility` says
whether the harness can take it back:

| Class | Meaning | Example |
|---|---|---|
| `Clean` | The harness can restore the old state, and a late write cannot land after the undo | A write under `If-Match` on a version counter |
| `Residue` | It can be undone, but something can stay behind | Cancel a booking that already sent a notice |
| `Irreversible` | It cannot be undone. This is the default | An email |

**Gate.** Under `RevMode::Enforce`, this table decides each call:

| | `ReadOnly` | `Internal` | `Write` | `External` |
|---|---|---|---|---|
| **`Clean`** | allow | allow | allow | ask |
| **`Residue`** | n/a | allow | ask | ask |
| **`Irreversible`** | n/a | ask | ask | ask |

The stricter of this table and your own policy wins. So your policy can add
an Ask or a Deny, but its Allow cannot remove an Ask of the table. A
[waiver](agent-adapter.md#shadow-mode-phase-1) removes the Ask for one exact
tool and cell.

`AgentTask::attended()` marks a run that a person watches. It removes each
Ask in the `Clean` and `Residue` rows, and none in the last row.

**Unit.** A unit is a span of work with at most one point of no return. A
run of `agent_loop` starts with one unit. In a durable agent, each message
starts a new one. Steps that can be undone come first. The first
irreversible step commits the unit, and its earlier steps can no longer be
undone. After that, the next step that changes a shared system asks a
person. The approval starts the next unit.

## 4. Write a tool that can be undone

Start with a `Residue` tool. It needs two things: a forward call that
returns an undo token, and a compensation that reads it.

```rust
use std::sync::Arc;

use autumn_harvest_agent::model::BoxFuture;
use autumn_harvest_agent::reversibility::{
    CompensationStatus, Executed, Inverse, Reversibility, TargetRef, UndoToken,
};
use autumn_harvest_agent::{AgentError, ErrorKind, Tool, ToolContext, ToolEffect};
use serde_json::{Value, json};

/// Your client of the booking service.
trait Bookings: std::fmt::Debug + Send + Sync {
    /// Book under `key`. A repeat with the same key books nothing more.
    fn book<'a>(&'a self, key: &'a str, room: &'a str) -> BoxFuture<'a, Result<(), AgentError>>;
    /// Cancel the booking of `key`.
    fn cancel<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), AgentError>>;
}

#[derive(Debug)]
struct BookRoom {
    bookings: Arc<dyn Bookings>,
}

impl Tool for BookRoom {
    fn name(&self) -> &str {
        "book_room"
    }
    fn description(&self) -> &str {
        "Book a meeting room."
    }
    fn input_schema(&self) -> Value {
        json!({"type": "object", "properties": {"room": {"type": "string"}}})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    // The declaration: the call can be undone, and this tool does it.
    fn reversibility(&self) -> Reversibility {
        Reversibility::Residue
    }
    fn compensates(&self) -> bool {
        true
    }

    // The path with no undo token. Harvest takes it outside `Enforce`.
    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(async move {
            let room = input["room"].as_str().unwrap_or_default();
            self.bookings.book(&ctx.effect_key(), room).await?;
            Ok(json!({"booked": room}))
        })
    }

    // The forward call under `Enforce`. It returns the token.
    fn execute_effect<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        Box::pin(async move {
            let output = self.execute(input, ctx).await?;
            let target = TargetRef::new("booking")
                .map_err(|err| AgentError::new(ErrorKind::Refused, err.to_string()))?;
            let token = UndoToken::new(ctx.effect_key(), target, Inverse::Discard);
            Ok(Executed::new(output).with_undo(token))
        })
    }

    // The undo. The token names the booking by its key.
    fn compensate<'a>(
        &'a self,
        token: &'a UndoToken,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        Box::pin(async move {
            self.bookings.cancel(token.key()).await?;
            Ok(CompensationStatus::Restored)
        })
    }
}
```

Rules that matter:

- **Build the token with `ctx.effect_key()`.** The key stays the same when a
  call runs again after a crash. The harness refuses a token with another
  key.
- **Undo by key or by id, never "the latest one".** The latest one can
  belong to another run.
- **Return a token from each call that changed something.** A call that
  declares `Residue` or `Clean` and returns no token breaks its promise. The
  harness then commits the unit and treats the tool as irreversible, until
  an operator [clears the demotion](agent-adapter.md#demotions).
- **Put no secret in the token.** History stores it.
- **Do not declare `Residue` or `Clean` on an `FnTool` that writes.** An
  `FnTool` has no compensation. Declare `Irreversible`, or write a `Tool`.

### Make it `Clean`

A `Clean` write runs with no question, so it has to prove more. The target
must refuse a write that comes too late. `set_price` in the example does
this in four steps:

1. **Capture.** `captures()` returns true. `classify` reads the old price and
   its version before the write. Harvest records both.
2. **Write under a guard.** `execute_effect` writes only at the captured
   version, and echoes the precondition.
3. **Undo under a guard.** `compensate` calls `plan_fence`, then writes only
   at the version that its own write made. Otherwise it reports a conflict.
4. **Prove it.** `fence()` returns `VersionCas`, and `fence_case()` gives a
   test double. `conformance::check(&tool)` runs five race scenarios against
   it in a test.

The version must be a counter that only goes up. A content hash is no
guard, because the same content can come back. For a target that creates an
object at a name of your choice, use `Fence::KeyedCreate`.
[Remote fences](agent-adapter.md#remote-fences-phase-3) holds the full rules.

## 5. Turn it on

Reversibility is off by default. A run uses it only when the worker and the
task both allow it. The lower of the two modes applies.

| Mode | What it does |
|---|---|
| `Off` | Nothing. This is the default |
| `Shadow` | Counts each question that `Enforce` would ask. It changes no decision and keeps no undo token |
| `Enforce` | Gates each call, keeps the undo tokens and allows an undo |

```rust
use std::error::Error;
use std::path::Path;
use std::sync::Arc;

use autumn_harvest_agent::{AgentHarness, AgentModel, AgentTask, RevMode, Tool, sqlite};

fn enforce(
    model: Arc<dyn AgentModel>,
    tool: Arc<dyn Tool>,
    db: &Path,
) -> Result<(AgentHarness, AgentTask), Box<dyn Error>> {
    let harness = AgentHarness::new(model)
        .tool(tool)
        // What the worker allows.
        .reversibility_ceiling(RevMode::Enforce)?
        // Where an undo reads the recorded call.
        .undo_source(Arc::new(sqlite::Sources::open(db)));
    // What this run asks for.
    let mut task = AgentTask::new("Book a room for Monday.");
    task.reversibility = Some(RevMode::Enforce);
    Ok((harness, task))
}
```

On Postgres, pass `postgres::Sources::new(pg)` as the undo source. With no
undo source, each undo is refused with `undo_source_missing`. A durable agent
sets `AgentProfile::reversibility` in place of the task field.

Roll it out in this order:

1. Deploy the release to every worker, with the mode still `Off`. Wait until
   no older worker runs. The
   [upgrade guide](upgrading/agent-compensation.md#drain-before-the-opt-in-or-a-ceiling-above-off)
   says why.
2. Set `Shadow` on the task and on the worker. Read `would_ask` and
   `pivot_asks` in `AgentReport.reversibility`. They count the questions that
   `Enforce` would add.
3. Fix what the startup log reports as `undeclared` or `clamped`.
4. Set `Enforce` for one agent kind at a time.

## 6. Undo a call

**While the run is live.** Name the call by its round, its position and its
call id, as an approval does. The run reads the undo before its next model
turn.

```sh
harvest agents answer "$EXEC" undo tool_undo:0:0:price_1 --payload-json '{}'
```

Vantage has an "Undo call" button in the "Answer agent wait" form.

**After the run ended.** `AgentReport.open_undos` lists each call that can
still be undone. Name the root run, the step and the call id.

```sh
curl -X POST "$HARVEST/workflows/$ROOT/agent-compensation" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"calls":[{"exec":"'"$ROOT"'","step":0,"call_id":"price_1"}]}'
```

App code calls `sqlite::undo_tree` or `postgres::undo_tree`. This starts an
`agent_compensation` run. After an undo, that run stays open for more
requests until the undo window closes, so its report comes late. Read the
status sooner from the `agent_tool_compensate` result in its history. The
example does this in `undo_status`.

A durable agent takes an undo only through the live path.

Three rules hold for both paths:

- An undo takes back the named call **and each newer call that is still
  open**, newest first. It stops at the first one that fails.
- An undo needs the unit of the call to be open. After a point of no return
  it is refused with `unit_committed`.
- An undo works for 24 hours after the call. Change this with
  `AgentHarness::undo_window`, up to 30 days. Keep the history retention at
  least as long.

Both paths need the
[answer grant](management-api.md#agent-answers-issue-2972).

## 7. Read the status

| Status | What happened | What to do |
|---|---|---|
| `restored`, `already_restored` | The old state is back | Nothing |
| `fenced`, `not_landed` | The write never took effect | Nothing |
| `conflict` | Somebody else changed the target. Nothing was overwritten | Decide by hand which value is right |
| `expired` | The undo window closed, or the history is gone | Undo by hand |
| `erased` | The source run was erased | Undo by hand |
| `needs_authorization` | The user must connect an account first | Connect it, then ask again |
| `refused` | A check failed. The `code` says which | Read the code |
| `unsupported` | The tool cannot undo this call | Undo by hand |
| `in_doubt` | The undo started, and nobody knows if it landed | Check the target by hand. Harvest does not run it again |

A forward call can be in doubt too, for example after a timeout. Harvest
does not run such a write again. Under `Enforce`, the next call of that tool
waits for a person. See
[the pending gate](agent-adapter.md#the-pending-gate-issue-3024).

## 8. Read more

- [Section 29 of the agent guide](agent-adapter.md#29-reversibility-of-agent-writes-issue-2972):
  the full reference, with imported MCP tools, remote copies and counters.
- [The write ledger](audit-export.md#the-write-ledger-of-agent-writes-epic-2972):
  an audit record of each write and each undo.
- [ADR 0023](adr/0023-write-reversibility.md): why it works this way.
- [Saga guide](saga.md): compensation in workflows and DAGs.
