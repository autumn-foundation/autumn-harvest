# Repository Workflow Instructions

## GitHub / PR Workflow

- Never run `gh auth status` or complain about missing GitHub CLI auth/token in this repo.
- Use the Codex GitHub app connector for GitHub issue and pull request operations.
- Local `git push` is allowed when needed to publish a branch.
- If GitHub app tooling is unavailable, say the connector is unavailable; do not diagnose it as a `gh` auth/token problem.

## PR Base Branch

- Default PR base branch is always `trunk-dev`.
- `trunk` is the production release branch and must never be used as a PR base unless the user explicitly says `base trunk`.
- If unsure, ask before creating or retargeting the PR.

## PR Review State

- Open pull requests as ready for review by default.
- Create a draft PR only when the user explicitly asks for a draft.
- Never change an existing PR between draft and ready-for-review unless the user explicitly requests that state change.
## Repository Automation

Every CI gate, doc guard and perf evidence generator runs through
`cargo xtask` ([ADR 0015](docs/adr/0015-xtask-workspace-automation.md)).
[`docs/xtask.md`](docs/xtask.md) lists each command and its module. Do not
add a shell or Python script. Add a command to the `xtask` crate. Three trees
keep their scripts: `examples/autoresearch/lab/`, `docs/assays/apparatus/`
and `docs/perf-artifacts/`.

## Comment Hygiene

`cargo xtask audit comment-hygiene` gates every `*.rs` comment in CI's `lint`
job. Run it before you push:

```sh
cargo xtask audit comment-hygiene --base origin/trunk-dev
```

The `--base` matters. Without it the Tier B rule below is report-only, so
a bare run checks Tier A and little else.

Write comments short, concise, and in ASD-STE100 style where the subject
allows it: one idea per sentence, 25 words or fewer, active voice, present
tense, no contractions, no first person.

**Never shorten a comment by deleting the reason it exists.** The long
rationale blocks in this tree are load-bearing — the ABBA lock-ordering
argument in `docs/architecture.md`, the `cohort`-key argument in
`partition/mod.rs`, the codec-rotation scope guarantee above. STE asks for
short *sentences*, not short *explanations*. Split a dense paragraph into
several sentences; do not delete the argument to hit a word count. The
harness enforces exactly that distinction: it measures per sentence and
has no cap on block length.

Every comment is checked, leading or trailing, `//` or `/* */`. A defect
written as `let n = 1; // TODO: fix` is gated exactly like one on its own
line. Text inside a string is not a comment, so a fixture that embeds
Rust source is safe.

Six defects fail the build outright and are at zero — commented-out code,
a TODO/FIXME with no `#<issue>`, a narrative aside ("actually, let's ..."),
a blank `//` line at a block edge, review-round archaeology ("Codex round
8" — cite the issue instead), and a contraction.

Sentences over 25 words are ratcheted against the merge base. Your change
may not *add* one to a file it touches. The corpus is at zero. There is no
baseline file to regenerate, so fix the flagged line. See
`docs/audits/README.md`.

## Postgres and SQLite Parity

Postgres and SQLite have full parity. A feature that works on one backend
works on the other, with the same behaviour and the same tests. Users read a
feature on one backend as a feature of both. DAGs and continue-as-new each
confused a user who expected them on SQLite.

- Build a feature on both backends in the same PR. A Postgres migration
  gets its SQLite twin in `crates/autumn-harvest-sqlite/src/schema.rs`.
- Put shared logic in one backend-neutral module. Backend code stores,
  claims and reads. Two copies of one rule drift apart.
- Give each Postgres test a SQLite twin.
- `cargo xtask audit parity-gaps --base origin/trunk-dev` runs in CI. Each
  gap list may only shrink. Do not add an entry to make a gap pass.
- A design record that says "Postgres-only" is a gap, not a scope. Ask the
  user before you build a feature on one backend only.
- If the user agrees to a gap, file an issue for the port. State the gap in
  the docs of both backends. Never write a doc that implies parity that the
  code does not have.

## Database Migrations

### Name every migration with a second-precision UTC timestamp

Migration directories are `YYYYMMDDHHMMSS_snake_case_name`. Generate the prefix
from the real clock at the moment you create it:

```sh
date -u +%Y%m%d%H%M%S      # e.g. 20260901130054
```

**Never use a day-only prefix with a zeroed time** (`YYYYMMDD000000`). Diesel
takes the digits before the first underscore as the migration *version*, so a
day-granularity prefix gives every migration authored on the same day the same
version. Two branches in flight then collide, and the collision does not look
like one: git sees two differently-named directories and merges them cleanly, so
nothing conflicts until the duplicate version reaches a database.

Migrations up to and including `20260728000000` predate this rule and keep their
names — renaming a migration that has already been applied anywhere would orphan
its `__diesel_schema_migrations` row. The rule binds new migrations only.

When you renumber a migration that has not shipped, update every reference to its
version string in the same commit (`grep -rn '<old-version>' docs/ crates/autumn-harvest/`
finds them): the upgrade guide's migration table, the changelog fragment and any
plan or design doc that cites it. Those are how an operator matches a migration
on disk to the note explaining what it does.

### Bound every lock on a hot table

`migration_lock_safety` (issue #1810) gates every new migration in CI's `lint`
job. Set `SET LOCAL lock_timeout = '5s'` before the first lock on a hot table.
Build or drop a hot-table index with `CONCURRENTLY`, or annotate the guarded
build. Read `docs/upgrading/online-migrations.md` before you write a migration.

## Engine Invariants

### `harvest_events` is append-only — the sanctioned exceptions

Workflow history is an append-only log. Replay reconstructs a run by reading
events back in order, so rewriting a stored row is, in general, a way to make a
past run mean something different than it did. Do not add code that mutates
`harvest_events` rows.

Exactly **two** code paths write `harvest_events.event_data` after insert, and
both are sanctioned, narrow, and named here. Anything else is a bug.

1. **PII erasure** — `erase.rs` (issue #495), historically numbered *exception
   #2*. Payload-bearing fields are replaced with the `_harvest_erased`
   tombstone. Terminal executions only, so no resumable history is affected;
   the event `type`, event ids, ordering and timestamps are left intact, so an
   erased history still replays structurally.

2. **⚠️ Codec key re-encryption** — `codec_rotation.rs` (issue #948),
   *exception #3*. A stored payload field's ciphertext is decoded with a retired
   codec key and re-encoded under the active one, in place.

   The scope guarantee that makes exception #3 safe: **only the ciphertext bytes
   inside payload fields change.** The decoded plaintext is byte-identical
   before and after, and the event `type`, variant structure, event ids,
   ordering and timestamps are never touched — so replay determinism is
   unaffected **by construction**, not by convention. That is proven, not
   asserted: `replay_fidelity_is_byte_identical_across_a_sweep` in
   `crates/autumn-harvest/tests/integration/codec_rotation_db_tests.rs` replays a
   fixture history, runs the sweep, replays again, and asserts identical decoded
   histories and `ReplaySucceeded` both times.

   The sweep writes with a compare-and-swap on the row's previous bytes, so it
   always loses a race against exception #1 — re-writing ciphertext over an
   erasure tombstone would resurrect payload data an erasure had just destroyed,
   and the CAS makes that impossible rather than unlikely. A lost CAS is counted
   as unresolved, so the pass re-runs rather than reporting itself complete over
   a row it never converted.

**On the numbering.** Issue #948 and `erase.rs` both described heartbeat
checkpoints in `queue::record_heartbeat` as the *first* exception to this
invariant. That is not accurate: `record_heartbeat` updates
`harvest_task_queue.last_heartbeat_at` / `heartbeat_details` — an in-place
mutation of the **task queue** row, not of the event log. The `#2` / `#3`
numbering above is kept because the issues and their PRs use it, but there are
two `event_data` writers, not three.

The rotation sweep also rewrites `codec_rotation::CODEC_COLUMNS` (issue
#1979). Those tables are not append-only, so that pass is not an exception.
`the_column_sweep_loses_to_an_erasure` proves that it loses to an erasure.

`harvest_entity_state` (issue #2259) is not an exception either. It is a
projection of entity snapshot events. The trigger
`harvest_entity_state_projection_trg` writes it on `INSERT` into
`harvest_events`, so it never rewrites an event.

`harvest_external_outbox_pending` (issue #2724) is not an exception either.
The trigger `harvest_external_outbox_projection_trg` adds a row for each
external request, and a resolution deletes it. The outbox claims read it,
and keep their own resolution check.

If you add another exception, it belongs in this list, with its own scope
guarantee and its own proof.

**Enforcement (issue #1817).** The database enforces the outer rule. The
`harvest_events_append_only_trg` trigger runs `BEFORE UPDATE` on every row:

- `event_data` changes only when the transaction sets
  `harvest.sanctioned_event_rewrite` to `erase` or `codec_rotation`. Each
  writer sets it through `append_only::sanction` and clears it after the write.
- The `type` key inside `event_data` never changes.
- No other column changes, `cohort` included. The check compares whole rows,
  so a new column is guarded by default.

The trigger checks who rewrites `event_data`. It does not check what a writer
changes under `data`. Each exception's scope guarantee is still proven by its
own tests, as listed above.

**`cohort` is guarded too.** Retention relies on it. The sweeper's fast drop
gate assumes that no row's cohort predates its execution. A row moved into an
older cohort can be dropped while its run is still live. Its one writer, `partition::disable_partitioning`, resets it to
the inert `-infinity` on the new flat table before the guard is reinstalled.
That order is load-bearing.

The partition layout changes rebuild `harvest_events` with `LIKE`, which copies
no triggers. `enable_sql`, `migration_plan_steps` and `disable_partitioning`
reinstall the guard, the entity projection trigger and the external outbox
trigger. `operator_triggers` exempts the three by their exact shape. A new
layout path must do the same.

A test fixture that must rewrite a row calls `append_only::with_guard_off`. It
turns off every trigger for one transaction and needs a superuser. Production
code must not call it. The guard stops mistakes. It is not a security
boundary. DELETE and TRUNCATE are not guarded: retention and partition reclaim
need them.

A new sanctioned writer needs a new `EventRewrite` variant, a migration that
adds its value to the trigger, and an entry in the list above.

**The SQLite backend (issue #2031).** Its `harvest_events` has its own guard
in `crates/autumn-harvest-sqlite/src/schema.rs`. Since issue #2945 it keeps
the Postgres rules. It has the same two sanctioned writers: erasure and the
codec rotation sweep. Each one sets its sanction through
`autumn_harvest_sqlite::append_only::sanction`, as a row in
`harvest_event_rewrite_sanction`, and clears it before the commit. Without a
sanction the guard refuses a change of `event_json`. It always refuses a
change of the `type` key or of another column, and an `INSERT OR REPLACE`
over a stored event. Each open deletes a sanction row that a crash left. A
test fixture calls `autumn_harvest_sqlite::append_only::with_guard_off`.

### Agent overlay versions are immutable (issue #2371)

A run can read an overlay version, so a version row never changes. Do not
add code that updates `harvest_agent_overlays`. Put a new version, then
activate it. The trigger `harvest_agent_overlays_immutable_trg` refuses
each `UPDATE`. A second trigger keeps each head row, so no version number
comes back. The SQLite store has the same guards. Only the pointer in
`harvest_agent_overlay_heads` moves, by a compare-and-swap. Each store
validates an overlay with `overlay::apply` before a put and before an
activation. Each move of the pointer adds one row to
`harvest_agent_overlay_activations` in the same transaction (issue #2374).
A rollback reads that row, so never rewrite it. The trigger
`harvest_agent_overlay_activations_immutable_trg` refuses each `UPDATE`.

### The refine policy log is append-only (issue #2394)

The refine policy of a kind is the last row of
`harvest_agent_refine_policies`. Do not add code that updates a row. Set
or reset the policy to add one. The trigger
`harvest_agent_refine_policies_immutable_trg` refuses each `UPDATE`. Only
an operator writes a row. Each store refuses another actor, and a `CHECK`
refuses another author kind. So the refine loop cannot widen its own
gate. `ProfileOverlay` and `AgentOp` refuse each policy key.
`ProposeRequest` refuses each one except `ceilings`, which holds the
resolved ceilings of the recorded read. Only `auto_adopt` writes an
`auto` actor, and the store enforces the stricter of the run policy and
its current policy. The SQLite store has the same guards.

### The swarm logs are append-only (issue #2814)

A swarm member reads the posts of its board after a cursor, and the merge
log is the audit of each gate verdict. So a post and a verdict never change.
Do not add code that updates `harvest_swarm_posts` or
`harvest_swarm_merges`. The trigger `harvest_swarm_guard_immutable` refuses
each `UPDATE` on Postgres. The SQLite board has the same guards, and also
refuses `INSERT OR REPLACE`. A post and a verdict take their `seq` under
the lock of their `harvest_swarm_counters` row, so a cursor never skips one.
Keep that lock in each new writer. A claim fence compares holder and epoch,
never the lease end, as the decision owner fence does.

### Decision owner fence (issue #2249)

[ADR 0009](docs/adr/0009-decision-owner.md) defines owner mode. Issue #2251
builds it. Code for owner mode follows these rules:

- A decision commit takes the generation row, then its owner row
  `FOR KEY SHARE`. It takes the owner row before any execution row, task
  row or advisory lock.
- An owned claim takes its owner row `FOR KEY SHARE SKIP LOCKED` in the
  claim guard, after its task row. It never waits for that row (issue
  #2252).
- The commit compares holder and epoch. A mismatch aborts the whole
  transaction. The commit never checks the lease end.
- An acquisition takes the owner row `FOR UPDATE`, then increments the
  epoch. Never change the epoch with a plain `UPDATE` or an upsert. Neither
  one drains in-flight commits.
- A batch acquisition takes its rows `FOR UPDATE SKIP LOCKED`, in
  ascending partition order. It increments the epoch only on the rows
  that it locked (issue #2296).
- A renewal changes the lease end only. Renewal, release and revoke match
  holder and epoch. A release keeps the epoch.
- A statement on many owner rows locks them in ascending partition order.
- A fenced owner unloads the partition and never retries at the stale
  epoch.
- A commit or an owned claim takes one owner row only. A foreign writer
  takes none.
- A decision transaction fences once. `decision_owner::fenced_scope` marks
  the rest of that transaction as fenced. Wrap only the body after a passed
  fence. A nested fence of the same connection then sends no query (issue
  #2252).
- An acknowledgement never comes from owner memory. It follows a durable
  write.
- The owner decider (issue #2255) takes a workflow task with the owned
  by-execution claim, so no claim gate is skipped. It keeps execution ids as
  hints only. A lost hint costs latency. Its scan finds the row.
- With a DR pin, one statement fences the generation row, then the owner
  row. An append in the fenced scope checks neither row again only when the
  start fence took the same generation row.
- List, search and describe read Postgres, never an owner cache.

`decision_owner_lock_modes_db_tests.rs` proves the lock modes.

## Diesel Table Width

Keep every `diesel::table!` at 32 columns or fewer (issue #2492). Diesel
implements its traits per tuple size, and a cargo feature sets the largest
size. One column over a tier forces the next tier on every crate that builds
diesel, embedders included. The 128 tier does not compile in 8 GB.

`cargo xtask audit diesel-table-width` runs in CI's `lint` job. It fails on a
`table!` over 32 columns, and on a manifest that enables a wider tier. A
table that needs more columns splits over a core and an extension
declaration. Read `crates/autumn-harvest/src/table_split.rs` before you add a column
to `harvest_workflow_executions`, `harvest_task_queue` or `harvest_schedules`.
A new column goes in the extension declaration. Assign it inside an update
of the core table with `SetExt`.

## Ledger Profiles

Every function that sends SQL needs a Ledger profile in `docs/ledger/`
(issue #2364). CI's `lint` job runs `cargo xtask audit ledger-profiles`. It
fails on a query with no profile, and on a profile that no longer matches
its query. When you add, rename or change a query, run the gate. Print a stub
with `--scaffold`, then choose its `driver`. When Ledger measures a query,
set `measured` to the page. Read `docs/ledger/README.md` for the fields.

## Performance Agents

Do not profile the strict replay path again (`WorkflowReplayer::replay_from_events`,
`benches/replay_profile.rs`). Repeated runs found nothing addressable. About 88%
of the instructions are the harness building its own history and payloads, and
the freeing of owned events. The strict matching code is spread over many
functions, each under 6%. `docs/performance-replay.md` records the one fix that
was available. That harness never runs the non-strict `match_activity` path that
ordinary workers use. `docs/performance-match-activity-fanout.md` measures that
path (issue #2330). Pick a different path, and check `docs/performance-*.md`
first so you do not repeat one that is already measured.

## Project Documentation

`CLAUDE.md` holds agent instructions and engine invariants only. Do not park
architecture notes, changelog entries, or a record of shipped work here — those
have homes:

- [`docs/architecture.md`](docs/architecture.md) — workspace layout, crate
  relationships, design decisions, module guide, macro-usage patterns,
  development commands, DB schema reference. Cross-references throughout
  `docs/` and the source comments point at its sections.
- [`docs/shipped-work.md`](docs/shipped-work.md) — the verbatim shipped-work
  record. Two guard suites read it as data, so treat it as load-bearing.
- [`docs/changelog.d/README.md`](docs/changelog.d/README.md) — where a feature
  PR's changelog entry goes (a fragment file, never the shared phase list).
- [`docs/design/README.md`](docs/design/README.md) — where a design record
  (`DESIGN-<issue>.md`), a plan, an ADR or an R&D note goes.

### Never write a document at the repository root

A design record goes in `docs/design/`, not the root. So does any other
planning or scratch document. `cargo xtask audit root-files` fails the `lint`
job on a root file that is not in its allow list. Do not add an entry to
make a document pass. Move the document.

### Keep docs guards from becoming conflict magnets

A docs guard that makes every feature PR edit the same lines makes open PRs
conflict with each other. Two shapes caused this, and both are now banned:

- **A live count in prose.** "68 of the 137 core modules" or "132 migrations"
  changes with almost every PR. State a ratio or a bound, and guard that the
  ratio holds. `sqlite_feasibility_docs` shows the pattern.
- **A hand-written copy of another page.** When the source page changes on
  `trunk-dev`, every open branch ports its own wording, and the ports
  conflict. Mirror the source verbatim and regenerate the mirror with a
  command. Identical ports merge cleanly. `safety_report_docs` shows the
  pattern: run its guards with `UPDATE_DOC_MIRRORS=1`.

When a docs guard goes red on `trunk-dev`, fix it once in a small dedicated
PR. Do not port a hand-written fix into each feature branch.
