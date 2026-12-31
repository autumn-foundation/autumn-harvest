# Upgrading Harvest

This page states the rolling-deploy contract (issue #1828). It tells you
which versions can run side by side, and in which order to upgrade.

Each release also has its own guide:

- [0.11.0 to 0.12.0](0.12.0.md)
- [0.10.0 to 0.11.0](0.11.0.md)
- [0.9.0 to 0.10.0](0.10.0.md)
- [0.8.0 to 0.9.0](0.9.0.md)
- [0.7.0 to 0.8.0](0.8.0.md)
- [0.6.0 to 0.7.0](0.7.0.md)
- [0.5.0 to 0.6.0](0.6.0.md)
- [0.4.0 to 0.5.0](0.5.0.md)

Some changes have their own guide:

- [`chrono` to `jiff`](chrono-to-jiff.md): the date and time types of the
  public API ([ADR 0018](../adr/0018-jiff-date-and-time.md)).
- [`autumn-web` 0.12](autumn-web-0.12.md): the minimum `autumn-web`
  version, and post-quantum key exchange on inbound TLS.
- [`autumn-web` 0.11](autumn-web-0.11.md): the `autumn-web` 0.11 bump, and
  Harvest runtimes as Autumn background tasks.
- [Eager activity start](eager-activity-start.md): a decision starts its
  activities on the same worker, ahead of the queue.
- [Code schedules in slot mode](sqlite-slot-schedules.md): the first boot
  in SQLite slot mode moves each code schedule off the control file, onto
  its slot file (issue #2949).
- [Agent answer routes](agent-answer-routes.md): a generic signal route
  refuses an agent answer, which moves to the answer route of its kind
  (issue #2972). It ships in 0.12.0.
- [Agent tool calls with an unknown outcome](agent-unknown-outcome.md): the
  changes of phase 2 of issue #2972, such as `ErrorKind::Refused`. It ships
  in 0.12.0.
- [Compensation of agent writes](agent-compensation.md): the changes of
  phase 3 of issue #2972, such as the undo source and the lift of the class
  clamp. It ships in 0.12.0.
- [Imported MCP tools and export hints](agent-mcp-import.md): the changes
  of phase 4 of issue #2972, such as the manifest of imported tools and the
  new fields of `WorkflowInfo`. It ships in 0.12.0.
- [The write ledger of agent writes](agent-write-ledger.md): the changes
  of phase 5 of issue #2972, such as the migration of the ledger tables
  and the marker row that erasure writes. It ships in 0.12.0.

Read [Lock-safe online migrations](online-migrations.md) before you write a
migration.

In this page, **N** is the release that you deploy. **N-1** is the minor
release before it, for example `0.6` for `0.7`. Patch releases of one minor
version follow the same rules.

---

## Support window

Harvest is at 0.x. A minor release can change the API and the schema.

- The newest minor release gets bug fixes and security fixes, as patch
  releases.
- An older minor release gets no fixes after the next minor release ships.
  To get a fix, upgrade to the newest minor release.
- Upgrade one minor release at a time. Each hop has its own guide above.
- N-1 gets no fixes. It runs beside N only during a rolling deploy. See
  [Supported version skew](#supported-version-skew).

[`SECURITY.md`](../../SECURITY.md) applies the same window to security
fixes. Version 1.0 gets a longer window.
[`docs/releasing.md`](../releasing.md) gives the release steps.

## Supported version skew

During a roll, N-1 and N run together on one database. They share the
queues and they finish each other's runs. Harvest supports no other pair. Do
not run N-2 with N.

| Process | Schema of N-1 | Schema of N |
|---|---|---|
| Worker, starter or API server of N-1 | Supported | Supported |
| Worker, starter or API server of N | Not supported | Supported |

A starter is any process that starts, signals or cancels a run. It writes
events too, so it follows the same rules as a worker.

The engine does not refuse the schema of N-1. Outside `dev`, a process with
pending migrations logs a warning and starts. So gate the deploy on
`harvest migrate status --check`. See [Rolling deploy order](#rolling-deploy-order).

## Schema changes: expand, then contract

A migration either expands or contracts the schema.

- **Expand.** The change adds something. Old code does not see it. Examples:
  a new table, a nullable column, a column with a default, a new index, a
  wider check constraint.
- **Contract.** The change removes or narrows something. Old code can fail.
  Examples: drop or rename a column or table, narrow a type, add `NOT NULL`
  without a default, narrow a check constraint.

The rules:

1. Release N contains expand migrations only.
2. A contract migration ships at least one minor release after the last
   release that reads or writes the object. If N stops using a column, N+1
   can drop it. N cannot.
3. A new trigger or constraint must accept every write that N-1 makes. If
   it cannot, this page names the N-1 operation that fails, and the
   operator must not run that operation during the roll.
4. Each migration bounds its locks. See
   [online-migrations.md](online-migrations.md).

Do not run `down.sql` to roll back a deploy. Roll back the binaries only.
N-1 runs on the schema of N, so the schema can stay.

## Event and codec formats

Workflow history is the long-lived data. Replay reads it back in order. So
each version must read the history that the other version writes.

- **N reads N-1.** N decodes each `WorkflowEvent` variant and field that N-1
  writes. Never remove a variant or a field that N-1 writes.
- **N-1 reads N.** N must not write a new event variant, a new required
  field or a new payload envelope by default. Make the new form readable in
  one release. Write it by default in a later release, or behind an opt-in
  that the operator turns on after the roll.
- **Fleet gates.** `activate_codec_key` refuses a new codec key until each
  live worker advertises that it can read the keyed envelope (issue #1244).
  Use a gate like this for a new format when you can.

### Known limits for 0.6 and 0.7

These 0.6 and 0.7 behaviors break the contract. Avoid each one during the
roll.

- **Payload codecs.** A 0.6 worker does not apply the codec that you set
  with `HarvestBuilder::payload_codec`. It writes plain payloads, and it
  fails a run when it reads an envelope. A 0.7 worker writes envelopes. So
  with a codec, do not run 0.6 and 0.7 workers together. Stop each 0.6
  worker, then start the 0.7 workers. A 0.7 worker reads the plain history
  that 0.6 wrote. You cannot roll back to 0.6 after a 0.7 worker writes.
- **Escaped envelopes.** With no codec, 0.7 writes a nested envelope
  (issue #1253) when a payload already has the shape of an envelope. A 0.6
  worker does not detect it. It gives the wrapped object to the workflow as
  data, so the run gets wrong output with no error. No fleet gate covers
  this case.
- **PII erasure.** 0.7 adds the append-only guard on `harvest_events`
  (issue #1817). The erasure of 0.6 does not set the sanction, so the
  trigger refuses it with a database error. The transaction rolls back, so
  no data changes. During the roll, run erasure from 0.7 only.
- **Rate-limit bucket GC.** The 0.7 retention sweep deletes idle rate-limit
  buckets. A 0.6 enqueue does not lock the bucket, so the sweep can delete
  it under a 0.6 task. That task then waits until another enqueue for the
  same key. During the roll, call
  `RetentionConfig::without_rate_limit_bucket_gc()` on 0.7.
- **Audit retention.** 0.6 retention deletes audit rows older than the
  cutoff, also rows that 0.7 has not exported yet. Configure an audit export
  sink after the roll, or set the 0.6 `audit_retention_days` to `0`.
- **API token scopes.** A 0.6 API server reads an `admin` token as `read`.
  It also lets a `mutate` token reach admin routes (issue #1803 is 0.7
  only). Mint `admin` tokens after the roll.
- **Codec key rotation, shard rebalancing, DR fencing and
  `harvest partition enable`.** 0.6 does not know these features. Start
  them after the roll. The codec fleet gate above enforces this for key
  rotation.

### Known limits for 0.7 and 0.8

These 0.8 behaviors break the contract. Avoid each one during the roll.

- **Non-cancellable blocks (issue #1984).** A cancel that finds an open
  `ctx.non_cancellable` block writes the new `WorkflowCancelRequested`
  event. A worker of an earlier version cannot read it. Only a run whose
  code calls `ctx.non_cancellable` gets the event, and that code needs the
  new version. Deploy such code after the roll. A rollback strands a run
  that already holds the event, so finish or terminate those runs first.
- **Session drop release (issue #2193).** A 0.8 run that drops a `Session`
  before `complete()` records a reserved release activity. A 0.7 worker
  cannot run it. If that worker hosts the session, it fails the run. A 0.7
  replay of that history reports non-determinism. So upgrade every worker
  before a workflow drops a session, and do not roll back after a release
  is recorded. See
  [0.8.0 §1.11](0.8.0.md#111-a-dropped-session-releases-its-slot).

### Known limits for 0.9 and 0.10

These 0.10 behaviors need care during the roll.

- **Process roles (issues #2477 and #2478).** A 0.10 `AUTUMN_ROLE=web`
  replica runs no worker, no scheduler and no retention janitor. A 0.9
  `web` replica runs all three. So the worker capacity of the fleet falls as
  the `web` replicas roll. Add `worker` replicas first, or set both switches
  to `true` on the `web` replicas. See
  [0.10.0 §1.3](0.10.0.md#13-a-web-replica-runs-no-worker-and-no-scheduler--behavior-change).
- **Run-default overrides (issues #2406 to #2409).** A 0.9 process refuses
  the new `PATCH` fields with a `400`. It starts and retries runs with the
  code values. If it clears the last other field of a row, it deletes the
  row, the new fields included. Set a new field after the roll, and send no
  `PATCH` to a 0.9 process once one is stored.
- **Schedule retry source (issue #2409).** A 0.9 worker that retries a run
  started from a schedule's own retry policy drops the
  `_harvest_retry_source` mark. A retry override then applies to that chain.

### Known limits for 0.10 and 0.11

These 0.11 behaviors need care during the roll.

- **Role capabilities (issue #2480).** `autumn-web` 0.10 refuses the
  `capabilities` key of a `[roles.<name>]` preset, so a 0.10 process does
  not boot with it. Add the Harvest capabilities after the roll. See
  [`autumn-web` 0.11](autumn-web-0.11.md#4-deploy-order).
- **Schedule override reshard (issues #2413 and #2602).** A 0.10 process
  writes a schedule override without the floor of
  `harvest_schedule_override_receipts`. Let each pending shard move end
  before the roll. Change no override and no shard routing until no 0.10
  process runs.
- **Claim slots (issue #2421).** A 0.10 worker takes no claim slot, so a
  mixed fleet can pass the cap. Set the cap after the roll, on every
  worker.
- **Agent features.** A 0.10 worker cannot decode the new strategies, the
  new refusals and the `ReloadProfile` op. Turn them on after the roll. A
  0.10 worker also does not register the new agent activities. A 0.11 run
  uses some of them with no opt-in: a gated tool call runs
  `agent_approval_notice`, a new `agent_refine` run opens the adoption gate,
  and an erase counts the stores. So upgrade every worker that hosts agent
  workflows or agent activities before a new agent run starts. See
  [0.11.0 §3](0.11.0.md#3-rolling-deploy-turn-on-new-features-after-the-roll).

### Known limits for 0.11 and 0.12

These 0.12 behaviors need care during the roll.

- **Post-quantum-only inbound TLS (issue #2868).** `autumn-web` 0.11 does
  not know `[server.tls] key_exchange`. Set it after the roll. See
  [`autumn-web` 0.12](autumn-web-0.12.md#4-deploy-order).
- **Batch claim (issue #2693).** A 0.12 worker takes up to 8 rows in one
  claim, and a 0.11 worker takes one. So the new workers take a larger
  share of a burst until the roll ends.
- **Reserved signal names (issue #2972).** A 0.11 process accepts an agent
  answer on a generic signal route. Move the clients to the answer routes
  only after the roll.
- **Agent features.** A 0.11 worker does not ask the patch
  `agent_unattended_turn`. A 0.12 heartbeat tick or follow-up records it
  with no opt-in, so a 0.11 worker that replays the run diverges. A 0.11
  worker also does not register the new agent activities. So upgrade every
  worker that hosts agent workflows or agent activities before a durable
  agent runs on 0.12. See
  [0.12.0 §3](0.12.0.md#3-rolling-deploy-turn-on-new-features-after-the-roll).
- **Cron patterns (PR #2963).** Croner 5 refuses some patterns that croner
  4 parsed. A 0.12 process stops firing a stored schedule with one. Fix
  each such pattern before the roll. See
  [0.12.0 §1.16](0.12.0.md#116-cron-patterns-parse-with-croner-5--behavior-change).
- **Imported MCP tools (issues #3054 to #3067).** Phase 4 adds no patch
  id. A 0.11 worker drops the entry digest of an imported call, so it runs
  the call with no digest check. Register an imported tool in an `Enforce`
  run only after the roll. See
  [the drain](agent-mcp-import.md#drain-before-an-imported-tool-in-an-enforce-run).
- **Write ledger (issues #3070 to #3077).** A 0.11 process writes no ledger
  row, and its erasure does not destroy the digest key of a run. Turn the
  ledger on after the roll. See
  [the write ledger guide](agent-write-ledger.md#turn-it-on-after-the-roll).

## Rolling deploy order

1. Read the guide for N. Make the changes that it asks for.
2. Apply the migrations of N while N-1 runs. Run the app binary of N once
   with `AUTUMN_MIGRATE=1`, as
   [Migrations](../getting-started/10-operations.md#migrations) shows. The
   `autumn migrate` command does not apply them. For a
   split or external Harvest database, also install the `harvest` CLI of N,
   then run `harvest migrate run` on
   each shard database, with `--include-dir` for the plugin migrations. See
   the [0.6.0 guide](0.6.0.md#split--external-mode-still-applies-its-own-harvest-migrations).
3. Gate the deploy on `harvest migrate status --check`, with the same
   `--include-dir`. Use the CLI of N. The CLI of N-1 does not know the
   migrations of N. Run the gate where the `Cargo.lock` of N is. An older CLI
   then exits `2`. Without that file, it exits `0` while they are pending. See
   [Install the `harvest` CLI](../getting-started/10-operations.md#install-the-harvest-cli).
4. Replace the N-1 processes with N processes, in any order and at any
   speed. Runs in flight continue on N. A known limit above can require a
   different order.
5. Do not use a feature that is new in N until no N-1 process runs.
6. Finish the roll before you apply the migrations of N+1.

To roll back, replace the N processes with N-1 processes. Keep the schema.

## How CI proves the contract

The `mixed-version-smoke` job in `.github/workflows/ci.yml` runs
`cargo xtask dev run-mixed-version-smoke`. The command does these steps:

1. It finds N-1: the highest `vX.Y.Z` tag of an earlier minor version.
2. It builds the smoke worker in `scripts/mixed-version-smoke` against this
   tree and against N-1. Each build uses the `Cargo.lock` of its tree.
3. It applies the migrations of N.
4. **Roll forward.** N-1 starts the runs and runs their first step. N-1
   stops while the runs wait on a durable timer. N finishes the runs.
5. **Roll back.** The same steps in the other direction: N starts the
   runs, and N-1 finishes them.
6. **Mixed fleet.** N-1 and N poll the same queue at the same time.
7. **Codec.** Steps 4 to 6 again, with the test payload codec installed in
   each worker. For 0.6, only the roll forward runs. See the known limits.

Each run executes an activity, waits on a timer and executes a second
activity. Each activity returns the label of the binary that ran it.

- In a roll, the check asserts which version ran each step.
- In the mixed fleet, the check asserts that each version ran at least one
  step.
- With the codec, the check asserts that the `WorkflowCompleted` event
  holds an envelope that decodes to the run output.

Run it on your machine:

```sh
git fetch --tags
DATABASE_URL=postgres://postgres:postgres@localhost:5432/mvsmoke \
  cargo xtask dev run-mixed-version-smoke
```

The command drops and recreates the `public` schema of that database. Set
`MV_SMOKE_PREVIOUS` to test against another tag.

When the API of N-1 differs from this tree, a cargo feature in
`scripts/mixed-version-smoke/src/compat.rs` selects the old form. Delete
the feature when no supported N-1 needs it.

The smoke workload covers starts, activities, durable timers, replay and
the codec envelope. It does not cover signals, child workflows, schedules,
erasure, retention or key rotation. A change to one of those needs its own
mixed-version reasoning in review.

`cargo xtask audit mixed-version-contract` runs in the `lint` job. It fails
when this page loses a section, or when the job or the smoke command goes
missing.
