# Runbook: Replay Non-Determinism Block (issue #603)

A deploy changed workflow code in a way that makes in-flight executions
**diverge on replay**: the code now generates a different command than the one
recorded in the execution's history. Before issue #603 this terminally failed
every replaying execution. Now the engine **blocks** each affected execution
non-terminally:

- **No terminal event.** No `WorkflowFailed` is appended; the append-only
  history is untouched by the divergent cycle (all of its pending commands are
  discarded).
- **State stays `RUNNING`.** The execution remains re-claimable; the workflow
  task is re-pended with `scheduled_at = now + backoff`.
- **Bounded retry rate.** Backoff is capped-exponential: `5s * 2^n`, ceiling
  **300s** (`BACKOFF_BASE_SECS` / `BACKOFF_CAP_SECS` in
  `crates/autumn-harvest/src/nd_block.rs`). Retries are otherwise **unbounded** — the block is
  rate-limited, not attempt-capped, so a rollback at *any* later time still
  resumes the execution. A permanently diverging history costs one dispatch
  every 150s to 300s, never a hot loop.
- **Jittered re-dispatch.** Each delay is in `[base/2, base]` (issue #1792).
  The seed comes from the execution id. When one deploy blocks many
  executions, they do not re-dispatch together.
- **Diagnostic stamped.** The execution row records `nd_blocked_at` (most
  recent observation), `nd_block_reason` (the divergence error), and
  `nd_block_count` (consecutive blocks — drives the backoff); `search_attrs`
  carries the structured fields `failure_cause=non_determinism`, `expected`,
  `actual`, `event_index`, `workflow_type`, `build_id`.
- **SQLite blocks the same way.** The SQLite runtime has no workflow task.
  It sets `local_retry_at` to the end of the backoff, so a drive runs no
  cycle before it. It stamps the same columns and diagnostic, with no
  `build_id`, because this backend has no build id. See
  `docs/sqlite-backend.md`.
- **Parents are not notified.** A blocked child workflow never delivers
  `ChildWorkflowFailed`; its parent simply stays suspended and resumes when
  the child completes after the rollback.
- **Author errors are unaffected.** A workflow body's own `Err(...)` carries
  no divergence details and still terminates `FAILED` exactly as before. Only
  engine-detected divergence blocks.

## Detect

- **Metric**: `harvest.workflow.nondeterministic_block{workflow, queue}`
  increments on every block entry (alert `harvest_workflow_non_determinism`
  in the starter pack pages on it within one scrape interval). The companion
  detection counter `harvest.workflow.non_determinism{workflow, build_id}`
  (#480) also still fires.
- **Fleet query**:
  ```bash
  GET /api/harvest/workflows?nd_blocked=true
  ```
  Lists every RUNNING execution currently blocked, with the diagnostic columns
  on each row. Composes with the other list filters (`workflow_name=`,
  `no_progress_minutes=`, pagination). The SQLite list serves the same filter
  and the same row fields. It refuses `no_progress_minutes=` with a `400`, so
  use `workflow_name=`, `state=` and pagination there.

## Identify the offending build

For any blocked row, read `search_attrs`:

| Field | Meaning |
|---|---|
| `expected` | what the **currently deployed code** asked for at the divergence point |
| `actual` | what the **recorded history** holds at that position |
| `event_index` | history position of the divergence |
| `workflow_type` | the workflow type — the whole in-flight cohort of this type is affected |
| `build_id` | the worker build that observed the divergence — this is the deploy to roll back |

`GET /api/harvest/workflows/{id}` returns the same fields plus
`nd_block_reason` / `nd_block_count` / `nd_blocked_at` on the embedded
execution object.

**Skipped recorded command (issue #1791).** The deployed code can also stop
before a command that the recorded run issued. For example, a deploy deletes
an activity call or a timer. Then `expected` is `<workflow returned early>` or
`<workflow suspended early>`. `actual` names the skipped event, for example
`ActivityScheduled(send_email)`. `event_index` is its history position. The
replay-diagnosis endpoint below reports the same drift with strict-replay
labels. There, `<workflow returned early>` or `<workflow suspended early>`
appears in `actual`, and `event_index` can differ. Use the block's
`event_index` to choose a reset point.

The engine upgrade alone can surface this case. A run that skipped a
recorded command under an earlier deploy blocks on its next wake. The
`build_id` is then the current build, so a rollback does not help. Reset the
run to before `event_index`, or terminate it.

A block with `expected: <workflow suspended early>` and a `clean` diagnosis
has a different cause. The workflow body awaits non-durable work beside a
durable await, so the cycle suspends before that work ends (issue #1797).
Move that work into an activity. Non-durable work alone does not block: after
2 s it fails the workflow task, and the worker retries the task.

## Diagnose the divergence (issue #614)

To confirm — on demand, for one specific execution — exactly how the
**currently deployed** code diverges from a run's recorded history, replay that
one execution against the registered handler:

```bash
curl -X POST -H 'x-harvest-admin: true' \
  http://<host>/api/harvest/workflows/{execution_id}/replay-diagnosis
```

This is read-only (it appends no events and performs no writes) and admin-gated.
The response verdict is one of `clean` / `diverged` / `workflow_failed` /
`not_registered` / `not_replayable_dag` (all `200`; the diagnosis, not the HTTP
status, carries the answer). For a blocked run the verdict is `diverged`, with a
`divergence` object using the **same vocabulary as the block diagnostic** above.
A skipped recorded command (issue #1791) is the exception, as noted above:

```json
{
  "diagnosis": "diverged",
  "divergence": {
    "kind": "ActivityScheduleMismatch",
    "event_index": 12,
    "expected": "ActivityScheduled(send_email)",
    "actual": "ActivityScheduled(charge_card)"
  },
  "message": "replay diverged from recorded history under current code"
}
```

`expected`/`actual` here mirror the `search_attrs` `expected`/`actual` block
fields (`expected` = what the currently deployed code asked for; `actual` = what
the recorded history holds), so you can cross-check the block diagnostic against
a live replay. Use it to (a) confirm a candidate rollback build makes the run
`clean` (replay the same execution again after deploying the fix — a `clean`
verdict means that build can resume it), and (b) pinpoint the divergence
`event_index` for a reset (below).

The replay runs in **canary** mode, so a *healthy* in-flight run that is simply
parked mid-flight (a `PAUSED`/`RUNNING` run at the frontier of its history, with
no divergence under the current code) correctly returns `clean`, not a false
`diverged` — only a genuine mid-history mismatch reports `diverged`. A terminal
run that was externally sealed *mid-await* (`TIMED_OUT`, or operator
cancel/terminate) likewise returns `clean`: the run replayed its recorded history
faithfully and was killed by an outside force, not by a code divergence. On an
encrypted (#608) or offloaded (#524) deployment the history is decoded/inflated
with the runtime's own codecs before replay, so the diagnosis is accurate rather
than a false `diverged`/`500`.

Verdict caveats: `410` = the run's history is unavailable (pruned by retention,
released on reset, or PII-erased); `408` = the replay exceeded the bounded
`query_timeout` budget — the bound applies to async-yielding replays, and a
workflow that busy-loops synchronously without ever `.await`-ing is out of scope,
exactly as for the live executor (a large but healthy history is not at risk:
the executor suspends only on a parked durable await (issue #1797), never on
a CPU-bound replay of recorded events).

## Roll back

Roll the identified `build_id` back to the last known-good version (or ship a
fix that restores replay compatibility — `ctx.version()` gates, or build-id
routing per `docs/runbooks/safe-deploy.md`, prevent this class of incident
up front).

No Harvest-side action is required: each blocked execution re-dispatches on
its own backoff schedule (≤300s), replays cleanly under the compatible build,
and continues from exactly where it was — zero data loss, no manual reset.

## Confirm resume

- `GET /api/harvest/workflows?nd_blocked=true` drains to empty.
- On a recovered execution, `nd_blocked_at` / `nd_block_reason` are `NULL`,
  `nd_block_count` is `0`, and the six diagnostic keys are removed from
  `search_attrs` (cleared atomically with the first clean cycle's persisted
  outcome).
- The block metric rate returns to zero.

## Behavior while blocked

- **Signals** are durable but not processed until the next backoff
  re-dispatch — worst case one backoff period (≤300s) of added latency. The
  re-dispatch will just re-diverge under the bad build, so early wakes are
  deliberately not honored.
- **Cancel / terminate / pause** all work normally (the state is `RUNNING`).
  They are the escape hatches for an execution you decide not to recover.
  Note: cancel/terminate leave the stale `nd_block*` marker on the closed row
  (the `nd_blocked=true` filter hides non-RUNNING rows). Note: a terminate
  landing in the narrow window between the block transaction's row-lock check
  and its commit can surface as a transient error on that one dispatch cycle
  instead of a graceful no-op (the same pre-existing race any ordinary
  terminal-`Failed` persistence shares) — retried automatically on the next
  poll, it is not a permanent failure.
- **Execution timeout** (#243) still applies: a blocked execution whose
  `deadline_at` elapses is timed out terminally by the scanner. If a long
  rollback is expected, consider whether affected runs carry tight execution
  timeouts.
- **Sticky affinity is cleared** on block, so the re-dispatch can be claimed
  by any worker — including one already running the rolled-back build during
  a mixed-fleet rollout. SQLite has no sticky affinity. One driver runs every
  cycle of its file.

## Escalation: reset-from-history

Rollback is the fix for the overwhelming majority of divergences (the replay
fails while re-checking the recorded prefix, before anything new is written).
Two cases need the reset API (#148/#538) instead:

1. **Rollback impossible** (the old build cannot be restored).
2. **Still blocked under the rolled-back build**: if the divergent build's
   decision cycle appended inline events (e.g. a local-activity batch) *before*
   diverging, the old code may now diverge against those events. `nd_blocked_at`
   keeps re-stamping with `build_id` of the rolled-back build — that is the
   signal for this case.

```bash
POST /api/harvest/workflows/{execution_id}/reset
```

Reset to an event index before the divergence (`event_index` in the
diagnostic), which forks a fresh run from the compatible prefix. The full
request body (`reset_to_event_id`, required `reason` and `operator_id`,
`signal_reapply`) is in `docs/api-contract.json` under this path; the worked
CLI walkthrough — dry-run first, then commit — is
[README.md § Resetting a workflow after a bad deploy](../../README.md#resetting-a-workflow-after-a-bad-deploy).

## Prevention (complementary, not replaced by this safety net)

- CI replay gate: `WorkflowReplayer` fixtures (#250).
- Pre-deploy canary over live histories (#512).
- `ctx.version()` gates for intentional logic changes (DD-3).
- Build-id routing so old executions only run on compatible builds (#171,
  `docs/runbooks/safe-deploy.md`).
