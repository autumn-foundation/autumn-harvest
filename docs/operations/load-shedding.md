# Automatic load shedding (issue #1794)

The manual admission gate (issue #377) is an operator switch. Load shedding
is an automatic gate. It refuses new workflow starts on a queue while that
queue has an old backlog. A refused caller gets `429 Too Many Requests` with
a `Retry-After` header, so it can slow down. The manual gate answers `503`, so
a caller can tell overload from an operator halt.

Load shedding is opt-in per queue. A deployment with no policy runs no
sampler and no extra SQL.

Load shedding runs on Postgres and on SQLite. The two backends share the
policy, the state machine, the `429` body and the audit rows. See
[SQLite](#sqlite) for the parts that differ.

Shedding acts at admission. Inside the queue, the claim order also favors
running workflows over new starts. See [`claim-order.md`](claim-order.md).

## Signal

The signal is the **age of the oldest claimable `PENDING` task** on the
queue. This is the value of the `harvest.queue.oldest_pending_age` gauge.
The query is `queue::oldest_pending_ages`. It counts only tasks that a worker
may claim now. Paused queues, paused executions, saturated concurrency keys
and empty rate-limit buckets do not count.

A background sampler reads the signal every `sample_interval`. It reads every
physical shard pool at the same time and keeps the maximum age per queue. A
configured queue with no claimable task has age 0.

Schedule-to-start p99 is not a signal in this version. No central histogram
of it exists.

## Trip and clear conditions

Each queue has a `LoadShedPolicy` with `trip_age`, `clear_age` and
`retry_after`. The policy requires `0 < clear_age < trip_age` and
`retry_after > 0`.

| State | Sample | Next state |
|-------|--------|------------|
| admitting | `age >= trip_age` | **shedding** (trip) |
| admitting | `age < trip_age` | admitting |
| shedding | `age <= clear_age` | **admitting** (clear) |
| shedding | `age > clear_age` | shedding |

The gap between the two thresholds is the hysteresis. A queue that drains to
just under `trip_age` stays shed until its age falls to `clear_age`.

### Fail open

The gate fails **open**. This is the opposite of the manual gate.

- A sampler tick with any shard read failure changes no state.
- A sample whose reads run longer than two sample intervals counts as a
  failure.
- The audit writes of one sample share one bound of one sample interval.
- The gate ignores a state older than four sample intervals. It then admits
  starts. The bound is a budget: the read bound, the audit bound and one
  interval of scheduling slack. A slow audit batch followed by a slow read
  therefore leaves the state fresh, and the gate does not fail open during
  the saturation it exists to handle.
- After such a gap, a shedding queue sheds again only at `trip_age`. That is
  a new trip.

A protective heuristic must not cause an outage when its own input is gone.

### Replicas

Each replica runs its own sampler against the same database. Replicas can
trip up to one sample interval apart. A replica that starts during an
incident admits starts until its own samples reach `trip_age`.

## What is shed

The start primitive checks the manual gate and then the shedder at one
point. At that point it decides to **create** a new execution. Only
`GateMode::Check` callers reach this check. The gate sheds these requests:

- `POST /workflows/{workflow_name}/start`: plain, keyed and auto-id starts.
- The same route for a throttled workflow. A deferred start never reaches
  the start primitive, and its later fire is exempt. So the throttle checks
  the shedder itself, right before it writes a fresh pending row. A retry
  that attaches to its pending row is not shed.
- `POST /workflows/{workflow_name}/signal-with-start` when no run exists.
- `POST /workflows/{workflow_name}/update-with-start` when no run exists.
- `POST /workflows/batch_start`. Each shed item is a per-item `rejected`
  result whose `error` starts with `load shed on queue`. An atomic batch whose
  only rejections are sheds answers `429` with `Retry-After` and inserts
  nothing. An atomic batch with a manual-gate block keeps its `409`.
- The queue can trip while an atomic batch starts its items. The batch then
  stops at the shed item and answers `429` with `Retry-After`. Items started
  before it stay started, as for any other atomic start failure.
- `POST /workflows/{id}/rerun`.

A start that both gates match gets the manual gate's `503`.

## Exemptions

The gate never sheds these requests:

- A signal, update, query, cancel or terminate on an existing run.
- A start that attaches to an existing run, for example a repeated
  `workflow_id` under `allow_duplicate`.
- Signal-with-start and update-with-start when the run exists.
- Continuations: workflow retry, continue-as-new, child start, reset.
- Internal producers: scheduler, completion triggers, outbox relay,
  debounce, throttle and event-batch scanner fires, transactional starts.
  They cannot act on `Retry-After`. The manual gate still applies to them.
- Operator triggers: DAG trigger, schedule trigger and schedule backfill.
- Debounce and event-batch HTTP arrivals. They coalesce into one start.

## Response

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 5
Content-Type: application/json

{
  "error": "load shed",
  "queue": "default",
  "oldest_pending_age_secs": 312,
  "retry_after_secs": 5
}
```

`Retry-After` is `retry_after` rounded up to whole seconds. The minimum is 1.
A shed start writes no execution, event or task row.

## Configuration

```rust
use std::time::Duration;

use autumn_harvest::HarvestBuilder;
use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy};

fn build() -> Result<(), Box<dyn std::error::Error>> {
    let policy = LoadShedPolicy::new(
        Duration::from_secs(300), // trip_age
        Duration::from_secs(60),  // clear_age
        Duration::from_secs(5),   // retry_after
    )?;
    let config = LoadShedConfig::new()
        .with_sample_interval(Duration::from_secs(5))
        .queue("default", policy);
    let _built = HarvestBuilder::new().load_shed(config).try_build()?;
    Ok(())
}
```

`HarvestPlugin` has the same method: `HarvestPlugin::new().load_shed(config)`.

The default `sample_interval` is 5 seconds. The minimum is 1 second. The
maximum is 1 hour. `with_sample_interval` clamps a value outside that range
to the nearest bound. The upper bound keeps every sampler timer deadline
finite, so an oversized value cannot stop the sampler.

## Observability

| Signal | Kind | When |
|--------|------|------|
| `harvest.load_shed.active{queue}` | gauge | 1 while the queue sheds, 0 otherwise. The sampler sets it on every tick, also after a failed read. |
| `harvest.load_shed.rejected{queue}` | counter | One per shed start or shed batch item. |
| `load_shed.trip` audit row | audit | The queue trips. |
| `load_shed.clear` audit row | audit | The queue clears. |

Each audit row has these values:

- `actor`: `system`.
- `source`: `api`. The table accepts only `api`, `cli` and `ui`.
- `route_or_command`: `background.load_shed_sampler`.
- `target_type`: `queue`. `target_id` is the queue name.
- `error_summary`: the sampled age, for example `oldest pending age 312s`.

Each replica writes its own trip and clear rows. A failed sample logs a
warning and writes no row.

## Choosing thresholds

- Set `trip_age` above the normal oldest-pending age at peak load.
- Set `clear_age` well below `trip_age`. Half or less is a good start.
- Set `retry_after` near the time the queue needs to drain from `trip_age`
  to `clear_age`.
- Keep `sample_interval` well below `clear_age`.
- Replay a recorded trace of backlog ages with `shed_tape` before you ship
  the thresholds. See
  [Policy tapes](../dag-and-retry-analyses.md#shed-tape-shed_tape).

## SQLite

`HarvestPlugin::load_shed` turns load shedding on for a SQLite app too. The
policy, the thresholds, the hysteresis, the stale bound and the timeouts
are the same. The `429` body, the `Retry-After` header, the metrics and the
audit rows are the same.

**Signal.** `SqliteReader::oldest_pending_ages` reads one Harvest file. It
counts the tasks that a process may take now: `PENDING` rows and market
rows that wait for a claim. It applies the claim gates of the file: due,
inside the close deadline, not paused, run not paused, concurrency key
below its cap and a rate bucket with a token. An activity with a circuit
breaker skips the rate gate, as on Postgres. The age runs from the later of
the due time and the schedule time of the task.

**Sampler.** The plugin runs one sampler in each process that drives a
file. Each sample reads every Harvest file: the control file, each slot
file, and with per-tenant Harvest each tenant file that the process drives.
It keeps the maximum age of each queue. A tenant file that closes during a
sample drops out of that sample. A closed tenant file is not read until a
start or a wake opens it again. In a slot
fleet with many hosts, the owner of a slot of another host answers its
read. So each process sees the backlog of the whole app, as each Postgres
replica reads every shard pool. A file that cannot be read fails the
sample, and no state changes. A front process drives no file, so it runs
no sampler. The owner of the slot sheds the starts that the front sends.

**Audit rows.** The sampler writes the `load_shed.trip` and
`load_shed.clear` rows to the audit store of the control file, with the
Postgres actor, route and summary.

**Start paths.** The same routes shed as on Postgres: the start route
(plain, keyed and throttled), `signal-with-start` and `update-with-start`
when they create a run, `batch_start`, re-run and fork. The check runs in
the start transaction, after the manual gates. So a start that a gate
blocks still gets `503`. An atomic batch of shed items gets `429` with
`Retry-After`. An atomic batch where a gate also blocks an item gets the
gate conflict, with each refused item named, as on Postgres. Starts from inside the engine never shed: schedules,
completion triggers, webhook and connector triggers, agent tools and
the fire of a held start.
