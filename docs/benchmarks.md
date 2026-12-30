# Harvest end-to-end benchmarks

Harvest publishes two performance artifacts besides this page: the replay CPU
budget (issue #135: a 10 000-event history replays in under 200 ms; the bench's
history is 10 001 events) and the
task-claim microbenchmark with its CI-gated p50 budget (issue #786,
[`performance.md`](performance.md)). Both are *component* numbers. Neither
answers the question an evaluating architect asks first:

> How many workflows per second does this thing actually do, end to end, and at
> what latency?

This page answers it, and ships the harness so you can check the answer on your
own hardware in one command.

For commit throughput with concurrent `pg_notify` writers (issue #1796), see
[`benchmarks/notify-commit.md`](benchmarks/notify-commit.md).

> **These are reference-machine numbers, not an SLO.** They were taken on one
> box, with one Postgres configuration, at one load level, all documented below.
> Your CPU count, your `shared_buffers`, your durability settings, your workflow
> shape and your worker concurrency all move them, and some of them move them by
> more than an order of magnitude. Reproduce them on your own hardware before
> designing against them — the whole suite is in the repo precisely so you can.

## What is measured

Four scenarios, each run at **1 shard**, **2 shards** and **4 shards**.

| id | headline | what it means |
|:--|:--|:--|
| `throughput` | sustained workflows completed/sec | a canonical **3-activity** workflow, run under a bounded closed loop |
| `dispatch_latency` | activity dispatch p50/p99 | `harvest_task_queue.created_at` (the activity was scheduled) → the activity handler's first line |
| `signal_roundtrip` | signal round-trip p50/p99 | an HTTP signal request leaving the client → the workflow's own code resuming past `wait_for_signal` |
| `replay_throughput` | replay events/sec | the issue #135 history (10 001 events), in memory |

Two opt-in arms measure capacity under an open loop: `capacity_noop` and
`capacity_canonical`. They are not part of the matrix above. See
[Capacity under an open loop](#capacity-under-an-open-loop).

### Headline numbers, v0.8.0

Four logical CPUs, Postgres 16.15, durability off, one worker per shard. The
full environment, the per-cell notes and the verbatim run output are in
[`benchmarks/results-v0.8.0.md`](benchmarks/results-v0.8.0.md).

| scenario | metric | 1 shard | 2 shards | 4 shards |
|:--|:--|--:|--:|--:|
| `throughput` | workflows/sec | 52.91 | 48.14 | 50.90 |
| `dispatch_latency` | p50 ms | 6.89 | 10.68 | 25.35 |
| `dispatch_latency` | p99 ms | 12.11 | 22.93 | 49.73 |
| `signal_roundtrip` | p50 ms | 11.36 | 15.55 | 25.69 |
| `signal_roundtrip` | p99 ms | 80.38 | 81.96 | 85.03 |
| `replay_throughput` | events/sec | 9 571 608.09 | 9 591 638.46 | 9 058 597.83 |

**The closed-loop `throughput` cell is latency-bound.** It holds 32
workflows in flight per shard. Its rate is that population divided by the
workflow latency. It does not say how many workflows one Postgres can run.
[Capacity under an open loop](#capacity-under-an-open-loop) measures that.

Read these four points with the table:

* **This is a different host from 0.7.0, and this host is faster.** A
  same-box control, linked from the results file, runs the 0.7.0 suite on
  this host. There, 0.7.0 reads 33.61 workflows/sec at one shard, against
  15.46 on its own host. On the same host, 0.8.0 is 57% above 0.7.0 at one
  shard, 20% above at two and 23% above at four. No control run was within
  the 10% bar, so treat that comparison as rough.
* **Dispatch and the signal p50 fell; the signal p99 did not.** The 1-shard
  dispatch p50 is 6.89 ms against 12.60 for 0.7.0 on this host. The signal
  p50 is 11.36 ms against 43.04. The signal p99 stays at 80 to 85 ms. Two
  claim loops (#2106), the leader wake (#2418) and poll before settle (#2422)
  all change these paths. The results file says what this suite can and
  cannot attribute.
* **The box was quiet.** The replay control spread **5.6%**, inside the 10%
  bar. On four cores, a concurrent build once moved a published latency by
  more than 10x. Check your own run's noise-control section before you
  compare anything.
* **Sharding bought nothing on this box.** One shard with two claim loops
  already keeps the four cores busy. Four shards share them with four
  Postgres clusters and the harness. See
  [what the shard sweep can and cannot show](#what-the-shard-sweep-can-and-cannot-show).

### Reading this next to another engine

Before putting `52.91 workflows/sec` next to a number from another
durable-execution engine's own page, two things make that comparison
misleading on their own — independent of which engine comes out ahead.

**The unit is not the same.** This page's headline counts whole workflows.
Other engines often publish a per-transition, per-action, or per-step figure
instead. The canonical workflow this page measures is claimed off
`harvest_task_queue` **7** times per completed run: the workflow task is
claimed once to start the run, then once more each time an activity
completes and wakes it (three activities, so four workflow-task claims in
total), plus one claim per activity task (three). These numbers were taken
with the [eager activity start](operations/eager-activity-start.md) off. A
default worker has it on, and it then starts most activities with no claim.
A claim is a dispatch —
a worker picking up and running a queued row — not a count of distinct rows;
the workflow task keeps one row for the whole run, reused through park and
wake updates, and gets claimed four times from it. So a number in this
page's unit is smaller than the same physical work counted the other way by
roughly that factor. Multiply a `workflows/sec` cell by **7** for a rough
per-dispatched-task rate in a shape closer to what a per-transition or
per-action page publishes. That reading is derived from the measurement
below, not a second measured result.

**The configuration is a floor, not a ceiling.** The three database-backed
scenarios — `throughput`, `dispatch_latency`, `signal_roundtrip` — are
latency-bound below, by choice: a 25 ms poll interval, one worker per shard,
and four logical CPUs shared with Postgres and the load generator — see
[the configuration these numbers were taken at](#the-configuration-these-numbers-were-taken-at).
`replay_throughput` is exempt: it runs entirely in memory as this page's
noise control, so none of that configuration bounds it. Little's law on the
`throughput` scenario's 1-shard cell — 32 workflows in flight ÷ 52.91/sec ≈
0.60 s
end to end per workflow — bounds how long a workflow spends in the system.
It says nothing about how that time splits between dispatch waiting,
database work, and worker execution; this suite does not instrument that
split for the throughput scenario itself. Adding workers, or giving Postgres
its own cores, moves the number, and neither is an architectural change. The
poll interval is not as direct a lever as it looks: with LISTEN/NOTIFY wired,
as it is here, a successful notification wakes a worker at once, regardless
of the configured interval. Since issue #2422 the worker polls first. It
sleeps the 50 to 75 ms settle only after an empty poll. Before 0.8.0 every
notification slept the settle first. Since issue #2653 a notification in
the settle cuts it once, and the worker polls at once. See
[`performance-notify-cuts-settle.md`](performance-notify-cuts-settle.md).
A worker claiming tasks back to back
under load never waits at all. The interval mainly bounds a *missed*
notification, per
[the configuration these numbers were taken at](#the-configuration-these-numbers-were-taken-at).

Neither point says whether Harvest is faster or slower than anything else.
This suite still runs no competitor, and a competitor's own published figure
would carry accuracy and staleness this project cannot vouch for. A comparison
worth trusting re-runs both engines on the same hardware, which is why this
suite ships in the repo — see [Reproducing](#reproducing).

**Such comparisons have now been run on this page's own workflow, and
Harvest lost them.** They are reported in the assay ledger rather than here.
The engine is deliberately not named on this page: issue #1309's acceptance
criterion is that no competitor figure appears on it, and
`benchmarks_docs.rs` enforces that. See [the assay ledger](assays/README.md):
entries 11 and 14 are the cross-engine runs, and entry 10 compares harvest's
own modes. Entry 14, the 0.7.0 rerun, is the current one. The ledger links
its report without this page naming the engine. Each entry
carries its pre-registration, which fixed in advance what its numbers may not
be read to mean.

Two things from entry 14 bear on this page's own numbers:

* **Backlog depth decides the default mode's throughput on 0.7.0.** The
  Postgres claim path fell from 13.90 to 4.00 workflows/sec between a
  250-row and a 2,000-row backlog. The claim-path fix (#1971) holds it at
  21.1 to 22.1 at every depth. This page's closed loop keeps the backlog
  shallow on purpose, so it does not show the collapse.
* **The claim loop looks like the ceiling.** In every harvest run of entry
  14, the worker spent 91% to 99% of its wall time inside a claim. That fits
  one claim in flight at a time, with throughput set by the claim latency.
  This reading is post hoc, not a registered line.
  Issue #2106 acted on it: since 0.8.0 a worker runs two claim loops by
  default. The 0.8.0 headline above includes that change.

### Results by release

Each release's numbers are kept, not overwritten:

* **0.6.0** — [`benchmarks/results-v0.6.0.md`](benchmarks/results-v0.6.0.md)
* **0.7.0** — [`benchmarks/results-v0.7.0.md`](benchmarks/results-v0.7.0.md)
* **0.8.0** — [`benchmarks/results-v0.8.0.md`](benchmarks/results-v0.8.0.md)

## The configuration these numbers were taken at

Issue #941 asks for a documented worker/concurrency configuration, so it lives
here rather than only in the output of a run you have not done yet.
`benchmarks_docs.rs` pins these values to the harness constants.

| | | why |
|:--|--:|:--|
| workers per shard | 1 | adding a shard adds its worker — the deployment shape the shard sweep is a statement about |
| concurrent workflow tasks per worker | 8 | raising this to 24 on the four-core reference box *reduced* throughput; 72 concurrent tasks oversubscribe four cores |
| concurrent activity tasks per worker | 16 | two per workflow slot |
| connections per shard pool | 32 | at or above total worker concurrency, so no measurement includes pool-checkout queueing |
| workflows in flight per shard | 32 | four times the workflow slots — see [bounded load](#methodology) |
| paced start rate per shard | 8/sec | well below the saturated rate (about 15% on 0.8.0), so the latency scenarios measure the path and not the queue |
| rows per claim statement | 1 | the published numbers were taken with one row per claim, and a run with no knob keeps it. A default worker claims in batches. Set `HARVEST_BENCH_CLAIM_BATCH=default` to measure that |
| poll interval | 25 ms | with LISTEN/NOTIFY wired per shard, so this bounds a *missed* notification rather than every wake |
| durability | `fsync=off`, `synchronous_commit=off` | see [known limitations](#known-limitations) |

## Reproducing

One command, against the committed four-shard Postgres topology in
[`benchmarks/docker-compose.yml`](../benchmarks/docker-compose.yml):

```bash
cargo xtask bench run
```

It brings the topology up, runs all twelve cells, writes the report to
`benchmarks/results/<timestamp>.md`, and tears the topology down again. Budget
roughly 20–40 minutes on a four-core machine.

To check a fresh run against the published numbers rather than just reading it:

```bash
HARVEST_BENCH_CHECK=1 cargo xtask bench run
```

That prints a per-number verdict against the published baselines at the stated
tolerance (below). Nothing about it is a CI gate — see [scope](#scope).

### Narrowing a run

Reproducing one headline should not cost forty minutes:

```bash
HARVEST_BENCH_SCENARIOS=signal_roundtrip HARVEST_BENCH_SHARDS=1 cargo xtask bench run
```

| variable | effect |
|:--|:--|
| `HARVEST_BENCH_SCENARIOS` | comma-separated scenario ids; unset runs all four. `capacity` selects both capacity arms |
| `HARVEST_BENCH_SHARDS` | comma-separated shard counts; unset runs 1, 2 and 4 |
| `HARVEST_BENCH_INFLIGHT` | closed-loop in-flight workflows per shard — the load level. `throughput` only |
| `HARVEST_BENCH_WORKFLOWS` | measured completions per shard. `throughput` only |
| `HARVEST_BENCH_CLAIM_LOOPS` | claim loops per worker; unset keeps the worker default. The [resident hit-rate record](rnd/2026-10-11-resident-hit-rate.md) compares `1` against the default |
| `HARVEST_BENCH_WORKER_SLOTS` | slots per worker as `<workflows>x<activities>`; unset keeps `8x16`. `20x50` gives the slots of a default worker. The [claim demand page](performance-claim-demand.md) compares three sizes |
| `HARVEST_BENCH_CLAIM_BATCH` | the most rows of one claim statement (`WorkerConfig::with_claim_batch_max`). Unset, `0`, `1` or `off` keeps one row per claim, as the published numbers were taken. A number above 1 sets that cap. `default` takes the worker default. The report header prints the rows per claim statement |
| `HARVEST_BENCH_CLAIM_LEAN` | `0` or `off` turns the lean claim statement off (`WorkerConfig::with_claim_lean(false)`), so one binary runs both arms of a comparison. Unset keeps the worker default, which is on |
| `HARVEST_BENCH_EAGER` | `1` or `on` lets a decision start its activities (`WorkerConfig::with_eager_activity_start(true)`). Unset, `0` or `off` keeps it off, as the published numbers were taken. The report header prints it. See [the eager start page](performance-eager-activity-start.md) |
| `HARVEST_BENCH_WORKER_PROCESSES` | worker processes per shard. Capacity arms only; the default is 4. Each process adds 33 connections per shard, and a cell refuses to run past `max_connections` |
| `HARVEST_BENCH_CHECK` | also print the reproduction verdict |
| `HARVEST_BENCH_KEEP` | leave the containers running afterwards |
| `HARVEST_BENCH_OUT` | write the report somewhere other than `benchmarks/results/` |
| `HARVEST_BENCH_COMMIT_PROBE` | `1` records the persist duration of each workflow task and the duration of each claim attempt, empty polls included. The `throughput` and `dispatch_latency` notes then give their p50 and p99 and the start-to-completion time of each run. The probe starts no metric sampler. Without it, the bench starts no metric sampler either: `throughput` counts resident outcomes only, and the other scenarios keep the no-op recorder. Issue #2011 uses it; see [the speculation spike](rnd/speculative-execution-spike.md) |
| `HARVEST_BENCH_STATS_DIR` | write each shard's `pg_stat_user_tables` and `pg_stat_statements` to this absolute path before teardown drops the shard database. The statements file needs `pg_stat_statements` in `shared_preload_libraries`; the compose shards do not set it |

The two latency scenarios have no size knob; their populations are fixed so the
published percentiles always rest on the same sample count.

### Without docker compose

The harness resolves its shards in this order:

1. `HARVEST_BENCH_SHARD_URLS` — one **admin** Postgres URL per shard, comma
   separated. This is what `cargo xtask bench run` sets, and the only mode that gives
   independent servers per shard.
2. `HARVEST_TEST_DATABASE_URL` — a single admin URL; one database per shard is
   created on it. Cheap, but every "shard" then shares one server's buffer
   cache, WAL writer and CPU, so a shard sweep taken this way is **not** a
   scale-out measurement. The report labels the topology it used.
3. A `postgres:16` testcontainer, same shape as (2).
4. None of those: the suite prints a skip notice and exits 0. `cargo bench` on a
   laptop with no Postgres is not a failure.

Every mode creates fresh, uniquely named databases per run and drops them
afterwards, so a benchmark can never leak a few thousand rows into a database
somebody else is using.

## Reproduction tolerance

A fresh clone on the documented hardware should land within **±15%** of the
published number. `HARVEST_BENCH_CHECK=1` applies exactly that band and prints
`reproduced` or `outside tolerance` per number.

Two honest caveats about that band:

* It is a band on *this* hardware class. On a different CPU count, or against a
  Postgres with durability enabled, expect to be outside it — that is the
  measurement working, not failing.
* The published numbers were taken on **native Postgres clusters**, provisioned
  with the same settings as the compose services but not through Docker. The
  0.6.0 box had no Docker daemon; the 0.7.0 and 0.8.0 sweeps used native
  clusters too, so the three releases share one method. The compose path adds
  container networking and a container filesystem; **that delta has not been
  measured**, and this page does not claim to know its sign. Treat the ±15% band
  as applying to the native path, and treat a compose run's difference from it
  as unquantified rather than as a regression. Closing this needs one sweep on a
  Docker-capable machine of the same class.

## Methodology

**Warmup.** Every database scenario runs a discarded warmup population through
the identical path before the measured one, so connection pools are full, the
planner has real statistics, and no measured sample pays a first-time cost. The
dispatch scenario additionally discards the leading tenth of its samples; the
signal scenario signals a whole separate warmup cohort and keeps none of it.

**Sustained, not average.** The throughput headline is the completion rate over
the **middle half** of the measured population (the 25th→75th percentile
completion). A whole-run average would be dragged down by the ramp-up and the
drain-down tail, neither of which is a sustained rate.

**Bounded load, on purpose.** Throughput is measured under a *closed loop*: a
fixed number of workflows is held in flight and topped up as runs complete.
Pre-loading a deep backlog instead would measure the **claim-depth curve** —
claim cost grows superlinearly with pending backlog depth, which is issue #786's
published finding, not this suite's — and would produce a figure that depends on
where in the drain you looked. Because throughput under a closed loop is
`concurrency / latency`, the load level is a documented knob
(`HARVEST_BENCH_INFLIGHT`), and the report publishes the **mean in-flight
population actually held** next to the rate. If the harness could not hold its
target, the run says so and the number is not published.

**Latency is measured unsaturated.** `dispatch_latency` and `signal_roundtrip`
are paced deliberately below saturation. Under a saturated queue those
percentiles measure the backlog, not the dispatch or signal path. The report
prints the achieved rate against the target, and a run that could not hold its
pace is marked and not published.

**Clocks.** The signal round-trip is measured end to end on one monotonic clock
inside one process, so it carries no skew term at all. Activity dispatch spans a
database timestamp (`created_at`) and a host timestamp (the handler's first
line); the harness measures the host-to-database offset and publishes it beside
the number rather than assuming it away, and a negative sample — which only skew
can produce — is counted and reported, never clamped to zero.

**Nothing unsound is published.** Each cell reports `n/a` and a named reason,
rather than a confident-looking number, when it: collected too few samples;
failed to drain what it started; left a shard idle; could not hold its pace or
its in-flight target; saw a signal request fail; ran its warmup population into
the measured window instead of draining it first; produced far fewer dispatch
samples than dispatches that ran; re-dispatched a task row (which would make a
re-delivery delay indistinguishable from dispatch latency); saw a
host-to-database clock offset worth more than 2% of the p50 it would publish, or
one that drifted across the window; saw any workflow fail to observe its signal;
replayed a partial history; or ran out of its wall-clock budget. A negative
dispatch sample — which only clock skew can produce — voids the cell rather than
being clamped to zero.

**Replay is the noise control.** Replay is in-memory and cannot legitimately
move with shard count. It is run at all three counts anyway: drift across those
three runs bounds how loaded the box was while the other nine cells were
measured.

## Capacity under an open loop

The capacity arms offer a fixed start rate and step it up. They report the
**sustainable rate**: the highest step at which the pending backlog and the
p99 start-to-complete latency stay bounded for the whole step.

| arm | workflow |
|:--|:--|
| `capacity_noop` | zero activities |
| `capacity_canonical` | the canonical 3-activity workflow |

Run both arms at one shard:

```bash
HARVEST_BENCH_SCENARIOS=capacity HARVEST_BENCH_SHARDS=1 cargo xtask bench run
```

**Method.**

* Each shard has 4 worker processes. Each process is the bench binary run
  again as one worker, with its own runtime and its own pool. So the claim
  path sees fleet contention. A process that loses its worker exits, and
  the cell is then not published.
* Each arrival is its own task. Run `k` of a step is scheduled at
  `k / rate` seconds. At that instant it asks for a connection from a
  16-connection generator pool per shard. The instant it gets one is its
  **admission**. The generator wait runs from schedule to admission. A slow
  start call never moves a later schedule. A start call that fails or times
  out fails the step. It does not stop the cell. An arrival that gets no
  connection never reached the engine, so it is a generator failure.
* A step lasts 20 s. The first step offers 50 starts/s per shard for
  `capacity_noop` and 25 for `capacity_canonical`, so each step starts at
  least 500 runs. Each next step offers
  1.25 times more. One discarded warmup step runs first. A warmup that
  leaves runs unfinished voids the cell.
* After its arrivals, a step drains for up to 20 s. A run that does not
  finish in that time fails the step.
* Engine latency runs from admission to `completed_at`. The engine backlog
  counts runs admitted and not yet complete. Both times come from the
  bench host clock. The generator wait, from schedule to admission, is
  judged on its own.

**The rule.** The rule judges each step in four equal windows. The first
window is settle time. A step is sustainable when, on every shard:

* the generator achieved at least 95% of the offered rate,
* the p99 generator wait is at most 100 ms,
* the step started at least 400 runs, so each judged window holds at least
  100,
* every run completed within the drain grace, and no run or start call
  failed,
* the least-squares slope of the engine backlog over the judged windows is
  at most 5% of the offered rate,
* the median latency grows at most 5 ms per second from the second window
  to the last, and
* the p99 of the last window is at most 2 times the p99 of the second
  window, plus 100 ms.

A failed generator check makes the step generator-bound only when the
engine kept up. A saturated database also slows the start calls, so an
engine failure in the same step wins. A step that fails only on the median or
the p99 check runs once more at the same rate, and the second verdict
counts. One pause in a small window then cannot stop the ladder. A real
overload fails the retry too. A step that earns a retry with no budget left
for it voids the cell.

The ladder stops at the first step that is not sustainable. The sustainable
rate is the step before it. The cell is not published when the first step
fails, when the generator stops the ladder, or when the ladder ends with no
failed step. In the last case the rate is only a lower bound.

**Hardware.** Each worker process opens a 32-connection pool and one
listener. So one shard needs 4 x 33 + 16 + 4 = 152 connections. A cell
checks `max_connections`, less the reserved slots and the connections
already in use, before it starts. It refuses to run when the server cannot
hold it. The compose services allow 200, which leaves room
for up to 5 worker processes per shard, not 6. The generator and the workers run
on the bench host. A loopback database therefore shares its CPUs with
them. The cell notes say so.

**Results.** On the 4-core reference box, with the database on the same
host as the workers, one shard sustains **190.7** `capacity_noop` and
**48.8** `capacity_canonical` workflows/s. An earlier sweep reproduced the
no-op rate and put the canonical rate one ladder step lower. See
[`benchmarks/capacity-2026-11.md`](benchmarks/capacity-2026-11.md).

## What the shard sweep can and cannot show

The sweep holds **hardware fixed** and varies the number of shards on it. On the
reference box that means 1, 2 and 4 shards competing for the same four cores,
with one worker per shard. So the sweep bounds how well Harvest's *software*
scales out across shards on a fixed machine. It says nothing about what a
4-machine, 4-shard deployment does, and the numbers should not be read as if it
did. Issue #941 asks for the sweep to be published "or honestly failing to
demonstrate" scaling; the per-release results file reports what actually
happened.

**A co-located shard cell is not a scaling result.** The published sweep
runs four Postgres clusters on one 4-core host. Its 1 → 4 shard curve
therefore shows a CPU limit of that host. It is no evidence for or against
shard scaling. Each database cell prints its host layout: the number of
distinct database hosts in its shard URLs. A cell with fewer hosts than
shards says that its shards share a host. The run's shard-scaling section
prints no ratio for such a cell. A scaling claim needs one database host
per shard. The workers of every capacity cell also run on the bench host,
so that section prints no ratio for any multi-shard cell yet.

## Known limitations

* **Durability is off.** Both the compose topology and the reference clusters run
  `fsync=off` and `synchronous_commit=off`. This is the single biggest thing
  separating these figures from a durable production deployment. It is
  deliberate — the suite measures the engine, not the reference machine's disk —
  and it means these numbers are an **upper bound** for a durably configured
  Postgres.
* **The signal endpoint is not the production router.** The HTTP hop is real: a
  loopback socket, a real request, a real response. But it is a minimal endpoint
  calling the same `signal::send_signal` entry point the plugin's
  `POST /workflows/{id}/signal/{signal_name}` route calls, without autumn-web's
  auth, tracing, rate-limiting or payload-schema middleware. Read the round-trip
  as the engine-side floor, not as what your gateway will deliver.
* **The workflow is deliberately trivial.** Three activities that return
  immediately. Real activities do work; this measures what Harvest costs around
  your work, not the sum.
* **One workflow shape.** No child workflows, no timers, no retries, no
  payload of consequence.
* **A single reference machine.** Four logical CPUs. Nothing here says how the
  engine behaves on 32 cores.
* **The signal round-trip includes connection setup.** The stopwatch starts
  before `TcpStream::connect`, not after, so each sample carries a fresh
  loopback TCP handshake. That is pessimistic against a keep-alive client and it
  keeps the measured path identical for every sample — but it is not "the
  instant the request left the process".
* **The signal scenario has a residual pre-park window.** A workflow is
  considered ready when its handler reaches `wait_for_signal`; the suspension
  itself commits a moment later. The harness waits a further two seconds before
  the first signal, which is four orders of magnitude more than that window — but
  the window is not *closed*, and a signal that beat a suspension would be
  recorded as a shorter round trip than it was.
* **A crash's databases are swept on the next run, not the same one.** Databases
  are named uniquely per run and dropped on every ordinary exit, including the
  error paths. A panic or a Ctrl-C skips that: dropping a database is async, so
  the harness cannot run it from a `Drop`. Provisioning against an existing
  server (`HARVEST_TEST_DATABASE_URL` or `HARVEST_BENCH_SHARD_URLS`) sweeps for
  exactly this before creating its own databases: an advisory lock serializes
  the sweep against concurrent runs, only a name matching the full minted shape
  is ever a candidate, and a database still holding a live connection is left
  alone. A crash between runs is therefore self-healing; no manual cleanup is
  needed. The testcontainer path has nothing to sweep — the container itself is
  the whole server, and destroying it reclaims everything.
* **The throughput window does not verify every shard stayed loaded.** Each
  shard runs a fixed completion quota, and the sustained rate is taken over the
  middle half of all shards' completions pooled together. If one shard finishes
  its quota appreciably earlier than its peers, it can be idle for part of that
  window, and the published multi-shard rate is then partly a
  fewer-shards rate. Every current guard inspects a shard's *own* lifetime, so
  none of them catches it. On the reference runs the shards finish within a few
  seconds of each other, so the effect is small — but it is unmeasured, and
  closing it needs an aligned per-shard window. Tracked in
  [#1288](https://github.com/autumn-foundation/autumn-harvest/issues/1288).
* **A supplied URL must be able to `CREATE DATABASE`, and to `CONNECT` to the
  `postgres` database on that server.** `HARVEST_BENCH_SHARD_URLS` and
  `HARVEST_TEST_DATABASE_URL` are treated as **admin** URLs. The
  stale-database sweep and its advisory lock always connect through
  `postgres` specifically, regardless of which database the URL names, so
  that every client sweeping the same server agrees on where the lock lives.
  A role without either right produces a skip notice, not an error.

## Relationship to the other performance pages

* [`performance.md`](performance.md) (issue #786) is the **component-level
  complement** to this page: it measures `queue::claim_task` and the enqueue
  path in isolation, attributes cost to five accreted claim predicates, and
  carries the only performance budget CI actually gates. This suite deliberately
  contains **no claim or enqueue scenario** and adds **no CI gate** — it does not
  duplicate #786, it sits above it. When an end-to-end number here moves,
  `performance.md` is where you look to find out whether the claim path is why.
* `benches/replay_bench.rs` (issue #135) owns the replay CPU budget. The replay
  scenario here reports throughput over the *same* history, from the same
  builder — `build_history` lives in the shared harness and both benches call
  it — so the two can never drift into describing different workloads.

* [`rnd/speculative-execution-spike.md`](rnd/speculative-execution-spike.md)
  (issue #2011) uses this suite with `HARVEST_BENCH_COMMIT_PROBE=1`. It
  measures the share of end-to-end latency that a commit takes.

## Scope

Issue #941 measures and publishes; it does not tune, and it gates nothing.

* **No CI gate.** CI-gated end-to-end regression budgets are explicitly a
  follow-up, once these baselines have stabilised. No CI manifest row runs any
  scenario on this page, and
  `crates/autumn-harvest/tests/integration/benchmarks_docs.rs` fails the build if one
  ever does.
* **No engine change.** This slice adds no `WorkflowEvent` variant, no
  migration, and no behaviour or public-API change. Every number is taken from
  columns and events that already existed.
* **No tuning.** Anything these numbers reveal is a separate issue.

## Publishing a new release's numbers

The published baselines live as constants in the harness
(`PUBLISHED_BASELINES`), not only in Markdown, so the two cannot drift. Nothing
about a version bump forces a re-measurement: `PUBLISHED_RESULTS_VERSION` is
deliberately independent of the crate version, so a release that does not
re-measure keeps pointing at the last release that did.

To publish a fresh set:

1. Run the suite on an idle reference machine: `cargo xtask bench run`. It writes
   to `benchmarks/results/<timestamp>.md` (gitignored working output — not to be
   confused with `docs/benchmarks/`, which is the published, permanent copy).
2. Check the run's **noise control** section first. If the replay spread across
   the sweep is above 10%, the box was not quiet; re-run rather than publish.
3. Copy the report to `docs/benchmarks/results-v<version>.md`, adding the
   hardware block and the reading of the shard sweep.
4. Update `PUBLISHED_BASELINES` and `PUBLISHED_RESULTS_VERSION` in the harness,
   and the headline table above.
5. `cargo test -p autumn-harvest --test integration -- benchmarks_docs` will fail
   until all four agree.

## Where the code is

| | |
|:--|:--|
| Harness | `crates/autumn-harvest/tests/integration/e2e_bench_support.rs` |
| Runner | `crates/autumn-harvest/benches/e2e_bench.rs` |
| Topology | `benchmarks/docker-compose.yml` |
| One command | `cargo xtask bench run` |
| Docs guard | `crates/autumn-harvest/tests/integration/benchmarks_docs.rs` |
| Planning record | `docs/plans/2026-09-01-e2e-benchmark-suite.md` |
