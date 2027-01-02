# Task-claim and enqueue performance

Harvest publishes a CPU-path budget for replay (a 10 000-event history replays in
under 200 ms, issue #135), but until issue #786 it published nothing at all for
`queue::claim_task` — the single most scalability-critical query in the engine,
and the one that has accreted roughly a `WHERE` predicate per phase since 3.7:

| Predicate | Issue |
|:--|:--|
| build-id routing | #171 |
| per-key concurrency | #247 |
| rate-limit gate | #332 / #699 |
| circuit-breaker tracked set | #369 |
| `schedule_to_close` | #378 |
| PAUSED-execution skip | #383 |
| worker sessions | #606 |
| queue pauses | #619 |
| capability labels | #382 |
| sticky routing | #235 |
| activity pauses | #807 |

Each was added for correctness. None was measured. This page is the measurement
— **for five of them**. The attribution table below varies build-id routing,
per-key concurrency, the rate-limit gate, the circuit-breaker tracked set and
the PAUSED skip. The other six are present in the query and held constant, so
this page says nothing about what they cost in *that* table; see
[known limitations](#known-limitations).

Three later gates are not in the table. They are the expired-run gate
(#1824), the saturated-activity gate (#1836) and the owner gate of owner
mode (#2252).
[The expired-run section](#the-continuation-band-and-the-expired-run-gate-issue-1824)
measures the first.
[What the seek window does not establish](#what-the-seek-window-does-not-establish)
gives a buffer count for the owner gate. No section measures the
saturated-activity gate.

> **Looking for end-to-end numbers?** This page measures the claim and enqueue
> path in isolation. [`benchmarks.md`](benchmarks.md) publishes what the engine
> does end to end — workflows/sec, dispatch and signal latency, replay
> throughput — at 1, 2 and 4 shards, with a one-command reproduction. The two
> are complements: when an end-to-end number there moves, this page is where you
> find out whether the claim path is why.

> **Looking for a query that this page does not cover?** Every function
> that sends SQL has a [Ledger profile](ledger/README.md). The profile names
> the tables, what makes the query run, and the page that measures it, or
> `unmeasured`.

> **These are starter reference numbers, not an SLO.** They were taken on one
> machine with one Postgres configuration (below). Your hardware, your
> `shared_buffers`, your backlog shape, and your queue count all move them.
> Reproduce them on your own hardware before designing against them — the
> benchmark is in the repo precisely so you can.

## TL;DR

* **Since issue #1971, the default claim no longer scans the whole backlog.**
  It reads a bounded seek window from the head of each queue. On the issue
  #1956 fixture, from 10K to 1M pending rows, claim buffers grow from 721 to
  3,649. The full scan reads 1,551 to 124,641, and its sort spills. The new
  claim does not spill. At 100K, 8 claimers sustain 573 claims/s against 1.2 before. The
  full scan that the rest of this page measures now runs only as a
  fallback. See [the seek window](#the-seek-window-issue-1971).
* **Since issue #2680, a claim with the seek window sends two statements.**
  The window form runs first, and the full statement runs only when a
  deeper scan could find a row: 8 of 10,128 claims on the e2e bench.
  Postgres initializes every CTE subplan at startup, so the single
  statement paid for 110 plan nodes that never ran. See
  [the claim window split](performance-claim-window-split.md).
* **A claim of one row now sends a lean form in front of the window
  form** (`claim_lean`, on by default). The lean form is exact for a
  window of plain rows, and it hands each other case to the unchanged
  window form. A caller of `queue::claim_task` still sends the window form
  first. On the e2e bench, with one row per claim, the lean form is 10,117
  of 10,153 claim statements, and the `throughput` cell gains 1.17 times.
  See [the lean claim tier](performance-claim-lean-tier.md) and
  [Lean claim](operations/claim-lean.md).
* **A decision starts its own activity** (`with_eager_activity_start`, on by
  default). It writes the row as claimed and started, and the same worker runs
  the body after the commit. The activity costs no claim and no start
  transaction. A default worker gains 1.28 times on loopback and 1.29 times at
  1 ms of round trip. See
  [eager activity start](performance-eager-activity-start.md).
* **Each transaction of a task takes three round trips.** `BEGIN` goes out
  with the reads, the writes share one pipeline, and `COMMIT` goes out alone.
  A terminal decision took 16, an activity completion 9. A default worker
  gains 1.55 times at 1 ms of round trip and 1.20 times on loopback. See
  [three round trips](performance-decision-round-trips.md).
* **A fresh workflow start takes three round trips too.** It took 8, and 10
  with the admission gate. Its insert has one text now, so it stays prepared.
  One connection starts 2.39 times as many workflows at 1 ms of round trip,
  and 1.45 times as many on loopback. With the gate, the ratios are 3.02 and
  1.82. See [the workflow start](performance-workflow-start-round-trips.md).
* **One claim takes every free slot, up to eight, and a second claim loop
  runs on demand.** Two loops used to split one batch into two statements. A
  short read of new events also keeps its cached plan now. A default
  worker gains 1.14 times at 1 ms of round trip and 1.07 times on loopback.
  A worker with 64 workflow slots does not change. See
  [claim demand](performance-claim-demand.md).
* **A claim loop takes several free slots in one statement**
  (`claim_batch_max`, on by default, cap 8). A batch claim sends no lean
  form. Against the lean single claim, a cap of 4 gives 1.07 to 1.09 times
  the throughput of the `throughput` cell at 4, 32 and 64 workflows in
  flight. A cap of 8 gives 1.16 times a cap of 4 on a worker with 64
  workflow and 128 activity slots. It measures the same within noise on a
  default worker. See [the batch claim](performance-claim-batch.md) and
  [Batch claim](operations/claim-batch.md).
* **A worker now runs up to `max_concurrent_claims` claims at once (default
  2).** One serial loop kept 0.94 claims in flight and capped throughput. On
  assay #14's workload, two loops raise throughput 21% to 35%, and four
  loops 39% to 59%. See [claim concurrency](#claim-concurrency).
* **Before issue #1971, claim latency scaled superlinearly with
  pending-backlog depth.** The bullets below describe the full scan. 1k → 10k
  rows (10x) costs ~19x latency; 10k → 100k (10x) costs a further ~15x. Claim
  cost is a function of how deep your queue is, not how much work you dispatch.
  **This is the single biggest lever on this page** — bigger than any individual
  predicate, and it dominates the per-gate table below.
* **The cause is structural, not incidental — and it is not only the `CASE`
  key.** The claim query's `ORDER BY` leads with a non-indexable `CASE`
  expression, so `idx_harvest_tq_poll` cannot serve the ordering, and the full
  scan reads and sorts every eligible pending row on each claim. See
  [the plan](#the-plan) below.
  **Fixing that key would not be sufficient on its own**: issue #1177 shows
  any single one of ten other residual `WHERE` predicates it tested
  independently defeats sort-elision and `LIMIT` pushdown too, even at zero
  selectivity — the query carries an eleventh, untested by that issue. See
  [any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177).
* **Only one predicate is genuinely expensive: per-key concurrency (+644% p50).**
  Build-id routing (+13%), the rate-limit gate (+2%) and the circuit-breaker
  tracked set (+4%) are cheap or free.
* **The per-key concurrency predicate (#247) — flagged above as the one
  genuinely expensive gate — has since been fixed.** Its candidate-side gate
  was a correlated `COUNT(*)` subquery, re-evaluated once per candidate row a
  claim visits rather than once per claim. Materializing the `RUNNING` count
  once per claim into a small pre-aggregated CTE cuts total buffers touched
  across a real 10 000-row drain **-99.23%** at the headline scenario
  (1 385 001 432 → 10 727 317). See
  [the concurrency-key gate fix](#the-concurrency-key-gate-fix).
* **Paused executions cost as much as live ones (+1403% p50), and the cost is
  table depth rather than anything specific to pausing.** An equal-*depth*
  control with no PAUSED rows costs the same (+1383%), so the operational
  finding is about rows in the table. That control does **not** isolate the
  anti-join predicate itself — the two scenarios take different query plans —
  so this page does not publish a cost for the predicate in isolation. See
  [the control that changed the conclusion](#the-control-that-changed-the-conclusion).
* **The queue-pause anti-join (#619) — flagged above as accreted-but-unmeasured
  — has since been measured with an actively paused queue, and fixed.** It is
  a different predicate from the PAUSED-*execution* skip above (that one
  checks `harvest_workflow_executions.state`; this one checks
  `harvest_queue_pauses`, an operator-facing "pause this whole queue" switch).
  Pre-filtering it into a small array instead of re-probing it once per
  candidate row cuts buffers touched by a single claim **-98.05%** at the
  headline 10k-backlog scenario (12 743 → 248) with one of four polled queues
  paused. See
  [the queue-pause anti-join fix](#the-queue-pause-anti-join-fix).
* **Enqueue is not the problem.** ~4 800 rows/s sustained at p50 ~1.5 ms, flat
  from 1k to 100k backlog (inside run-to-run noise). At 100k the write side
  sustains ~4 600 rows/s while the full-scan read side managed ~3 claims/s —
  **before issue #1971, a queue that deep did not drain.**
* Issue #786 deliberately **measures without tuning**: the claim query is
  byte-for-byte unchanged by this work.

## Reference environment

The tables on this page came from these two commands:

```bash
# The full exploratory report (the tables on this page).
# Expect this to take 15-30 minutes: it sweeps three backlog depths, eight gate
# scenarios and three enqueue depths, and a 100k-row scenario is slow on purpose.
HARVEST_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
HARVEST_BENCH_SCENARIO_SECS=180 \
  cargo bench -p autumn-harvest --features db --bench claim_bench

# The CI gate, byte-for-byte as `.github/ci/integration-suites.txt` runs it.
# `claim_budget_tests` is a substring filter, so this runs the whole gate
# module, not just the budget check: the headline scenario, the eight-scenario
# coverage sweep, the 250k-row enqueue cutoff, and the sweep/lease probes.
# ~80s here against a local server; longer in CI, which starts a container.
cargo test -p autumn-harvest --features db --test integration -- \
  claim_budget_tests --test-threads=1

# Just the headline p50-vs-budget check — the one assertion that fails when a
# regression lands. ~50s here.
cargo test -p autumn-harvest --features db --test integration -- \
  claim_budget_tests::claim_p50_at_headline_scenario_is_within_budget \
  --test-threads=1
```

Every table on this page is from **one** run of the first command, on an
otherwise-idle box. Figures that are *not* from that run say so where they
appear: the budget derivation (a distribution over repeated runs), the
reproducibility paragraph (three independent runs), the p50-vs-p99 comparison
(idle and loaded), and the debug-vs-release comparison (two profiles, back to
back).

| | |
|:--|:--|
| Machine | linux / 4 logical CPUs |
| Postgres | 16.13 (Ubuntu), default `shared_buffers` |
| Profile | `bench` (release). Debug was measured too — see [profile](#profile-does-not-matter) |
| Harness | `crates/autumn-harvest/tests/integration/claim_bench_support.rs` |

`HARVEST_TEST_DATABASE_URL` is treated as an **admin** URL, not a target
database: the role it names **must be able to `CREATE DATABASE`**, because a
freshly-named database is created and migrated per run so a 100k-row backlog can
never leak into a shared one. A role without that privilege makes the harness
report a skip and exit 0 — a silent no-result rather than an error, so check the
privilege before concluding "the benchmark produced nothing".

Two more things worth knowing before pointing this at a server you care about:

* **Setup sweeps stale benchmark databases**, not just teardown — that is what
  reclaims databases orphaned by a run that panicked, which a teardown hook can
  never do. Only names this harness could itself have minted are ever eligible:
  the full shape `harvest_claim_bench_{pid}_{token}_{seq}`, where `pid` and
  `seq` are decimal and `token` is exactly 16 lowercase hex digits. Sharing the
  prefix is **not** enough — a database of your own called, say,
  `harvest_claim_bench_123_production` fails the token and sequence checks and
  is never a candidate. (The SQL prefilter matches on the prefix, but `_` is a
  single-character wildcard in `LIKE`, so the prefilter is deliberately not the
  authority; every candidate is re-checked against the whole shape before
  anything destructive runs.) The sole liveness authority is the **server**: the
  sweep drops a database only when nothing holds a backend against it, and each
  run keeps one idle connection open for the whole life of its database
  precisely so that question has an answer even between scenarios. That lease
  disables `idle_session_timeout` on its own session: the lease defends the run
  by *being* an idle backend, which is exactly what the reaper introduced in
  PostgreSQL 14 kills, so on a server that sets it the lease would otherwise be
  terminated mid-run and a concurrent sweep would then see the live database as
  abandoned. The override is session-local, needs no privilege, and touches
  nothing else on the server; if it cannot be applied on a 14+ server the run
  warns rather than proceeding quietly, since an unarmed lease is not a lease.
  A local pid
  is deliberately *not* consulted — it cannot answer for a run on another host,
  it cannot answer at all on non-Linux, and two containerised runs on different
  hosts both report pid 1, so treating it as a liveness signal would either veto
  every reclaim or protect nothing. There is one window the server cannot see —
  between `CREATE DATABASE` and the first connection to it, the database exists
  with zero backends and looks abandoned — so setup holds an advisory lock
  across that whole span, and every sweep takes the same lock first. The lock
  lives on its own connection to the `postgres` database rather than on the
  admin connection, because Postgres advisory locks are scoped to the session's
  database, not the cluster: taken on the admin connection, two runs reaching
  one server through different admin databases would not serialize at all. For
  the same reason there is no fallback — **a role that cannot connect to
  `postgres` makes the run refuse to start**, naming the missing grant, rather
  than proceeding with a lock that only coordinates a subset of clients.
  Credentials never reach a log line: the URL is redacted to
  `scheme://***@host:port/db` before it is printed.
* **Each scenario is bounded by a wall clock**, on the write path as well as
  the read path: every pool checkout, claim and enqueue is bounded by the
  scenario deadline, so a stalled server ends the scenario at the ceiling
  instead of hanging the run. A scenario that stops early is marked `⚠` in the
  report and fails the CI gate as unsound rather than publishing a percentile
  over a partial window.
* **`HARVEST_BENCH_SCENARIO_SECS`** caps each scenario's measured phase
  (default 240 s). It is the knob to raise when a row comes back marked `⚠` or
  `‡` — see [measurement hygiene](#measurement-hygiene).

With the variable unset the benchmark starts a `postgres:16` testcontainer
instead; with neither available it prints a skip notice and exits 0.

## Claim latency vs backlog depth

> **Follow-up (issue #1971):** this table measures the full scan. The default
> claim now reads a bounded window first. See
> [the seek window](#the-seek-window-issue-1971) for a sweep of the new path.
> It uses another fixture and harness, so compare ratios only.

Baseline gate (no build policy, no concurrency key, no rate limit, no pauses),
8 concurrent claimers across 4 queues:

| backlog | n | p50 ms | p99 ms | max ms | claims/s |
|--:|--:|--:|--:|--:|--:|
| 1 000 | 184 | 10.44 | 23.49 | 26.53 | 640 |
| 10 000 | 720 | 200.03 | 239.90 | 283.73 | 29 |
| 100 000 ⚠ | 583 | 2 919.99 | 3 516.16 | 3 658.11 | 3 |

⚠ Cut short by the per-scenario wall-clock budget (180 s for this run; the
default is 240 s, override with `HARVEST_BENCH_SCENARIO_SECS`). The percentiles
describe the 583 claims it did observe. That the scenario *cannot* finish its
planned 800 claims in three minutes is itself the finding.

These rows run at 8 concurrent claimers against a 4-core box, so they measure
the claim path **under contention** — the operational number a worker actually
waits for, not the isolated query cost. The tail columns in particular carry
run-queue scheduling as well as query time; the p50 column is the more stable
comparison, and the per-gate table below deliberately runs below saturation for
the same reason.

**Read this table as a sharding trigger.** A queue that stays around a thousand
pending rows claims in single-digit milliseconds. A queue that sits at ten
thousand claims in roughly a quarter of a second — still workable, but each worker
poll is now a real cost. A queue parked at a hundred thousand pending rows spends
several seconds per claim, and the fleet's throughput collapses to a handful of
claims per second regardless of how many workers you add. If your steady-state
backlog is trending toward the 100k row, the answer is to shard
(`docs/sharding.md`) or to shed the backlog — adding workers will not help,
because every worker pays the full scan.

## Incremental cost of the accreted gates

10 000-row backlog, 4 queues, **2 claimers**.

Attribution deliberately runs below the headline scenario's 8 claimers. At 8
claimers on a 4-core box the tail columns stopped reproducing between runs (an
identical baseline scenario reported a 285 ms max in one run and 3 093 ms in the
next) even though the p50 deltas held steady — the tails were measuring
run-queue scheduling, not the query. Below saturation the numbers isolate
predicate cost.

**`p50 vs` is the attribution statistic**, and it is measured against the row
named in `vs what` — which is not always `baseline`. See
[the control that changed the conclusion](#the-control-that-changed-the-conclusion).

| gate | seeded rows | claimable | n | p50 ms | p50 vs | vs what |
|:--|--:|--:|--:|--:|--:|:--|
| `baseline` | 10 000 | 10 000 | 720 | 89.32 | — | |
| `rate_limited` | 10 000 | 10 000 | 720 | 90.68 | +2% | `baseline` |
| `circuit_breaker_set` | 10 000 | 10 000 | 720 | 92.97 | +4% | `baseline` |
| `build_policy` | 10 000 | 10 000 | 720 | 100.65 | +13% | `baseline` |
| `concurrency_key` ⚠ | 10 000 | 10 000 | 657 | 664.49 | **+644%** | `baseline` |
| `double_backlog` ⚠ | 20 000 | 20 000 | 325 | 1 324.88 | **+1383%** | `baseline` |
| `paused_rows` ⚠ | 20 000 | 10 000 | 322 | 1 342.69 | **+1%** | `double_backlog` |
| `all_gates` ⚠ | 20 000 | 10 000 | 257 | 1 694.20 | **+1797%** | `baseline` |

⚠ Cut short by the per-scenario wall-clock budget; the percentiles describe the
`n` samples shown. A scenario that cannot finish 800 claims in three minutes is
itself a finding.

`double_backlog` is a **control, not a gate** — it seeds no predicate at all.

**How much of this reproduces.** Across six independent runs on the reference
machine, `build_policy` is the only row that repeats to the point: +15%, +13%,
+15%, +13%, +12%, +13%. `rate_limited` and `circuit_breaker_set` each land
within a few points of zero and have **swapped rank with each other** between
runs (one run put `rate_limited` at −3%, two put `circuit_breaker_set` at −1% —
i.e. below `baseline`; the sixth reversed them again, +2% against +4%), so read
them as "free", not as an ordering: the gap between them is smaller than the
noise, and either can measure faster than a claim path that does strictly less
work. `concurrency_key` was +306%, +283%, +590%, +518%, +532% and +644%;
`paused_rows` vs `baseline` was +1319%, +1346%, +1321%, +1343%, +1301% and
+1403%. So: the
*classification* into free / modest / expensive is stable, and the expensive
rows are reproducibly expensive, but only `build_policy` and the paused-vs-
baseline figure are reproducible to better than a factor of two. Treat every
percentage here as one significant figure.

The table above is one representative run, not an average — averaging truncated
scenarios with different `n` would be worse than quoting one honestly. Every row
of the fourth and sixth runs fell inside the ranges quoted here, which is the
property that matters: the table is representative, not lucky.

### The control that changed the conclusion

An earlier revision of this page compared `paused_rows` against `baseline`,
measured +1319%, and concluded that the PAUSED-execution skip was the most
expensive predicate on the claim path. That conclusion was wrong, and the
`double_backlog` control is what caught it.

`paused_rows` seeds its PAUSED ballast *in addition to* the claimable backlog,
so it walks a table twice as deep as `baseline`. Claim latency is strongly
superlinear in depth (see [the sweep table](#claim-latency-vs-backlog-depth)),
so any delta measured against `baseline` charges the predicate for the extra
rows too. `double_backlog` removes that confound: same 20 000 total rows, all of
them plain and claimable, **no PAUSED predicate anywhere**.

It costs **+1383%**, within about a percent of what `paused_rows` costs. So the
operational finding stands on a depth-controlled comparison: at equal table
depth, a paused population costs what a live one does.

#### What that control does *not* establish

It is tempting to read the remaining **+1%** as "the anti-join predicate is
free". That reading does not survive looking at the two plans, and this page
does not make it.

`double_backlog` controls for *total rows in the table*. It does not control for
the population that reaches the sort, and that is where the claim query spends
its time (see [the plan](#the-plan)). The PAUSED anti-join is a `WHERE`
predicate, so it is evaluated *before* the `ORDER BY`:

| | `double_backlog` (control) | `paused_rows` |
|:--|:--|:--|
| rows scanned | 20 000 | 20 000 |
| rows surviving the filter | 20 000 | 10 000 |
| **rows fed to the sort** | **20 000** | **10 000** |
| PAUSED `SubPlan` | **never executed** | executed |

Two consequences. First, the control does not merely lack a PAUSED *population*
— its PAUSED `SubPlan` never runs at all, because every row it seeds is
`task_type = 'activity'` and the guard short-circuits on the type test (the same
mechanism described [at the end of the plan section](#the-plan)). Second, and
more importantly, the two scenarios sort *different numbers of rows*: the
anti-join removes half the table before the sort in `paused_rows` and removes
nothing in the control.

So the +1% is the sum of two effects with opposite signs — the anti-join's probe
cost, minus the sort saving from 10 000 fewer sorted rows — and this
measurement cannot separate them. (On a single-shot `EXPLAIN ANALYZE` the two
scenarios do not even take the same plan: the control gets a sequential scan
with a hash anti-join, `paused_rows` gets an index scan with a merge anti-join
and a hashed subplan.) The *sign* of the +1% also flips between runs — an
earlier run measured the control as the slower of the two, putting the figure at
−1% — which is what you would expect from two effects that roughly cancel,
measured at n=325/322 truncated samples. Do not read the ±1% as a direction, and
do not read it as a predicate cost.

**Isolating the predicate would need a control that matches the post-filter
population, not the pre-filter one** — same 20 000 rows scanned, same 10 000
sorted, excluded by a mechanism cheap enough not to be the thing under test.
That control does not exist yet, so no cost for the predicate in isolation is
published here.

So there are two different questions, and this page answers only one of them:

| comparison | question it answers | answer |
|:--|:--|--:|
| `paused_rows` vs `baseline` | what does a paused population cost an operator? | **+1403%** |
| `paused_rows` vs `double_backlog` | what does that cost at equal table depth? | **+1%** |

The second row is *not* the cost of the anti-join predicate; see the subsection
above for why the comparison cannot support that reading.

**The operational finding survives; the attribution is the part that does not.**
Pausing executions still does not take their work out of the claim path — the
rows stay `PENDING`, every worker still scans them on every claim, and a fleet
with a large paused population still pays roughly the same 15x that an equal
number of *live* rows would cost. That is the depth-controlled result, and it is
the actionable one: **drain the rows.** Whether the `NOT EXISTS (… state =
'PAUSED')` predicate is *additionally* expensive to evaluate is not settled by
these two scenarios, and it is not settled by the `all_gates` row either — that
row carries the same confound, in the same direction. `all_gates` also seeds
PAUSED ballast, so it too sorts 10 000 rows where `double_backlog` sorts 20 000;
comparing the two charges the predicates while *crediting* them with a sort half
the size. The +28% that comparison yields therefore bounds nothing in either
direction. Deriving a direction for it would mean adding the unmeasured
10 000-row sort saving back to the difference, which assumes the difference
decomposes into predicate cost plus sort cost. It does not: the two scenarios
also filter to different post-filter populations and can reach different plans,
so there is neither a measured term to add back nor an established direction for
the bias.

What *is* population-matched is the top of the table. `rate_limited`,
`circuit_breaker_set`, `build_policy` and `concurrency_key` all seed exactly the
10 000 claimable rows `baseline` does, so their deltas are clean — and they do
not support a "predicates are a rounding error" reading either:
`concurrency_key` costs **+644%** on an identical population. The defensible
statement is narrower than the one this page used to make: *depth* is the
dominant cost (~15x from 10k to 20k rows), *one* predicate is separately
expensive at this depth (`concurrency_key`, ~7.4x), and the combined cost of all
of them is not something these scenarios can bound in either direction.

What each row exercises, and what it means:

* **`circuit_breaker_set` (+4%)** — the worker passes a populated tracked-activity
  set, so the rate-limit gate and debit are skipped via `= ANY($5)` (#369).
  Free, as designed.
* **`rate_limited` (+2%)** — rows carry a `rate_limit_key` with a funded bucket,
  exercising the candidate-side `EXISTS` gate and the `rate_limit_debit` CTE
  (#332 / #699). Effectively free at this backlog.
* **`build_policy` (+13%)** — rows carry `required_build_id` and the worker's
  build matches only through a `harvest_build_compat` declaration, forcing the
  `EXISTS` branch rather than the cheap `required_build_id = $3` equality
  (#171). A real but modest cost; safe-deploy ramps (#604) are not expensive.
* **`concurrency_key` (+644%)** — rows carry `concurrency_key` + `concurrency_cap`,
  exercising both the candidate-side `COUNT(*)` subquery and the
  `pg_try_advisory_xact_lock` re-check in the `claimed` CTE (#247). This is
  measured with 256 distinct keys and a cap high enough never to block, so it is
  the *predicate* cost with contention deliberately minimised. **This is the one
  genuinely expensive predicate on the claim path — budget for it.** Its measured
  multiplier is also the least stable on this page: it grows as a run progresses
  (a shorter earlier run reported +306% over 174 samples; this 657-sample run
  reports +644%), which is consistent with the `COUNT(*)` subquery counting a
  `RUNNING` population that the benchmark itself is growing. Read it as
  "expensive and load-dependent", not as a fixed multiplier. **This
  predicate's candidate-side gate has since been fixed** — see
  [the concurrency-key gate fix](#the-concurrency-key-gate-fix).
* **`double_backlog` (+1383%)** — the control described above. Not a predicate:
  the cost of doubling table depth, full stop.
* **`paused_rows` (+1% vs the control)** — 10 000 rows belonging to PAUSED
  executions on top of the claimable backlog, exercising the `NOT EXISTS`
  anti-join (#383). Expensive as table depth. The +1% is *not* the predicate's
  isolated cost — the control sorts 20 000 rows where this scenario sorts
  10 000, so the two effects cancel to an unknown degree; see
  [what that control does not establish](#what-that-control-does-not-establish).
* **`all_gates` (+1797%)** — every gate at once. Read it as "a deployment using
  all of these features", **not** as a strict upper bound on the claim path: the
  circuit-breaker tracked set short-circuits the rate-limit `EXISTS` and the
  debit CTE (`= ANY($5)` wins, #369), so a deployment with rate limiting and
  *no* breaker executes strictly more work per claim than this row does. It is
  reported against `baseline` because there is no comparand that would make a
  depth-controlled reading sound: `all_gates` seeds the same PAUSED ballast
  `paused_rows` does, so it *scans* 20 000 rows like `double_backlog` but
  *sorts* only 10 000. Comparing the two (which yields +28%) charges this row
  for every predicate while crediting it with half the sort, so that figure is
  not interpretable as a bound in either direction and is not quoted as one.
  See [what that control does not
  establish](#what-that-control-does-not-establish).

## The plan

> **Follow-up (issue #1971):** this plan is the full scan. The default claim
> now runs it only as a fallback. See
> [the seek window](#the-seek-window-issue-1971).

`EXPLAIN (ANALYZE, BUFFERS)` of a single headline claim, trimmed to the nodes
that matter (the benchmark prints it in full). The worker-id literal is
shortened to `'worker-0'` for width; the real bind is
`'harvest-bench-worker-0'`. Nothing else in the shown nodes is edited — the
absence of `cost=`/`actual time=` is `COSTS OFF, TIMING OFF`, and the folded
`priority DESC` is the planner constant-folding an unused bind.

Note that this plan is for the **claim statement**, which is the dominant part
of — but not all of — the operation the tables above time (see
[what is actually timed](#what-is-actually-timed)).

```text
->  Limit (actual rows=1 loops=1)
      Buffers: shared hit=20224
      ->  LockRows (actual rows=1 loops=1)
            ->  Sort (actual rows=1 loops=1)
                  Sort Key: (CASE WHEN ((sticky_worker_id = 'worker-0')
                             AND (sticky_until > now())) THEN 1 ELSE 0 END) DESC,
                            priority DESC, scheduled_at
                  Sort Method: quicksort  Memory: 1400kB
                  Buffers: shared hit=20223
                  ->  Nested Loop Anti Join (actual rows=10000 loops=1)
                        ->  Seq Scan on harvest_task_queue (actual rows=10000 loops=1)
                              Buffers: shared hit=223
                        ->  Index Scan using harvest_queue_pauses_pkey
                              on harvest_queue_pauses qp (actual rows=0 loops=10000)
                              Buffers: shared hit=20000
```

Three things to read here:

1. **`Seq Scan` + `Sort`, not an index scan.** `idx_harvest_tq_poll` is
   `(queue_name, state, priority DESC, scheduled_at) WHERE state = 'PENDING'` —
   exactly the right index for the *filter*, but it cannot serve the *ordering*,
   because the claim query's leading sort key is a `CASE` expression on
   `sticky_worker_id`/`sticky_until` (#235), which is not indexable. One
   non-indexable leading key is enough: the remaining `priority DESC,
   scheduled_at` cannot rescue it. So every claim reads and sorts all eligible
   pending rows to return one. That is the superlinear scaling in the table
   above.

   > **Follow-up (issue #1177):** the `CASE` key is *sufficient* to force this
   > plan shape, but it is not *necessary* — removing it would not restore
   > sort-elision, because any one of ten other residual `WHERE` predicates
   > issue #1177 tested independently forces the same collapsed shape (a
   > full-backlog scan plus `Sort`), including several that are total no-ops
   > at 100% selectivity; the query carries an eleventh, untested by that
   > issue. See
   > [any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177)
   > below. Point 1 above remains accurate as far as it goes; it is incomplete
   > as an explanation of the superlinear scaling, since dropping the `CASE`
   > alone would not fix it.
2. **`actual rows=10000` feeding a `Limit 1`.** The plan materialises and sorts
   ten thousand rows in order to return a single task. That ratio — not the
   absolute time — is the shape of the problem, and it is why doubling the
   backlog doubles the work per claim.
3. **`loops=10000` on the queue-pause anti-join.** The `NOT EXISTS` against
   `harvest_queue_pauses` (#619) runs once per candidate row — 20 000 of the
   20 223 buffer hits. It is an index lookup, so it is cheap *per row*, but it is
   paid per row.

   > **Follow-up (issue #619 fix):** this node describes the *pre-fix* shape of
   > `claim_task_query()`. The scenario above — like every scenario on this
   > page — evaluates the predicate against an always-*empty*
   > `harvest_queue_pauses` (see [known limitations](#known-limitations)), so
   > even this `loops=10000` never ran against a queue that was genuinely
   > paused. [The queue-pause anti-join fix](#the-queue-pause-anti-join-fix)
   > below measures the identical `loops=N` pattern against an *actively
   > paused* queue directly, confirms the mechanism, and replaces the
   > correlated anti-join with a one-time prefilter. Points 1 and 2 above are
   > unaffected by that fix and remain accurate for the current query.

One number in the full output is deliberately **not** comparable to the tables
above: this plan's `Execution Time` was 1 287 ms, against a measured p50 of
89 ms for the same scenario. The `EXPLAIN` is a single *cold* claim on a fresh
connection against a freshly-seeded table — precisely the plan-cache and
buffer-cache cost the warmup trim exists to exclude. Read the plan for its
*shape*; read the tables for timing.

In the full plan (which the benchmark prints, and which is trimmed out of the
excerpt above) the `SubPlan` nodes for the concurrency, rate-limit, capability
and PAUSED predicates all show `never executed` on a baseline seed. Each is
guarded by a cheap leading test that is false for every baseline row, so the
subplan never runs: the concurrency and rate-limit guards short-circuit on
`concurrency_key IS NULL` / `rate_limit_key IS NULL`, while the PAUSED and
capability guards short-circuit on a **type** test (`task_type <> 'workflow'`),
not a NULL test — the baseline seeds activity rows. That is why the cheap gates
in the attribution table are cheap: you only pay for a predicate when you
actually use the feature.

**None of this is fixed by issue #786.** Per that issue's scope, the claim query
is left byte-for-byte unchanged; measuring it and tuning it are separate pieces
of work, and tuning without a published baseline is how you get an unfalsifiable
"optimisation". This page is the baseline.

## Any residual predicate defeats sort-elision (issue #1177)

[The plan](#the-plan) above shows the sticky-routing `CASE` expression
defeating `idx_harvest_tq_poll`'s ability to serve the `ORDER BY`. Read on its
own, that finding invites a natural next step: drop the `CASE` (or index the
sticky columns) and the ordering falls back to `priority DESC, scheduled_at` —
exactly `idx_harvest_tq_poll`'s key — so the cheap plan should return.

**It does not.** Issue #1177 reproduces that, with the `CASE` removed entirely
from `ORDER BY` (leaving only `priority DESC, scheduled_at` — an exact match
for `idx_harvest_tq_poll`'s key) and **no planner hints in play**, adding
**any single one** of ten other residual `WHERE` predicates it tested —
including several with **zero actual selectivity** (100% of rows pass the
filter) — is already enough on its own for the planner to choose a
full-backlog scan (`Seq Scan` for most predicates tested, `Bitmap Heap Scan`
for a few) plus a `Sort`, instead of the ordered index scan. This holds with
and without `FOR UPDATE SKIP LOCKED`. (The query carries an eleventh
residual predicate this reproduction did not test — see below.)

Ten predicates were tested independently against a 255 020-row fixture
(119 940 PENDING rows in the `default` queue), each added alone to the base
`queue_name = ANY($1) AND state = 'PENDING' AND scheduled_at <= NOW()` query
with `ORDER BY priority DESC, scheduled_at ASC LIMIT 1`: the sticky/session
OR-chains (#235, #606), the queue-pause anti-join (#619), the
`required_build_id` `EXISTS` (#171), the PAUSED-workflow `NOT EXISTS` (#383),
both capability-label predicates (#382), the `rate_limit_key` `EXISTS`
(#332/#699), the `schedule_to_close_at` check (#378), and the concurrency-key
gate (#247). **All ten** independently reproduce the collapse — even the
ones that are total no-ops in the fixture (`Rows Removed by Filter: 0`).
That figure is the *actual*, execution-time row count, not the planner's
pre-execution selectivity *estimate*; by itself it doesn't prove the
estimate was accurate, so it doesn't on its own rule out a selectivity
misestimate. What does rule that out is the separate diagnostic below: it
shows the sort-elision candidate isn't rejected on a cost comparison at all
— it is never generated as a candidate in the first place, regardless of
what any selectivity estimate says.

**These ten are not the query's complete set of residual predicates.**
`claim_task_query()` also carries an eleventh: the activity-pause exclusion,
`NOT (activity_name = ANY(paused_activities.names))` (issue #807) —
structurally the same array-membership anti-join shape as the queue-pause
predicate above (#619). Issue #1177's reproduction did not test it; nothing
above should be read as covering it. Issue #1215 tested it separately, with
`harvest_activity_pauses` actually populated (every predicate above was
tested against an empty pause table) rather than as a structural no-op, and
found it triggers the claim sort's disk spill at roughly 10x lower backlog
depth than this issue's own no-op-predicate threshold — a materially
different, and independently interesting, cost profile from the one
established here.

**A separate, narrower diagnostic goes further, for the sticky-routing
predicate specifically, under `FOR UPDATE SKIP LOCKED`.** With the competing
`idx_harvest_tq_coverage_sample` index hidden and `enable_seqscan=off;
enable_bitmapscan=off` set (session-local, inside a rolled-back transaction)
to bias the planner away from those plan types — these are cost penalties,
not a hard directive, which is exactly why the natural, unhinted
ten-predicate results above still show `Seq Scan`/`Bitmap Heap Scan` for most
rows rather than being universally overridden — Postgres does walk a
**serial** `Index Scan` on `idx_harvest_tq_poll` for the sticky predicate
(not a parallel one here, so there is no `Gather`/`Gather Merge` question to
resolve for this specific plan), already producing rows in the required
order. But it still inserts a `Sort` node on top and materialises every
matching row before applying `LIMIT 1` — genuinely redundant, since a serial
scan over an index whose key already matches the `ORDER BY` needs no further
sorting.

Two separate, compounding effects are at work, not one:

1. **In this reproduction, every residual `Filter` tested defeats
   sort-elision and `LIMIT` pushdown**, independent of `FOR UPDATE` — shown
   directly by the forced-index diagnostic above for the sticky predicate,
   and consistent with (though not independently re-run as the same
   diagnostic for) the other nine predicates' natural-planner results. For
   the sticky predicate, the sort-elision/limit-pushdown candidate plan is
   not generated at all once its residual `Filter` sits on the scan; this is
   not a cost-based choice of a worse plan over a better one the planner
   considered.

   **This is not a general Postgres rule, and this page does not claim it is
   one.** `idx_harvest_tq_coverage_sample`'s own migration
   (`20260718000000_harvest_queue_coverage_sample_index/up.sql`) documents
   the opposite case in this same codebase: `sample_execution_ids`'s
   `workflow_exec_id IS NOT NULL` filter is not itself index-satisfied, is
   evaluated per candidate row during the same ordered walk, and the scan
   *does* still stop early at `LIMIT 5` without a `Sort` node — for every
   queue except a pathological one. Whatever distinguishes
   `claim_task_query()`'s tested predicates from that case — `SubPlan`-bearing
   filters (`EXISTS`, `jsonb_array_elements`) versus a plain scalar NULL
   check, or something else — is not established here. What issue #1177
   establishes is narrower and still load-bearing: for the specific query and
   predicates tested, sort-elision does not survive adding any one of them;
   that is demonstrably not a `CASE`-key-specific problem, but it is not
   shown to be a universal one either. With or without the `CASE` key, this
   alone makes every claim O(backlog) in this fixture.
2. **`FOR UPDATE SKIP LOCKED` additionally disables the bounded Top-N sort**
   once (1) has already forced a `Sort` node to exist for the locked variant.
   Without `FOR UPDATE`, the same sticky-predicate diagnostic restores a
   bounded Top-N heapsort (in-memory, no disk spill) — it still scans the
   full eligible set to get there, but stays in memory, whereas the locked
   variant's sort is unbounded and spills to disk past a few hundred
   thousand rows (`Sort Method: external merge Disk: 5640-7057kB` in the
   #1177 fixture). This unlocked comparison uses a **parallel**
   `Parallel Index Scan using idx_harvest_tq_poll`, per the issue's own
   excerpt, rather than the serial scan in (1); the excerpt doesn't show
   whether a `Gather` or `Gather Merge` sits above it, so — unlike the locked
   case — this page does not claim that unlocked sort is redundant, only that
   it stays bounded and in-memory rather than spilling to disk. The
   bounded-versus-unbounded/disk-spill contrast holds regardless of that
   ambiguity, since both figures come from the same measured `EXPLAIN`
   output.

A semantically-identical rewrite — the ordered scan wrapped in a subquery,
with the residual filter applied as an outer `WHERE` — does not help either,
for the same sticky-predicate case; the planner flattens it back into the
identical collapsed shape. This is not a syntax-sensitivity quirk with a
free rewrite.

**This reproduction is issue #1177's own**, cited here rather than
independently re-run for this page. Unlike
[the queue-pause anti-join fix](#the-queue-pause-anti-join-fix) and
[the concurrency-key gate fix](#the-concurrency-key-gate-fix), it has not
(yet) been folded into `claim_bench_support.rs`'s scenario harness or given
a `docs/perf-artifacts/` capture of its own — doing so is future work, not a
blocker for correcting the attribution here. One predicate needs its own
caveat: the concurrency-key row above was captured against the correlated
`COUNT(*)` shape that predated
[the concurrency-key gate fix](#the-concurrency-key-gate-fix) below, which
has since replaced it with a CTE-backed lookup. That specific predicate's
contribution to the collapse has not been independently re-tested against
the current query; the other nine are unaffected by that fix and remain as
implemented today.

**Multiple queues: partially controlled for, not fully.**
`idx_harvest_tq_poll` leads with `queue_name`; for `queue_name = ANY($1)`
over several values, its output is grouped by queue rather than necessarily
a single global `priority`/`scheduled_at` order, and merging those groups
can itself require a `Sort` — independent of any residual predicate. Issue
#1177's own baseline (the identical `queue_name = ANY($1)` binding, no added
predicate — "each added alone to the base query") already functions as a
same-array no-residual control: it shows `Index Scan using
idx_harvest_tq_poll`, **no `Sort` node at all**, whatever `$1` held in that
reproduction. That rules out multi-queue ordering as the explanation for the
ten-predicate collapse *in that fixture specifically* — the `Sort` those ten
scenarios needed is absent from the zero-predicate baseline run against the
identical binding. What remains unconfirmed: issue #1177's own text does not
say how many queue names `$1` actually held (its fixture description
mentions rows seeded into a single `default` queue, which would make this a
non-issue for that reproduction specifically), and this page's own
attribution-table scenarios default `Scenario.queues` to 4 (see
[known limitations](#known-limitations)) — a separate harness this
reproduction was not run against. Whether the ten-predicate finding
transfers to a genuinely multi-queue bind has not been checked here.

**What this means for the query as it stands today:** there is no realistic
deployment shape that gets the cheap index-ordered plan back, because
`claim_task_query()` always carries at least the `schedule_to_close_at`
check, the sticky/session OR-chains, and the queue-pause and activity-pause
anti-joins unconditionally — dropping just the `CASE` key would not be
sufficient, and no single index can make the `sticky`/`session`/
`schedule_to_close` scalar checks, the concurrency-key gate, three different
`EXISTS` subqueries against three different tables, and the
`jsonb_array_elements` capability walk simultaneously sargable against one
ordered index — eleven residual predicates in total, not the ten this
section's own reproduction tested (see above).

**This page does not propose a query change for it.** Per the same
measure-before-tune discipline issue #786 established, a genuine fix here
looks architectural — e.g. a seek-and-refine restructuring (claim an ordered
batch of candidate ids, apply the residual filters and `FOR UPDATE SKIP
LOCKED` to the small batch, retry on an empty batch) — and that changes
claim-fairness/latency guarantees under contention in ways that need
checking against this hot path's documented advisory-lock-ordering,
exactly-once-claim, and `SKIP LOCKED`-concurrency-safety invariants by
someone with full context on `queue.rs`. It is out of scope for this page and
is not decided here; it is tracked separately as issue #1340.
`docs/assays/0005-claim-batched-seek-and-refine.md` prototyped that shape and
`docs/performance-claim-batched-seek-and-refine.md` measures a real,
DB-tested implementation (`queue::claim_task_batched`, additive, not wired
into the default claim path) against the single-row query above.

> **Follow-up (issue #1971):** the default claim now reads a bounded,
> index-ordered window per queue head before this scan, and runs this scan
> only as a fallback. It keeps the claim order exactly, so it needs no
> sign-off on a fairness change. See
> [the seek window](#the-seek-window-issue-1971).

This also corrects, without fully resolving, the
[known limitations](#known-limitations) bullet that called `schedule_to_close`
(#378), worker sessions (#606) and sticky routing (#235) "cheap inline column
tests": reproduced here, each independently defeats sort-elision regardless
of the value it is tested against, so "cheap" was never an established
finding — it was this page's own retracted reading of their *plan-eligibility*
effect. Their marginal *cost* on the attribution table above is a different
question: in the full production query the `CASE` key and the always-present
queue-pause/`schedule_to_close`-adjacent predicates already force the same
collapsed plan shape regardless of any one of these three predicates, so
none of their incremental contributions can be isolated through a
plan-shape change — that needs the seed-variant scenario work
[known limitations](#known-limitations) already calls for. That work has
since been done for all three — `schedule_to_close` (#378, PR #1339),
worker sessions (#606, PR #1358), and sticky routing (#235,
[`docs/performance-sticky-routing.md`](performance-sticky-routing.md)) — see
the [known limitations](#known-limitations) bullet above — by holding the
same already-collapsed plan shape fixed and measuring each column's
marginal buffer/storage cost directly, rather than trying to isolate it
through a plan-shape change that #1177 shows does not happen either way.

**Zero engine impact.** Like issue #786 and every fix on this page, this
finding changes nothing about `claim_task_query()`: no new `WorkflowEvent`
variant, no migration, no schema change, no public API change, and the claim
query is byte-for-byte unchanged. This page is the measurement, not the fix.

## The queue-pause anti-join fix

Point 3 above — `loops=10000` on the queue-pause anti-join — describes a real
cost, but every scenario elsewhere on this page evaluates it against an empty
`harvest_queue_pauses` (see [known limitations](#known-limitations)), so it was
flagged, never measured. This section closes that gap with a dedicated harness
variant that seeds an *active* pause on one of the worker's polled queues, then
fixes the predicate the measurement indicts.

**Mechanism.** `claim_task_query()`'s pre-fix anti-join
(`NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name =
harvest_task_queue.queue_name)`) is *correlated*: Postgres re-evaluates it once
per candidate row the outer scan visits, not once per claim. The fix replaces
it with a `MATERIALIZED` CTE that reads the (small, low-cardinality) pause
table once per claim into an array, then tests membership with a plain
`<> ALL(...)`:

```sql
paused_queues AS MATERIALIZED (
    SELECT COALESCE(array_agg(queue_name), ARRAY[]::text[]) AS names
    FROM harvest_queue_pauses
    WHERE queue_name = ANY($2)
)
...
CROSS JOIN paused_queues
...
NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))
```

The array is bounded by `$2` — the worker's own polled-queue list, typically
single digits — never a scan of the whole pause table.

**Measurement.** One cold claim (`EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS,
TIMING OFF)`), four polled queues, one of the four actively paused, against the
reference environment above. Full artifacts (before/after `EXPLAIN` at each
backlog depth, plus a `pg_stat_statements` snapshot) are committed under
[`docs/perf-artifacts/queue-pause-claim-anti-join/`](perf-artifacts/queue-pause-claim-anti-join/).

| Backlog | Buffers (before) | Buffers (after) | Δ |
|--:|--:|--:|--:|
| 1 000 | 1 292 | 47 | **-96.36%** |
| 10 000 (headline) | 12 743 | 248 | **-98.05%** |
| 100 000 | 9 008 | 2 251 | **-75.01%** |

At 1k and 10k the mechanism is exactly the one the plan above describes: the
anti-join subnode itself goes from `loops=10000, Buffers: shared hit=12500`
(98.1% of the statement's own buffer cost at 10k) to a CTE evaluated
`loops=1, Buffers: shared hit=5`. At 100k the picture is more interesting:
Postgres's *own* planner already escapes the `loops=N` shape in the **pre-fix**
plan — it switches to a `Merge Anti Join`, since one side (the one-row pause
set) sorts for free — so the anti-join itself is cheap there either way (~2
buffer hits before, ~5 after). The 100k delta instead comes from a secondary,
plan-shape effect the rewrite enables: once the correlated form is gone, the
planner no longer needs *sorted* input from the base table to support a merge,
and switches the base scan from an index scan (`idx_harvest_tq_poll`, 8 983
buffers) to a plain sequential scan (2 223 buffers) — cheaper here because the
table fits comfortably in a handful of large sequential reads. This is reported
honestly rather than folded into "the same mechanism at every scale": the fix
is unambiguously good everywhere measured, but *why* varies with the
scale-dependent plan Postgres already chooses.

**Corroboration.** Wall-clock execution time moved in the same direction as
buffers by more than 2x only at the headline scale (1 372 ms → 123 ms, 11.2x)
— the bar this page's own methodology sets for treating wall-clock as
corroborating evidence. At 1k it improved modestly (2.16 ms → 1.56 ms, well
under 2x) and at 100k it was flat (1 401 ms → 1 421 ms) — the "after" plan
spills *more* to a temp-file external sort at that scale (810 → 1 417 pages
written), because the wider intermediate row (each candidate row now carries
`paused_queues.names` through the join before the anti-join filter narrows it)
costs more to sort even though fewer buffers are touched to produce it.
Buffers, not wall-clock, is what this fix is measured against; the 100k
wall-clock flatness is reported for completeness, not hidden.

**Cumulative, real-claim-loop evidence.** A `pg_stat_statements` snapshot of
7 501 real `claim_task()` calls draining the full 10k-row headline backlog (one
queue paused throughout): total buffers **18 671 000 → 3 773 247**
(**-79.79%**). Lower than the single-cold-claim -98.05% because later claims in
the drain face a shrinking, already-less-pathological candidate set on both
sides of the fix — expected, not a discrepancy.

**Equivalence.** Both before and after runs claim the identical 7 500 of 10 000
rows and never touch the actively paused queue's rows (proven end-to-end by
`tests/integration/queue_pause_tests.rs::claim_query_excludes_paused_queues_end_to_end`,
which also covers resuming the queue). Reproduce with
`cargo xtask perf queue-pause-claim`, which needs either
`HARVEST_TEST_DATABASE_URL` (an admin connection string) or a reachable Docker
daemon for its testcontainer fallback — not both.

## The pause-array-size sweep (issue #1215)

The fix above closes the queue-pause anti-join's per-row cost, but every
measurement on this page still tests both pause tables at a single array
size: one active pause, or none. Issue #1215 swept array size instead — 0,
1, 20 and 199 ballast rows, each excluding zero real candidate rows (0%
selectivity, isolating array width from backlog depth the same way issue
#1177 isolates predicate presence from selectivity). The `paused_activities`
sweep is crossed against every depth in the published `BACKLOG_SWEEP`
(1,000 / 10,000 / 100,000), not held at the headline depth alone — the
queue-pause sweeps stay at the 10,000-row headline, since they answer a
yes/no bound question the query already settles identically at every depth,
not a magnitude question depth could shift. Full artifacts are committed
under [`docs/perf-artifacts/pause-array-size/`](perf-artifacts/pause-array-size/),
reproducible via
`cargo xtask perf pause-array-size-claim`.

| Predicate | Backlog | Worker's own `$2` | Ballast pauses seeded | `paused_*` array size | Sort method |
|:--|--:|:--|--:|--:|:--|
| `paused_activities` (#807) | 1 000 | 4 queues | 0 / 1 / 20 | 0 / 1 / 20 | quicksort, in memory |
| `paused_activities` (#807) | 1 000 | 4 queues | 199 | 199 | external merge, 6 368kB disk |
| `paused_activities` (#807) | 10 000 | 4 queues | 0 / 1 | 0 / 1 | quicksort, in memory |
| `paused_activities` (#807) | 10 000 | 4 queues | 20 | 20 | external merge, 7 504kB disk |
| `paused_activities` (#807) | 10 000 | 4 queues | 199 | 199 | external merge, 63 656kB disk |
| `paused_activities` (#807) | 100 000 | 4 queues | 0 | 0 | external merge, 15 280kB disk |
| `paused_activities` (#807) | 100 000 | 4 queues | 1 | 1 | external merge, 18 432kB disk |
| `paused_activities` (#807) | 100 000 | 4 queues | 20 | 20 | external merge, 74 992kB disk |
| `paused_activities` (#807) | 100 000 | 4 queues | 199 | 199 | external merge, 635 488kB disk |
| `paused_queues` (#619) | 10 000 | 4 queues (typical) | 0 / 1 / 20 / 199 | 0 (none of these ballast queues are in `$2`) | quicksort, in memory |
| `paused_queues` (#619) | 10 000 | 203 queues (atypical) | 0 | 0 | quicksort, in memory |
| `paused_queues` (#619) | 10 000 | 203 queues (atypical) | 199 | 199 | external merge, 40 704kB disk |

For `paused_activities`, ballast seeded and array size are always equal — it
reads the whole table unconditionally, so nothing filters the array down.
For `paused_queues`, they diverge exactly when `$2` excludes the ballast:
the typical-worker rows above seed up to 199 pauses but never widen the
array past zero, because `$2` (this worker's 4 polled queues) never
includes any of the seeded names. The Sort Method column tracks array
size, not ballast count, in every row — consistently zero disk cost while
the array stays at zero, regardless of how large the underlying pause
table grows.

**`paused_activities` has no bound to protect it, and the array-size
threshold that spills it is itself lower at greater backlog depth.** It
reads the whole `harvest_activity_pauses` table on every claim, so array
size tracks the pause table's total population directly. At the
10,000-row headline depth, twenty paused activity types — a realistic
response to a multi-service incident, not an edge case — is enough to
spill the claim sort to disk; that is far below the
[few-hundred-thousand-row depth](#any-residual-predicate-defeats-sort-elision-issue-1177)
issue #1177's own locked-scenario reproduction needed to trigger the same
spill against an empty pause table. At 1,000 rows the threshold is higher
(between 20 and 199). At 100,000 rows this sweep found the sort already
spilling with **zero** paused activities — a backlog-depth-driven spill
this page's own [claim-latency-vs-backlog-depth table](#claim-latency-vs-backlog-depth)
is already consistent with, independent of this predicate; array size
still compounds it further there, from 15 280kB at zero paused activities
to 635 488kB at 199.

**`paused_queues` stays cheap only while the worker's own bind stays
small.** [The `$2` bound above](#the-queue-pause-anti-join-fix) keeps a
typical worker's array width capped at its own polled-queue count, so 199
fleet-wide pauses on queues this worker never polls never widened its array
past zero real elements, and the sort stayed in-memory throughout. The same
mechanism does reappear once a worker's own `$2` bind is itself wide:
pairing 199 polled queues with 199 matching pauses reproduced the identical
disk-spill shape. A worker subscribed to hundreds of distinct queues is not
this page's measured or expected deployment shape (`Scenario.queues` holds
at 4 everywhere else on this page), so this is reported as a confirmed
mechanism, not a claimed realistic exposure — unlike `paused_activities`,
whose exposure needs no unusual worker shape at all.

**Zero engine impact.** Like every other finding on this page, this changes
nothing about `claim_task_query()`: no code-shape fix is proposed here, only
a documented cost and a committed regression surface (see
`tests/integration/claim_budget_tests.rs::zz_capture_pause_array_size_claim_evidence`).

## The concurrency-key gate fix

The `concurrency_key` row above — flagged as "the one genuinely expensive
predicate on the claim path" — was measured, not yet fixed, when this page
first shipped. This section closes that gap: it fixes the predicate the
attribution table indicts and measures the result against the same headline
scenario the +644% figure came from.

**Mechanism.** `claim_task_query()`'s pre-fix per-key concurrency gate
(issue #247) is a *correlated* `COUNT(*)` subquery on the candidate side:

```sql
( concurrency_key IS NULL
  OR concurrency_cap IS NULL
  OR ( SELECT COUNT(*) FROM harvest_task_queue inner_q
       WHERE inner_q.concurrency_key = harvest_task_queue.concurrency_key
         AND inner_q.task_type = harvest_task_queue.task_type
         AND inner_q.state = 'RUNNING'
         AND inner_q.worker_id IS NOT NULL
     ) < harvest_task_queue.concurrency_cap
)
```

Postgres re-evaluates this once per candidate row the outer scan visits, not
once per claim — the same anti-pattern as the queue-pause predicate above, but
here the subquery scans `harvest_task_queue` for `RUNNING` rows sharing the
same key rather than a small operator-facing pause table, so its cost is
*load*-dependent (it grows with the `RUNNING` population), not just
*depth*-dependent. The fix replaces it with two `MATERIALIZED` CTEs, computed
once per claim rather than once per candidate row:

```sql
concurrency_pending_keys AS MATERIALIZED (
    SELECT DISTINCT concurrency_key, task_type
    FROM harvest_task_queue
    WHERE queue_name = ANY($2)
      AND state = 'PENDING'
      AND scheduled_at <= NOW()
      AND concurrency_key IS NOT NULL
      AND concurrency_cap IS NOT NULL
),
concurrency_running_counts AS MATERIALIZED (
    SELECT t.concurrency_key, t.task_type, COUNT(*) AS running_count
    FROM harvest_task_queue t
    WHERE t.state = 'RUNNING'
      AND t.worker_id IS NOT NULL
      AND t.concurrency_key IN (SELECT concurrency_key FROM concurrency_pending_keys)
    GROUP BY t.concurrency_key, t.task_type
)
...
( concurrency_key IS NULL
  OR concurrency_cap IS NULL
  OR COALESCE((
       SELECT rc.running_count FROM concurrency_running_counts rc
       WHERE rc.concurrency_key = harvest_task_queue.concurrency_key
         AND rc.task_type = harvest_task_queue.task_type
     ), 0) < harvest_task_queue.concurrency_cap
)
```

`concurrency_pending_keys` bounds the second CTE's join to only the keys
actually present in the current backlog (never the whole `RUNNING`
population), and both CTEs are evaluated once regardless of how many
candidate rows are later filtered against them. The `claimed` CTE's
authoritative, race-safe recheck — the same correlated `COUNT(*)`, guarded by
`pg_try_advisory_xact_lock(hashtext(candidate.concurrency_key)::bigint)`, run
once on the single winning row after it is already locked — is untouched: the
fix rewrites only the *filtering* pass over many candidate rows, not the
*authoritative* recheck on the one row that wins the claim. Confirmed
byte-for-byte identical before/after: at the hot-contention scale below, both
plans show the identical
`Aggregate (actual rows=1 loops=1) Buffers: shared hit=10` /
`Bitmap Heap Scan ... Heap Blocks: exact=8` subtree for that recheck node.

**Measurement.** `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS, TIMING OFF)`
of a single cold claim, isolated to the concurrency-check subtree specifically
— the part of the plan this fix changes — against the reference environment
above. Full artifacts (before/after `EXPLAIN` at each `BACKLOG_SWEEP` depth,
plus a hot-contention variant and a `pg_stat_statements` snapshot) are
committed under
[`docs/perf-artifacts/concurrency-key-claim-predicate/`](perf-artifacts/concurrency-key-claim-predicate/).

| Scenario | Buffers, concurrency-check subtree (before) | Buffers (after) | Δ |
|:--|--:|--:|--:|
| idle, backlog=1 000 | 1 000 (`loops=1000`) | 1 (CTE never executed; the `RUNNING`-side probe short-circuits) | **-99.9%** |
| idle, backlog=10 000 (headline) | 10 000 (`loops=10000`) | 1 (never executed) | **-99.99%** |
| idle, backlog=100 000 | 100 000 (`loops=100000`) | 1 (never executed) | **-99.999%** |
| hot contention (10 000 backlog + 2 000 `RUNNING` rows spread across the same ~256 keys) | 98 124 (`loops=10000`) | 733 (`concurrency_pending_keys`: 333 + `concurrency_running_counts`: 400, both `loops=1`) | **-99.25%** |

At every idle depth, Postgres's own planner *lazily skips*
`concurrency_pending_keys` entirely — the plan reports it `(never executed)`
— because the cheaper `concurrency_running_counts` probe returns 0 rows first
via `COALESCE(..., 0)`, and nothing in an idle backlog has a `RUNNING` peer to
check. The pre-fix plan has no equivalent short-circuit: the correlated
subquery runs once per candidate row regardless of whether any `RUNNING` row
could possibly exist, so its buffer cost tracks the loop count 1:1 (1 000 →
10 000 → 100 000, exactly matching backlog depth). Under hot contention, where
the short-circuit can't fire (`concurrency_pending_keys` materializes
`actual rows=256 loops=1`), the pre-fix candidate-side aggregate instead costs
98 124 buffers across its 10 000 loops — each of those 10 000 independent
per-row probes now does real index-scan work against the populated `RUNNING`
rows — where the fixed version pays that cost exactly once, covering all 256
distinct keys in one pass.

A pre-existing external-merge sort spill at the 100 000-row idle depth
(`Sort Method: external merge  Disk: 18384kB`) is present, at the identical
disk size, in both the before and after plans — this fix does not introduce or
change it (see issue #1215, which targets a different part of the query).
Likewise the base-table scan feeding the `ORDER BY … LIMIT` is unchanged in
shape between before and after at every depth (see issue #1177) — this fix
touches only the concurrency-check predicate, not the candidate
ordering/pushdown. The specific scan type at the 100 000-row depth can itself
vary *across* separate script runs (an earlier run captured a `Seq Scan`
where this run captured an `Index Scan using idx_harvest_tq_poll`, purely
from `ANALYZE` statistics/row-layout differences between fresh fixture
builds — the same class of variance noted for the cumulative buffer count
below); what stays constant within a single run's before/after pair, and
what this claim actually depends on, is that the *before* and *after* halves
of the same run always match each other.

**Corroboration.** Wall-clock execution time for a *single* cold claim is
**not** admissible corroboration at idle scale: it is flat to slightly worse
at backlog=10 000 (116.7 ms → 143.4 ms) and backlog=100 000 (1 629.0 ms →
1 855.9 ms), neither >2x nor in the same direction as the buffer win — the
concurrency-check subtree shrinks from tens/hundreds of thousands of buffers
to essentially nothing, but that subtree is a small fraction of a single
query's total cost at idle scale, where the `ORDER BY`/sort work
[the plan](#the-plan) already identifies as the dominant cost still
dominates. Buffers, not wall-clock, is what the idle-scale rows above are
measured against; this page does not claim a single-query wall-clock win it
did not observe.

At hot contention, wall-clock moves the same direction as buffers by more
than 2x — the bar this page's own methodology sets for treating it as
corroborating evidence: **1 573.3 ms → 311.5 ms (5.05x)**, alongside the
-99.25% buffer reduction above.

**Cumulative, real-claim-loop evidence.** A `pg_stat_statements` snapshot of
10 001 real `claim_task()` calls draining the full 10 000-row headline
backlog (the same `ClaimGate::ConcurrencyKey` scenario the +644% p50 figure
was measured under — 256 distinct keys, cap high enough never to block):
total buffers **1 385 001 432 → 10 727 317** (**-99.23%**, 129.1x fewer
buffers for the identical drain). Far larger than the single-cold-claim
reduction above, because the pre-fix cost *compounds* across the drain: each
of the 10 000 sequential `claim_task()` calls independently re-scans the
remaining candidate backlog through its own correlated subquery, so the total
work across a full drain grows roughly with the *square* of backlog depth
(10 000 + 9 999 + … candidate-row evaluations, each paying its own per-row
subquery cost), where the fix's per-call cost stays flat — bounded by
distinct-key cardinality and the `RUNNING` population, not by the shrinking
remaining backlog.

The absolute *before* buffer count is sensitive to physical row/page layout
after `ANALYZE`: an earlier run of this same script measured
**2 492 987 808 → 10 938 903** on an identically-shaped fixture, roughly 1.8x
higher on the *before* side than the **1 385 001 432** figure above, because
the correlated subquery's cost depends on how `RUNNING`/`PENDING` rows happen
to land on disk, while the fixed version's flat, bounded CTE cost barely
moved between runs (10 938 903 → 10 727 317, -1.9%). The *relative* reduction
is what to trust across reruns: both landed in the same -99%/100x+ regime,
comfortably clearing this page's impact floor either way; reproduce it
yourself rather than pinning to either absolute number.

**Equivalence.** Both before and after runs claim the identical
10 000-of-10 000 claimable rows (`claimed=10000 of 10000 claimable` in both
`{before,after}-fixture-summary.txt`), with identical seeded/claimable row
counts at every swept depth and an identical hot-contention seed shape
(`running_rows_added=2000` in both). `calls=10001` matches exactly between
before and after in the `pg_stat_statements` snapshot — the fix changes
per-call cost, not the number of claim attempts needed to drain the backlog.
Correctness of the underlying enforcement is unchanged and covered by
`tests/integration/integration_e2e.rs`'s existing
`concurrency_cap_limits_concurrent_claims_cluster_wide`,
`concurrency_cap_shared_key_budget_is_not_doubled`,
`concurrency_cap_failure_frees_slot_and_does_not_wedge_queue`,
`concurrency_cap_null_key_tasks_are_unaffected_by_saturated_key` and
`per_key_concurrency_cap_enforced_across_fleet` (unmodified by this change; all
five pass unchanged against the fixed query). Two new unit tests —
`queue::tests::claim_query_concurrency_gate_matches_the_authoritative_recheck`
and
`queue::tests::concurrency_gate_ctes_are_defined_and_referenced_exactly_once_each`
— pin the query's shape directly. Reproduce with
`cargo xtask perf concurrency-key-claim`, which needs
either `HARVEST_TEST_DATABASE_URL` (an admin connection string) or a reachable
Docker daemon for its testcontainer fallback — not both.

### Known limitation: cost scales with distinct concurrency-key cardinality

> **Follow-up (issue #1971):** this limit now applies to the full scan only.
> The default claim reads `concurrency_running_counts` only when it falls
> back. Its window scan runs the same per-row lookup on `seek_running_counts`.
> That CTE counts the `RUNNING` rows of the window keys only. A fair claim
> and an ageing claim still run the full scan. See
> [when the window falls back](#when-the-window-falls-back).

The committed hot-contention fixture above uses 256 distinct concurrency
keys — the harness's fixed `KEY_CARDINALITY` constant
(`tests/integration/claim_bench_support.rs`) — and at that cardinality the
fix is unambiguously a win (733 buffers vs 98 124, -99.25%). That number does
not generalize to arbitrarily many distinct keys, and this is a real,
confirmed limit of the fix, not a hypothetical one.

The candidate-side gate is a correlated scalar subquery —
`COALESCE((SELECT rc.running_count FROM concurrency_running_counts rc
WHERE rc.concurrency_key = … AND rc.task_type = …), 0) < concurrency_cap` —
evaluated once per candidate row. `concurrency_running_counts` is a
`MATERIALIZED` CTE, and a CTE has no index: PostgreSQL always resolves a
lookup against one with a linear `CTE Scan`, regardless of `MATERIALIZED` or
the CTE's own size. The committed
`after-claim-backlog-10000-hot-contention.explain.txt` already shows this
node — `CTE Scan on concurrency_running_counts rc (loops=10000)`, filtering
out 255 of 256 rows on every one of the 10 000 loops — it just costs little
enough at 256 keys (≈1-2 pages, fully cached) to stay invisible in the
subtree-total table above. Re-running the same shape with 5 000 distinct
keys instead of 256 (all other parameters held fixed: 10 000-row backlog,
2 000 `RUNNING` rows, `NON_BLOCKING_CAP`) reproduces a **1 600 ms** single
claim, worse than the pre-fix baseline's own hot-contention wall-clock
(1 573.3 ms, see above) — the fix's own per-candidate-row `CTE Scan` becomes
the dominant cost once distinct-key cardinality is large enough. The
underlying shape is O(candidate rows × distinct running key/type pairs);
256 keys keeps that product small, thousands of keys does not.

Three pure query rewrites were evaluated as replacements for the candidate-
side gate and rejected, each confirmed by `EXPLAIN (ANALYZE, BUFFERS,
VERBOSE, SETTINGS)` against a from-scratch reproduction of both the idle
(10 000-row, 256-key, zero `RUNNING`) and high-cardinality (5 000-key)
scenarios:

- **`LEFT JOIN` to a `GROUP BY`-aggregated running-count subquery.** Turns
  the per-row `CTE Scan` into a single hash lookup: 5 000-key hot-contention
  cost drops to 24.1 ms (66x faster than the correlated form, and fewer
  buffers: 377 vs 713). But it regresses the *idle* case from ~1-4 buffers
  (the correlated form's lazy `(never executed)` short-circuit) to ~232
  buffers at a 10 000-row idle backlog, because any `LEFT JOIN`-shaped
  formulation defeats PostgreSQL's ability to push `ORDER BY … LIMIT`
  through the ordered `idx_harvest_tq_poll` scan feeding the candidate
  selection.
- **`LEFT JOIN LATERAL`** — the same regression, same magnitude (idle-depth
  buffers move from ~1-4 to ~230, scaling linearly with backlog depth from
  there).
- **`LEFT JOIN LATERAL` with `enable_hashjoin`/`enable_mergejoin` disabled**
  (forcing a Nested Loop), and again with `enable_seqscan`/`enable_bitmapscan`
  also disabled (forcing the planner onto `idx_harvest_tq_poll` — the same
  index whose ordering the correlated form exploits) — neither recovers the
  idle-case short-circuit. Even driven by a plain, ordered `Index Scan` on
  the outer side, PostgreSQL still inserts an explicit `Sort` and evaluates
  the full joined result before `LIMIT` applies (buffers actually rose to
  916, since the plain Index Scan touches every leaf and heap page the
  Bitmap/Seq Scan alternatives could skip). This is not a planner-tuning
  gap: PostgreSQL cannot apply `LIMIT`-pushdown-through-ordered-scan to a
  join whose filter references the joined side, independent of which
  physical join algorithm is chosen — only a scalar subquery evaluated
  lazily in the outer `WHERE` clause gets that optimization, and a CTE
  cannot back one with an index.

The one formulation that would plausibly get both properties — a correlated
subquery in the same shape as the *authoritative* recheck in the `claimed`
CTE below (which already scans the base table, not a CTE, and is cheap
because it runs at most `LIMIT`-many times, not once per candidate) — needs
a new supporting partial index (e.g. on
`(concurrency_key, task_type) WHERE state = 'RUNNING' AND worker_id IS NOT
NULL`) to make each per-candidate-row lookup an indexed probe instead of a
CTE linear scan. Adding an index is outside what this PR changes
unilaterally; see the review discussion on this PR for the concrete proposal
and open question.

**That proposal was measured and killed:**
`docs/assays/0003-concurrency-gate-cardinality-index.md` (ledger #3) found
the partial-index rewrite fixes this exact 5,000-key blowup (~48.8x faster
than control) without regressing the 256-key case, but at zero `RUNNING`
rows it costs ~10,000 real per-candidate-row index probes where the current
fix costs ~10,000 near-free probes of a small, resident, empty CTE — 200x+
over its pre-set idle-cost line, at any key cardinality. Re-assaying this
exact formulation without new information is a re-dig; see that report for
what else remains untested.

**The un-re-chartered pit ledger #3 left open was also measured and
killed, a different way:**
`docs/assays/0004-concurrency-gate-deferred-recheck.md` (ledger #4) tried
removing the candidate-side gate entirely — no predicate, no new index —
and enforcing the cap only in the `claimed` CTE's existing authoritative
recheck, retrying against the next candidate on a failed recheck. Idle cost,
the 5,000-key blowup, and the 256-key case all pass decisively (idle ties
the committed fix; 5,000-key is 218.5x faster than control; 256-key is 30.4x
faster than control). It still kills, on a line neither #3 nor the committed
fix needed: a 50-row adversarial fixture where the highest-priority PENDING
rows are themselves keyed to an already-saturated concurrency key costs
313.8ms against a 100ms line, because each retry re-runs the full
candidate-selection scan and nothing bounds how many consecutive
high-priority rows can share a saturated key — an unbounded,
workload-dependent worst case neither prior candidate has. (`LEFT JOIN
LATERAL` + planner hints, the *other* shape #3 named, was never re-tested:
the three-rewrites section above already closes it.)

**A third shape — batching #4's per-row retry into a single-round-trip
per-batch fetch, the specific rewrite issue #1340 was deferred pending —
was measured and also killed, on its pre-registration's arithmetic and on a
narrower mechanism than first reported:**
`docs/assays/0005-claim-batched-seek-and-refine.md` (ledger #5) fetches the
top 50 ordered candidates per round trip, then walks them procedurally
applying the production path's own per-candidate advisory-lock-and-recheck
(`queue.rs:750-770`) rather than a batch-wide snapshot. Idle cost, the
5,000-key blowup, the 256-key case, and both adversarial fixtures'
wall-clock all pass decisively; batch-count scaling under adversarial depth
is linear, not catastrophic. It still kills: both adversarial fixtures
resolved in one more batch than their pre-registered "exactly N" line
allowed, because that line's own formula undercounted by the one slot the
claimable row itself occupies. Five rounds of post-review (Codex) further
found: the report had mischaracterized the candidate fetch as an
index-ordered seek through `idx_harvest_tq_poll`; the archived `EXPLAIN`
output shows a `Seq Scan` of the whole matching backlog instead (the same
shape the committed fix's own control query plans as, at this apparatus's
10,000-row depth), and a forced-index diagnostic shows forcing the index
doesn't recover a bounded scan either — still reads every matching row,
costs more, no `LIMIT` pushdown (a proposed alternative explanation, that
the assay's own added tiebreak column caused this, was checked directly
and did not hold up). Separately, the first fix's winner-pick used a stale
batch-wide snapshot with no serialization at all instead of the advisory
lock above — a real concurrency-correctness gap a single-session apparatus
can't surface on its own, fixed to match the mechanism ledger #4 already
had right (grading the fix against the original lines rather than
re-chartering was itself reviewed and defended: the lines never changed,
only an unsound implementation was corrected, and the fixture's own
adversarial scenarios already exercise the corrected mechanism's cost
without regressing). And the recheck's own cost, cited as "~1 buffer," is
34 buffers once the `RUNNING` population reaches 2,000 rows — cardinality
independence holds for distinct key count, not for `RUNNING` population
size, a distinction this apparatus's fixtures didn't separate. So the
assay's surviving claim is narrower than first reported: the per-candidate
recheck's cost is independent of distinct key count, and batching doesn't
cost more than the current (already `O(backlog)` at this depth) fix — not
that batching bounds cost as backlog depth grows, which remains untested.
That gap also surfaces an unresolved discrepancy against this page's own
#1177 baseline (reported there as a clean index scan with no `Sort` node,
at a much larger fixture); a corrected-arithmetic re-charter, a
depth-varying re-charter, that discrepancy, real concurrent-claimer
throughput, and cost when many in-batch rejections coincide with a large
`RUNNING` population all remain open, un-run pits.

Until a fix clears every line of some registered assay, deployments with
concurrency-key cardinality in the low hundreds (the tested, committed
range) get the full measured win above; deployments with concurrency keys
numbering in the thousands or more should expect the candidate-side gate's
cost to grow with that cardinality and are not covered by this fix's
evidence.

## The continuation band and the expired-run gate (issue #1824)

Issue #1824 adds two things to the claim statement. See
[`operations/claim-order.md`](operations/claim-order.md).

- **The order term.** The last sort key is now `scheduled_at` plus a
  30-second handicap for a new start, not plain `scheduled_at`.
- **The expired-run gate.** A `MATERIALIZED` set of expired `RUNNING` runs,
  and a `NOT EXISTS` test against it in `candidate`.

Measured on Postgres 16 with JIT off. The backlog was 20k `PENDING` rows in
one queue, of mixed types, at two priorities, with 25% new starts. Each
figure is the median of 12 runs.

| Case | Before | After | Order term only | Gate only |
|---|---|---|---|---|
| 0 expired runs | 36.5 ms | 54.7 ms | 55.4 ms | 36.8 ms |
| 200 expired runs at the head | 37.5 ms | 52.1 ms | 52.3 ms | 34.6 ms |
| 5k expired runs | 33.3 ms | 34.9 ms | 56.6 ms | 26.4 ms |

- **The gate costs about nothing.** It runs as a hashed subplan, once per
  claim. It reads `idx_harvest_executions_deadline` and
  `idx_harvest_executions_chain_deadline`. Since issue #1971 each index has
  its own branch, because the claim turns bitmap scans off. Rows that the
  gate removes also shrink the sort.
- **The order term costs about 18 ms at this depth.** The plan shape does not
  change: an index scan on `idx_harvest_tq_poll`, then a sort. Before, the
  sort keys followed the index order, so the sort input was almost sorted.
  The term breaks that for the new-start rows.
- **A cheaper term was tried and rejected.** A boolean "young new start" key
  ahead of plain `scheduled_at` gives the same 30-second bound. In an
  isolated sort test at the same depth, it took about 17 ms against 13 ms for
  the chosen term and 10.5 ms before.

No index can remove the sort. The sticky `CASE` key already forces it. See
[any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177).

## The seek window (issue #1971)

The sections above measure the full scan. Since issue #1971, the default
claim runs that scan only as a fallback. It first reads a bounded **seek
window** from the head of each polled queue. The claim order does not
change. Design record: [`docs/design/DESIGN-1971.md`](design/DESIGN-1971.md).

### Mechanism

- Each polled queue has four heads: one per task type, for continuations
  and for new starts. A new start is a row with `new_start AND
  attempt = 0`. Each head reads at most `queue::CLAIM_SEEK_WINDOW` (32)
  due rows from one ordered range of `idx_harvest_tq_claim_seek`.
- Inside one head, the claim due time follows `scheduled_at`. A
  continuation is due at `scheduled_at`, a new start 30 s later. So each
  head is already in claim order, `priority DESC, due ASC`. The due time
  itself cannot be an index key: `timestamptz + interval` is not
  immutable, and Harvest supports Postgres 13 and later.
- The task type in the index lets a claim for one kind skip the heads of
  the other kind. A saturated worker claims for one kind only.
- A pin head reads every live pin of this worker through
  `idx_harvest_tq_sticky_poll` and keeps the best 32.
- Each head scan skips the rows that a row-local gate rejects. These are a
  live pin to another worker, a session pin, an expired
  `schedule_to_close_at`, a paused activity, a `$6` name and a saturated
  type. Such a row then does not use a window slot.
- A guard keeps a window row only if no row outside the window can sort
  before it. A row outside a head sorts at or after the last row of that
  head. So a row must sort at or before the last row of each full head. A
  row pinned to this worker outranks the queue heads, and only a full pin
  head bounds it.
- The window candidate scan reads the rows that pass the guard by `ctid`
  and applies every gate. Each window row carries the `ctid` that its head
  scan read. Its row test matches no partial index on `PENDING` rows, and
  the claim turns bitmap scans off. So stale statistics leave only a TID
  scan or a scan of the whole table. See the stale-statistics result below
  and [the refine by TID](#the-refine-by-tid-issue-2547).
- When the window finds no candidate and a head is full, or when priority
  ageing is on, the same statement runs the full scan. A one-time filter
  gates it, and `EXPLAIN` shows it as `never executed` otherwise.
- The rate-limit debit, the advisory-lock recheck and the `claimed` update
  are unchanged.
- After the claim, the claim counts a capped key again in a fresh snapshot.
  Every claim path does this: the default, the by-id and the batched claim. See
  [the concurrency cap](#the-concurrency-cap-holds-through-commit).

### The claim transaction

- `diesel::sql_query` never caches a statement, so the old claim parsed and
  planned its statement on every call. The default claim now goes through
  `CachedClaimQuery`, which diesel caches once per connection.
- The claim returns a fixed column list. A migration that adds a column to
  `harvest_task_queue` therefore does not change the result type of the
  cached statement.
- The transaction first sends `queue::CLAIM_PLAN_SETTINGS_SQL` in one
  batch: `SET LOCAL jit = off`, `SET LOCAL plan_cache_mode =
  force_generic_plan` and `SET LOCAL enable_bitmapscan = off`. Since issue
  #2651 that batch also holds the `BEGIN` of the transaction, so the
  settings cost no round trip of their own.
  - The plan carries the cost estimate of the full scan, which passes
    `jit_above_cost`.
  - A custom plan costs about 6 ms to plan on each call. On a small backlog
    that is more than the claim costs to run.
  - A bitmap scan reads every due row of a head and sorts them. The planner
    picks it when it estimates a head below the window size. A generic plan,
    skewed queues and stale statistics all give that estimate. On the issue
    #1956 fixture at 10K pending rows, the bitmap form read 2,515 buffers.
    The ordered form read 721.
- A claim with priority ageing on sends `queue::CLAIM_AGEING_PLAN_SETTINGS_SQL`
  instead, without the bitmap setting. Ageing always runs the full scan,
  which reads faster with bitmap scans: 16K buffers against 46K at 100K
  pending rows. Postgres keeps a cached plan when a setting changes, so the
  ageing claim starts with a comment and caches as its own statement.

### Claim cost against backlog depth

The fixture is the deep-backlog generator of issue #1956, from PR #2045.
It is the shape that issue #1956 asks every claim change to report against:

- seed 1971 and 64 queues with power-skewed sizes;
- 4,096 concurrency keys on half the runs, capped at 32;
- 1% `RUNNING` rows, up to a fleet of 1,024 slots;
- 5% future rows and 10% dead tuples at the head of the backlog;
- one workflow task per four rows.

Each figure is the median of four `EXPLAIN (ANALYZE, BUFFERS)` runs of the
prepared claim statement, each rolled back, on Postgres 16 with JIT off. The
old claim runs with a custom plan, as it did. The new claim runs with the
generic plan and the planner settings that it uses. "4 queues" polls the
four largest queues. "64 queues" polls all of them.

| pending rows | 4 queues, old | 4 queues, new | 64 queues, old | 64 queues, new |
|--:|--:|--:|--:|--:|
| 1,000 | 189 buf, 3.4 ms | 554 buf, 4.4 ms | 315 buf, 5.7 ms | 1,901 buf, 8.2 ms |
| 10,000 | 1,551 buf, 28 ms | 721 buf, 6.8 ms | 1,665 buf, 61 ms | 4,646 buf, 31 ms |
| 100,000 | 15,820 buf, spill, 560 ms | 2,884 buf, 12 ms | 15,538 buf, spill, 1.4 s | 7,920 buf, 46 ms |
| 1,000,000 | 124,641 buf, spill, 6.5 s | 3,649 buf, 38 ms | 986,040 buf, spill, 18 s | 8,700 buf, 185 ms |

- **The old claim grows with the backlog.** From 10K to 1M on 4 queues it
  reads 80 times the buffers, and it spills its sort from 100K.
- **The new claim does not.** From 10K to 1M its buffers grow 5 times on
  4 queues and 2 times on 64 queues, for 100 times the backlog.
- **The rest followed the `RUNNING` population.** Before issue #2744,
  `seek_running_counts` walked every `RUNNING` row: 9 rows at 1K, 897 at
  100K and the fleet cap of 1,024 at 1M. It now reads only the running rows
  of the window keys. See
  [the keyed claim page](performance-keyed-claim-running-counts.md). The
  dead tuples at the head cost a heap visit once, until
  Postgres marks their index entries dead.
- **A small backlog costs more, in milliseconds.** At 1K the window reads
  almost every row by index. The old full scan reads the small table at
  once. On 64 queues the window holds up to about 8,200 rows. Both cost a few
  milliseconds, and the old claim also planned on every call.

`claim_buffers_stay_flat_from_1k_to_100k_pending_rows` asserts the flat
shape in CI on the synthetic `claim_seek_tests` fixture. Its red run, before the
change, measured 1,248, 8,739 and 109,675 buffers, with a spill at 100K.

The issue #1215 case, 199 paused activities at a 100K backlog, no longer
spills: 109,321 buffers and a spill before, 535 buffers and no spill after.

**Stale statistics do not change the plan.** An `ANALYZE` saw 20 `PENDING`
rows among 400K terminal rows. Then 30K rows arrived. The claim reads 479 to
496 buffers, within 1% of the fresh plan. The window scan gives the planner
no partial index on `PENDING` rows, so it probes the primary key. Since
issue #2547 it reads each row by `ctid`, with a TID scan. Before the issue
#1971 window, the same case read 11,704 buffers through a bitmap head scan,
then 30,278 through a partial index.

**A drained backlog (issue #2547).** The case above held only when the
`ANALYZE` sample caught one of the 20 `PENDING` rows. The sample of 30,000
rows missed all 20 in about one run of five. A drained backlog is the same
case with certainty:

- The backlog drains, and an `ANALYZE` sees no `PENDING` row.
- The partial indexes keep the pages of the drained backlog, with a row
  count of 0.
- A burst arrives. Until the next autoanalyze, those statistics stay.

The planner then estimates each head as empty, so a plan that reads the
whole backlog can look as cheap as the ordered head scan. Two such plans
were found:

- Each queue head sorted all of `idx_harvest_tq_live_created`, and the pin
  head scanned it once more. On the fixture of
  `stale_statistics_keep_the_window_bounded` (4 queues, 400K terminal rows,
  a drained backlog and a burst of 30K), `trunk-dev` read 18,576 buffers,
  against 405 with fresh statistics. On a scratch fixture the cost grew
  with the burst: 1,566 buffers at 3K, 14,308 at 30K and 46,310 at 100K,
  379 ms per claim.
- `idx_harvest_tq_poll` also gives a head its order with no sort, because
  an equality makes the kind and the new-start flag constant. It filters
  those columns instead, so each empty head walks its whole queue. A
  review found this on a scratch fixture of 64 queues with one kind each,
  after sorts were turned off: 274,301 buffers, against 4,110 with fresh
  statistics.

The claim now turns sorts off (`SET LOCAL enable_sort = off`). Each head
writes its order so that one index alone gives it:

- A queue head tests the new-start flag with a range, `>=` and `<=`, and
  sorts on it first. Only `idx_harvest_tq_claim_seek` holds that column
  after the queue and the kind.
- The pin head reads its pins in a subquery that `OFFSET 0` keeps apart. It
  tests the worker with a range and sorts on it first. Only
  `idx_harvest_tq_sticky_poll` leads with that column.

The rows do not change: both columns are `NOT NULL`, so each range selects
the same rows as the equality. The test runs two layouts:

| layout | `trunk-dev`, stale | now, stale | now, fresh |
|:--|--:|--:|--:|
| 4 queues of both kinds, 400K terminal rows, 30K burst | 18,576 | 247 | 243 |
| 64 queues of one kind each, 90K burst | 974,412 | 4,097 | 4,093 |

`only_the_ordered_index_gives_a_head_its_order` drops both ordered indexes
in a transaction and asserts that each head scan must then sort. That
result does not depend on costs or data.

### Latency and throughput under contention

`pgbench` with 8 concurrent claimers on the 4-core box, each claim its own
transaction, on the issue #1956 fixture, polling the four largest queues.
200 claims per row, 800 for the new claim at 1M.

- "Old" is the old claim: the full scan, parsed and planned on every call
  (`-M extended`). "JIT on" is the server default.
- "New" is the new claim: the seek window, cached once per connection
  (`-M prepared`), with the planner settings of the claim transaction.

| pending rows | old, JIT on | old, JIT off | new |
|--:|--:|--:|--:|
| 1,000 | 575/s, 11.8 / 46.9 ms | 574/s, 12.2 / 40.9 ms | 994/s, 5.7 / 53.8 ms |
| 10,000 | 19.6/s, 396 / 556 ms | 136/s, 56 / 92 ms | 689/s, 9.2 / 53.1 ms |
| 100,000 | 1.2/s, 6,596 / 7,056 ms | 7.1/s, 1,120 / 1,400 ms | 573/s, 10.2 / 84.3 ms |
| 1,000,000 | not run | 0.6/s, 13,598 / 14,082 ms | 372/s, 11.9 / 846 ms |

Each cell is claims per second, then p50 / p99 latency.

- **JIT alone cost 7 times at 10K.** The full-scan estimate passes
  `jit_above_cost`, so JIT compiled about 330 functions on each claim.
- **The new claim is flat.** From 1K to 1M the p50 stays between 6 and
  12 ms, and the throughput stays within a factor of 3.
- **The p99 at 1M is the first claim of each connection.** It prepares the
  statement on a cold cache, 8 claims in 800. Every other claim took less
  than 200 ms.
- **A fallback costs what the old claim cost.** In an earlier run at 1M, one
  claim in 800 fell back and took 9.1 s, and the run reached 62 claims/s.
  The claimers never complete their tasks, so hot concurrency keys fill up.
  See [when the window falls back](#when-the-window-falls-back).

These are loopback figures, from the same box as the rest of this page.
Read the ratios, not the absolute numbers.

### Fairness

The guard makes the window pick the row that the full scan would pick.
Ties may go either way, as before. So with ageing off, the claim order does
not change. With ageing on, the full scan runs, as before.

`randomized_drains_follow_the_reference_order` checks this. It seeds random
backlogs and drains them. Each claim must take a row with the best
reference key. The backlogs mix priorities, new starts, pins to this worker
and to others, a paused activity and a saturated concurrency key. The order
tests cover a continuation behind a new-start storm, a deep pin, a
saturated head in a higher-priority queue, `$6` and saturated types at the
head, ageing and a kind filter. An independent review drove about 360
random drains through both forms, with locks held by a second session, and
found no difference in the claimed keys.

Under contention, `SKIP LOCKED` lets claimers take rows slightly out of
order in both paths. `pgbench` runs on the `claim_seek_tests` fixture, with
800 claims per row, counted the claimed pairs that left in the wrong key
order:

| pending rows | before | after |
|--:|--:|--:|
| 1,000 | 0.21% | 0.22% |
| 10,000 | 0.17% | 0.16% |
| 100,000 | 0.06% | 0.02% |

The window does not add a measurable inversion.

### When the window falls back

The window cannot decide when a full head holds only rows that the
row-local gates do not catch. These rows are:

- rows on a saturated concurrency key, or with an empty rate-limit bucket;
- rows with a build or capability mismatch;
- rows of a paused workflow or an expired run;
- rows locked by other claimers, past the deep window. Since issue #2420,
  held window rows start a deep window first. See
  [held claims](#held-claims-issue-2420).

Priority ageing also falls back. The fallback costs the full scan plus the
window. A fallback with no held row also pays for `seek_held`, one more
check of the window rows.

Measured with 200 rows on a saturated concurrency key at the head of the
queues:

| pending rows | full scan alone | seek window with fallback |
|--:|--:|--:|
| 1,000 | 199 buffers, 5.5 ms | 903 buffers, 12.1 ms |
| 100,000 | 4,601 buffers, 1,720 temp blocks, 393 ms | 103,023 buffers, 2,037 temp blocks, 418 ms |

So a blocked head costs about what it cost before. Issue #1971 does not fix
that case. See [what this does not establish](#what-the-seek-window-does-not-establish).

### The concurrency cap holds through commit

`concurrent_claimers_never_exceed_a_cap_at_depth` found a cap race that
predates the seek window. Eight claimers claimed from a backlog with a
capped key at its head. Four rows ran on a key capped at three.

- The `claimed` CTE takes the advisory lock of the key, then counts the
  `RUNNING` rows of the key.
- Under `READ COMMITTED`, every subquery of one statement reads the snapshot
  from the start of the statement. That snapshot predates the lock.
- A claim on the same key can commit after the snapshot and before the
  lock. The count misses it. Several claimers can miss earlier claims in
  turn, so the key can run more than one task over its cap.

The fix is `release_claim_if_over_cap`, one more statement after a claim on
a capped key. It counts in a fresh snapshot while the transaction holds the
lock, and gives the row back if the key is over its cap. A later claim
cannot take the lock until this transaction commits. It skips the row, or
it takes the lock after the commit and sees this claim. Every claim path
runs the re-check: the default, the by-id and the batched claim. Claims
without a capped key pay nothing.

### Held claims (issue #2420)

A peer claim holds its row lock until it commits. The head scan is a plain
read, so it still returns that row. Before issue #2420, 32 claims in flight
on one head could lock every window row of that head. The claim then ran
the full scan. A slow claim keeps more claims in flight, so the cost fed
itself.

Now the claim reads a deep window first. It runs only when the window found
no candidate and a guarded window row passes every claim gate. So it runs
only for a head that peers hold, never for a head that a gate blocks. Each
held head reads at most `queue::CLAIM_DEEP_SEEK_WINDOW` (256) rows. The
claim order does not change. See
[`DESIGN-1971.md` §5](design/DESIGN-1971.md#5-held-claims-issue-2420).

`held_claims_on_one_head_keep_the_claim_off_the_full_scan` holds K real
claim transactions open on one queue of the issue #1956 fixture. All the
priority-2 rows sit in one head, so the held claims lock its front. Then
one more claim runs. PG16, warm cache:

| pending rows | K | before | after |
|--:|--:|--:|--:|
| 10,000 | 0 | — | 260 buffers |
| 10,000 | 32 | — | 1,732 buffers |
| 10,000 | 64 | — | 1,766 buffers |
| 100,000 | 0 | 263 buffers | 264 buffers |
| 100,000 | 32 | 106,467 buffers, 2,259 temp blocks, full scan | 1,727 buffers |
| 100,000 | 64 | 106,534 buffers, 2,259 temp blocks, full scan | 1,772 buffers |

The held cost does not grow with K or with the backlog depth. Most of it is
the deep candidate scan: one probe for each of the 256 deep rows. A
primary-key probe read about 4 buffers. Since issue #2547 a TID probe reads
about 1, and K = 32 reads 779 buffers. See
[the refine by TID](#the-refine-by-tid-issue-2547). A claim whose window
finds a row pays nothing for the deep window. When the window finds no row, `seek_held` checks the
window rows once more. The deep window reads rows only for a held head.

The guard still cuts the deep rows at the last row of every other full
head. When gates reject the rows of that head, fewer held claims can cause
the fallback.

### The refine by TID (issue #2547)

On the e2e bench, the claim was 45.1% of shared buffers, at 141 buffers per
call. The refine step was 84% of that. It read each window row again
through `harvest_task_queue_pkey`, at about 4.2 buffers per row, to apply
every gate and lock one row.

The head scans already read each row from the heap. Since issue #2547 each
window row carries the `ctid` of that tuple, and the refine reads the rows
with a TID scan. A TID scan reads the heap page and no index page. The
order, the gates, the lock set and the indexes do not change. Design
record: [`docs/design/DESIGN-2547.md`](design/DESIGN-2547.md).

`the_window_refine_reads_about_one_buffer_per_row` measures the refine on
the issue #1956 fixture of `claim_seek_tests`, with 20,000 terminal rows as
ballast. The figure is the median of three claims. It is the
`seek_candidate` CTE, less its init plans and the gate subplans of the
scan. PG16, warm cache:

| pending rows | refined rows | before | after |
|--:|--:|--:|--:|
| 32 | 33 | 84 buffers, 2.55 per row | 36 buffers, 1.09 per row |
| 1,000 | 79 | 239 buffers, 3.03 per row | 82 buffers, 1.04 per row |

The whole claim, from the other tests of the same suite. These are new
runs, so a figure can differ by a buffer from the tables above:

| test | case | before | after |
|:--|:--|--:|--:|
| `claim_buffers_stay_flat_from_1k_to_100k_pending_rows` | 1,000 rows | 432 | 300 |
| | 10,000 rows | 478 | 416 |
| | 100,000 rows | 529 | 430 |
| `held_claims_on_one_head_keep_the_claim_off_the_full_scan` | 100K rows, K = 0 | 263 | 171 |
| | 100K rows, K = 32 | 1,726 | 779 |
| | 100K rows, K = 64 | 1,769 | 814 |
| `the_window_refine_reads_about_one_buffer_per_row` | 32 rows, 20K terminal | 202 | 125 |

"After" includes all changes of issue #2547: the TID refine, sorts off
and the head order that one index alone gives. The TID refine alone read 1,690 buffers in the last row. Its 20K
terminal rows gave statistics with almost no `PENDING` row. The TID scan
changed the costs, and a head scan then sorted a partial index. That is
the plan of [a drained backlog](#claim-cost-against-backlog-depth). Sorts
off remove it.

- **The refine now costs about 1 buffer per row.** The guard array is an
  init plan. It can be the first reader of `seek_heads`, so the test
  subtracts the init plans. Without that, the head scans count inside the
  refine.
- **The deep window gains the most.** It probes up to 256 rows of a held
  head. Each probe now saves about 3 buffers.
  `held_claims_on_one_head_keep_the_claim_off_the_full_scan` asserts a TID
  scan at about 1 buffer per row there too.
- **A concurrent update can make the claim skip a row.** A peer can commit
  an update to a window row after the claim snapshot and before the row
  lock. The new version has a new `ctid`.
  - Postgres 13.23, 14.20, 15.15, 16.11, 17.7 and later skip the row. Their
    TID recheck tests the TID list.
  - Postgres 12 and the older minor releases recheck every other gate on
    the new version, as the primary-key probe did.
  - A skip acts like a `SKIP LOCKED` skip. The claim takes the next row, or
    returns no task when the head holds no other row. It keeps its lock on
    the skipped row until its transaction ends.
  - Few writers keep a row `PENDING` when they update it. They are a
    priority change, a sticky-pin release, a pause shift, a cap raise, an
    owner stamp, a shard move and a signal re-pend. Some of them
    rewrite many rows in one commit. Then each claim in flight on that head
    skips those rows once. No writer updates one row again and again.
  - A later poll reads the new version.

#### The e2e profile, again

The workload of issue #2547: `benches/e2e_bench.rs`, scenario
`throughput`, 1 shard, with `HARVEST_BENCH_STATS_DIR` set. Each run
captures the shard's `pg_stat_statements` for the scenario only. Postgres
16.15 on a 4-core box. Run 2 also sampled 2% of plans with `auto_explain`
(`ANALYZE`, `BUFFERS`). "Before" is `trunk-dev` at `373ec6f`.

| run | claim, before | claim, after |
|:--|--:|--:|
| 1 | 141.1 buffers per call, 47.6% of buffers | 94.7 buffers per call, 38.9% |
| 2 | 238.6 buffers per call, 51.1% | 101.2 buffers per call, 35.2% |

The median of about 195 sampled claim plans in each half of run 2:

| part | before | after |
|:--|--:|--:|
| `seek_heads` | 31 | 31 |
| refine scan, own buffers | 105 for 27 rows, 3.89 per row | 27 for 27 rows, 1.00 per row |
| `claimed` | 17 | 16 |
| whole claim | 235 | 99 |

- **The refine matches the fixture.** The primary-key refine read 3.89
  buffers per row. Issue #2547 measured about 4.2. The TID refine reads 1.
- **The heads do not change.** Every sampled plan read
  `idx_harvest_tq_claim_seek` and `idx_harvest_tq_sticky_poll`, before and
  after.
- **The before figure varies.** It was 141 in run 1 and 239 in run 2. The
  after figure stayed near 100.
- **Throughput is not evidence.** It was 46.5 and 47.0 workflows/s before,
  and 48.0 and 47.8 after. The bench is a closed loop with a shallow queue.
- **A gate that reads many runs remains.** The PAUSED-run gate is a hashed
  subplan. It scans `harvest_workflow_executions` once per claim to build
  its hash. Before, that was a sequential scan. After, it was an index scan
  on `idx_harvest_we_non_terminal_wf_name`. Each read about 27 buffers here,
  and the cost grows with the number of runs. Issue #2547 does not change
  it.
- **Artifacts:** [`docs/perf-artifacts/claim-refine-tid/`](perf-artifacts/claim-refine-tid/)
  holds the `pg_stat_statements` and `pg_stat_user_tables` files of the
  four runs.

### Costs of the seek window

- **One more index.** `idx_harvest_tq_claim_seek` is a partial index on
  `PENDING` rows. It adds one index entry per enqueue and per non-HOT
  update of a `PENDING` row. It was 33 MB for 700,000 pending rows with distinct due times, against
  27 MB for `idx_harvest_tq_poll`, and took 2.0 s to build.
- **One more statement, on a capped key only.** It rides the recheck
  pipeline, so it adds no round trip. The planner settings were a batch of
  their own, one more round trip on every claim, until issue #2651 put
  them in the `BEGIN` batch. See
  [what is actually timed](#what-is-actually-timed).
- **Generic plan.** Postgres builds it once per connection, and an
  `ANALYZE` of the table invalidates it.
- **A misjudged gate, avoided.** The planner cannot read the arrays of the
  activity-pause and saturated-type gates at plan time. In their plain form
  it may judge that no row passes, and then read the whole head. The head
  scans write those gates as one `CASE`, which gets a fixed default
  estimate. `a_single_activity_type_backlog_keeps_the_window_bounded` pins
  this.

### What the seek window does not establish

- **A blocked head is still O(backlog).** A fully blocked head falls back
  to the full scan. Moving parked rows out of the ready index would remove
  that. See the follow-ups in [`docs/design/DESIGN-1971.md`](design/DESIGN-1971.md).
- **Ageing is still O(backlog).** With `priority_aging_secs` set, every
  claim runs the full scan, as before.
- **A long run of skipped rows.** A head scan reads past each row that a
  row-local gate skips, one heap read per row. A deep run of live pins to
  other workers, session pins, paused activities or saturated types at a
  head makes each claim read the whole run. Live pins last one sticky
  timeout, so they follow the claim rate. Session pins and paused
  activities do not.
- **Workflow rows of other owners.** In owner mode (issue #2252), the
  owned claim skips each workflow row of another owner's partition. With N
  owners, a workflow head reads about 32 × N rows. A dead owner's rows wait
  at the head until a peer acquires its partitions, so each claim reads
  them until then. A review run on PG16 read 381 buffers against 119 for
  the legacy claim, with 4,900 foreign rows ahead of 100 owned ones.
  Issue #2255 moves the workflow take to the owner decider. Where it runs,
  the claim loops claim activities only and read no workflow head. The
  decider scan never reads the rows of another owner. The owned claim and
  this cost remain on a worker with queue weights, fairness keys or
  priority ageing on. They also remain on a worker with no LISTEN/NOTIFY
  URL for the database, which runs no owner wake.
- **256 or more held claims on one head.** The deep window reads at most
  `queue::CLAIM_DEEP_SEEK_WINDOW` (256) rows of a held head. When peers
  hold all of them, the claim falls back to the full scan. Rows that the
  claim gates reject lower that number. Up to K = 64 the claim stays at
  about 1,770 buffers at 100K pending rows. See
  [held claims](#held-claims-issue-2420).
- **A held pin head.** The deep window reads queue heads only. A full pin
  head with every row held still falls back.
- **A large live pin set.** The pin head reads every live pin of this
  worker. More than 32 of them that pass the gates also make every rank-0
  row wait for the fallback.
- **Many polled queues.** The window has four heads per queue, so its cost
  grows with the number of polled queues. At 64 queues on the issue #1956
  fixture it read 7,920 buffers in 46 ms at 100K, and 8,700 buffers in
  185 ms at 1M. The full scan took 1.4 s and 18 s.
- **The running rows of the window keys.** `seek_running_counts` probes
  each pending key once, so its cost follows the running rows of those keys.
  A key with many tasks in flight costs about one page per task. Before
  issue #2744 it walked every `RUNNING` row: about 900 buffers with 1,024
  tasks in flight. See
  [the keyed claim page](performance-keyed-claim-running-counts.md).
- **Future-dated rows in a higher band.** A head scan steps over the index
  entries of rows that are not yet due, inside a higher priority band.
  Those steps read index pages only.
- **A generic plan cached on a nearly empty table.** A connection can
  cache the claim plan when the table holds 10 rows or fewer. If the table
  then grows before an `ANALYZE`, that plan reads the whole table.
  - The head scans no longer do this, since issue #2547 turned sorts off.
  - The window refine still does. With so few rows the planner picks a
    sequential scan over a TID scan.
  - At 8 rows grown to 100K, the claim read 40,952 buffers before issue
    #2547 and 2,473 after. The refine read 2,443 of them.
  - The first autoanalyze ends it, because it makes each connection plan
    the claim again. The task queue analyzes after 50 rows plus 2%.
- **The skip after a concurrent update (issue #2547).** No test drives
  it. The scratch run that showed it used PG 16.15. See
  [the refine by TID](#the-refine-by-tid-issue-2547).
- **A held snapshot.** A long transaction, `pg_dump` or a standby with
  `hot_standby_feedback` keeps the index entries of claimed rows alive at
  the queue head. Each claim then reads them again. Every Postgres queue
  has this.
- **Postgres 12 to 15.** Measured on Postgres 16 only. A review checked
  that the index definition and the settings work on 12 and 17.
- **A remote database.** Every figure here is loopback. Across a network,
  the round-trip count dominates, as [what is actually
  timed](#what-is-actually-timed) explains.
- **A production fleet.** The fixture follows issue #1956's shape, but no
  production trace was replayed.

## Fairness keys (issue #1976)

Fairness keys are off by default. Off, the claim statement is unchanged. On,
the claim adds three things. See [Fairness keys](fairness-keys.md).

A fair claim does not use [the seek window](#the-seek-window-issue-1971).
The lag can put any row of the backlog first, so the window guard cannot
prove a fair pick. The fair claim empties the window and runs the full scan,
as a claim with priority ageing does. Its cost therefore grows with the
backlog.

- **One map per claim.** An uncorrelated subquery maps each key in debt to
  its lag. It runs once per claim, as an `InitPlan`.
- **One sort term.** Each candidate row looks up its key's lag.
- **One upsert.** After the rechecks, the claim charges the claimed key's
  state row.

Run it with `HARVEST_CLAIM_BENCH_SECTION=fairness cargo bench -p
autumn-harvest --features db --bench claim_bench`. Measured on the reference
environment, with 8 claimers and a 90 s budget per row. The baseline is the
default claim, which the seek window serves:

| Backlog | Keys | Queues | Baseline p50 | Fair p50 | Delta |
|--:|--:|--:|--:|--:|--:|
| 1,000 | 256 | 1 | 5.48 ms | 11.50 ms | +110% |
| 10,000 | 256 | 1 | 5.84 ms | 51.83 ms | +788% |
| 10,000 | 10,000 | 1 | 6.30 ms | 59.97 ms | +851% |
| 1,000 | 256 | 4 | 7.77 ms | 7.74 ms | -0% |
| 10,000 | 256 | 4 | 8.46 ms | 18.95 ms | +124% |
| 10,000 | 1 | 4 | 7.63 ms | 20.25 ms | +165% |
| 10,000 | 10,000 | 4 | 8.70 ms | 18.54 ms | +113% |
| 100,000 | 256 | 4 | 8.00 ms | 132.02 ms | +1551% |

- **The baseline stays flat. The fair claim grows with the backlog.** The
  seek window reads a bounded head of each queue. A fair claim reads every
  eligible row, as a claim with priority ageing does. At 100,000 rows the
  fair claim takes 132 ms against 8 ms.
- **Read the 1-queue rows for the cost of one statement.** The 4-queue rows
  run one fair statement per queue. Each one sorts a quarter of the backlog,
  so they grow more slowly.
- **The key count does not drive the cost.** The map lookup is a binary
  search. 10,000 keys cost about the same as 256 keys.
- **Before issue #1971** the default claim ran the full scan too. The fair
  SQL then cost 8% to 27% more than the default claim on one queue.
- **A bounded fair claim needs its own window.** It would need a head per
  key and a guard on the lag. That is a separate change.

### Rejected forms of the lag lookup

The claim filters estimate one candidate row. With that estimate, the
planner runs any join on the lag table as a nested loop. It reads the lag
table again for each candidate row.

| Form | Result |
|---|---|
| Join on a CTE of the state rows | A nested loop. About 2x the claim time. |
| `jsonb` map in a CTE, cross-joined | One copy of the map per row. 4.4 s per claim at 10,000 keys. |
| Join on a derived table | A hash join only with good statistics. In the benchmark, a nested loop: 9,707 rescans, 1.1 s per claim, +238% at 10,000 rows. |
| `jsonb` map in an `InitPlan` | Built once. Chosen. |

## Claim concurrency

Assay #14 measured the claim-loop occupancy of one worker: claims per second
times the mean claim time. It read 0.91 to 0.99 in every harvest run. That
fits one claim in flight at a time. A worker now runs up to
`max_concurrent_claims` claims at once, 2 by default. Design record:
[`docs/design/DESIGN-claim-concurrency.md`](design/DESIGN-claim-concurrency.md).

### Mechanism

- The poll loop is the **leader**. It keeps the listener, the timer and the
  capacity wake. After a Postgres claim that wants a peer it wakes one
  follower.
- A **follower** claims until a claim wants no peer. It wakes one more
  follower after each other claim. It has no timer and no listener, so an
  idle worker polls at the single-loop rate.
- With one row per claim, each claim that finds a row wants a peer. That is
  the rule that this section measures. A batch claim wants one only while
  half a batch of slots is free. See
  [claim demand](performance-claim-demand.md).
- Each loop takes its own permits before it claims, so the loops never
  claim past the local slots.
- The claim statement does not change. Two loops can take rows slightly out
  of order, as two workers can (see [fairness](#fairness)).

### Method

The harvest `postgres` arm of assay #14, unchanged except for one setting:
[`apparatus.patch`](perf-artifacts/claim-concurrency/apparatus.patch) reads
the claim cap from `ASSAY14_MAX_CONCURRENT_CLAIMS`. One release binary runs
caps 1, 2 and 4. Cap 1 is the old serial loop. Temporal 1.25.2 runs on the
same box in the same session, through assay #11's runner.
[`run.sh`](perf-artifacts/claim-concurrency/run.sh) runs three rounds.
[`grade.py`](perf-artifacts/claim-concurrency/grade.py) prints the tables.

**Claims in flight** is the claim count times the mean claim time, divided
by the elapsed time. One serial loop cannot exceed 1.

Host: 4 logical CPUs (Intel Xeon @ 2.10 GHz). PostgreSQL 16.15 with
`fsync=off`, `synchronous_commit=off` and `max_connections=300`. One worker,
8 workflow slots, 16 activity slots, 32 connections, 25 ms poll. Three
rounds on 2026-10-09, 17:45 to 18:08 UTC. All 84 runs are valid. Raw output:
[`results/raw/`](perf-artifacts/claim-concurrency/results/raw/). Graded:
[`results/graded.md`](perf-artifacts/claim-concurrency/results/graded.md).

### Results

Completed workflows/sec, the mean of three runs:

| depth | Temporal | 1 loop | 2 loops (default) | 4 loops |
|--:|--:|--:|--:|--:|
| 250 | 31.85 | 32.97 | 44.54 | 48.21 |
| 500 | 37.29 | 34.97 | 42.34 | 48.49 |
| 1,000 | 34.63 | 34.37 | 43.80 | 51.21 |
| 2,000 | 35.13 | 32.09 | 41.76 | 51.10 |

Temporal over harvest:

| depth | 1 loop | 2 loops | 4 loops |
|--:|--:|--:|--:|
| 250 | 0.97x | 0.72x | 0.66x |
| 500 | 1.07x | 0.88x | 0.77x |
| 1,000 | 1.01x | 0.79x | 0.68x |
| 2,000 | 1.09x | 0.84x | 0.69x |

Claims in flight, mean claim time and mean pool connections in use:

| depth | in flight 1 / 2 / 4 | claim ms 1 / 2 / 4 | connections 1 / 2 / 4 |
|--:|--:|--:|--:|
| 250 | 0.92 / 1.84 / 3.30 | 3.99 / 5.84 / 8.84 | 3.7 / 6.4 / 11.4 |
| 500 | 0.93 / 1.84 / 3.18 | 3.78 / 6.16 / 8.49 | 3.6 / 6.6 / 11.0 |
| 1,000 | 0.94 / 1.86 / 3.17 | 3.90 / 6.02 / 7.97 | 3.7 / 6.8 / 11.1 |
| 2,000 | 0.94 / 1.87 / 3.36 | 4.20 / 6.35 / 8.78 | 3.8 / 6.8 / 11.7 |

What the tables show:

- **One loop reproduces assay #14's ceiling.** It keeps 0.92 to 0.94 claims
  in flight, the same occupancy as the assay.
- **Two loops keep about two claims in flight.** Throughput rises 21% to
  35%. Harvest then runs 1.14x to 1.39x as fast as Temporal on this box.
- **Four loops keep about 3.3 claims in flight.** Throughput rises 39% to
  59%. The gain per loop falls, because the claims now contend on the
  database. The mean claim time rises from about 4 ms to about 9 ms.
- **Each loop holds about one more connection.** Size the pool for the slots
  plus `max_concurrent_claims`.
- **Depth does not change the result.** The seek window keeps the claim
  flat from 250 to 2,000 rows (see [the seek window](#the-seek-window-issue-1971)).

The default is 2. It clears the measured ceiling at the cost of one
connection. Raise it to 4 when the pool and the database have room. Watch
`sum without (kind) (rate(harvest_db_query_duration_sum{op="claim"}[5m]))`
per worker: it is the mean claims in flight. Each claim kind has its own
series since issue #2248, so the sum over `kind` is needed. Divide it by `max_concurrent_claims` for the
occupancy of each loop.

### Dispatch latency with two loops (issue #2418)

This measurement counted throughput only. At a paced start rate, the first
cut of two loops raised the activity dispatch p50 of the e2e bench from
13.6 ms to 66.3 ms. Both loops drained the workflow backlog, then the leader
slept the NOTIFY settle while the activities committed. A workflow task of
the worker that ends now wakes the leader with no settle. On the same box,
two loops then give a p50 of 8.1 ms and a p99 of 14.1 ms.

Issue #2422 then made a NOTIFY poll before it settles. The settle runs only
after an empty poll. A signal to an idle worker then no longer waits the
whole 50 to 75 ms settle.

### What the measurement does not establish

- **Another box.** This host is not assay #14's host. Temporal reads 31.9 to
  37.3 here, against 24.8 to 28.7 in assay #14. Only ratios from one box
  compare.
- **A tuned Temporal.** The Temporal arm runs at its defaults, as in assay
  #11.
- **Other shapes.** One worker, one queue and three activities per workflow.
  A hot concurrency key or a rate-limited activity gains less, because the
  loops contend for one advisory lock or one bucket row.

### Claim slots (issue #2421)

`max_concurrent_claims` caps the claims of one worker. `claim_slots_per_shard`
caps the claims that run at once on one shard, across the fleet. It is off
by default. Design record:
[`docs/design/DESIGN-2421.md`](design/DESIGN-2421.md). Operator guide:
[`docs/operations/claim-slots.md`](operations/claim-slots.md).

**Mechanism.** The claim transaction first takes one of N advisory locks of
its `harvest_task_queue` table, with `pg_try_advisory_xact_lock`. A claim
that gets no slot sends no claim statement. Its loop tries its next shard.
The lock ends with the transaction. With the cap on, each claim adds one
short statement.

**The cap holds.** `claim_slots_bound_the_claims_that_run_at_once` runs 3
workers of 4 claim loops each against one table, with a 150 ms claim. With
2 slots, the largest overlap of claim statements is 2. With no cap, the same
fleet reaches 10.

**Recovery after a stall.** `claim_throughput_recovers_after_a_stall` runs 3
workers of 4 claim loops each on one table, with a backlog of 6,000
workflows. It runs the cap off, then 4 slots, each on its own database. Each
arm takes the claim rate before the stall as the median of three 1 s
windows. It takes them after the backlog top-up, directly before the lock.
A top-up seed slows the claims, so an earlier rate is not a fair base. One
transaction then holds `ACCESS EXCLUSIVE` on
`harvest_task_queue` for 3 s. After the lift, a 1 s window slides in 100 ms
steps until it reaches 90% of the rate before the stall. The test fails if
that takes more than 10 s.

Host: 4 logical CPUs (Intel Xeon @ 2.10 GHz). PostgreSQL 16.15 at its
defaults, except `max_connections=400`. A debug test build. Four runs on
2026-11-08:

| Run | No cap: claims/s before → at recovery | No cap: time | 4 slots: claims/s before → at recovery | 4 slots: time | 4 slots: misses |
|--:|--:|--:|--:|--:|--:|
| 1 | 52.5 → 66.1 | 1.06 s | 68.7 → 64.6 | 4.17 s | 313 |
| 2 | 62.8 → 72.0 | 1.03 s | 54.8 → 50.9 | 1.46 s | 164 |
| 3 | 113.8 → 108.2 | 1.04 s | 55.4 → 51.6 | 1.96 s | 307 |
| 4 | 64.9 → 67.6 | 1.04 s | 81.8 → 81.8 | 1.05 s | 270 |

What the table shows:

- **Both arms recover within the bound in every run.** A window is 1 s
  wide, so about 1.0 s is the earliest that the test can report.
- **With no cap, recovery is in the first window every time.** With 4
  slots it took 1.05 to 4.17 s. Twelve loops share four slots, and a loop
  that misses waits for its next wake.
- **The rates do not separate the arms.** On this box, a debug build gives
  52 to 114 claims per second from run to run. That spread is wider than
  any difference between the arms.

What the measurement does not establish:

- **Metastability.** One table on a local Postgres did not collapse with or
  without the cap. The DBOS collapse needed 8 to 16 shards under load. The
  capacity scenario of issue #2419 decides the default.
- **A release build.** Absolute rates are those of a debug test build.


## Enqueue throughput

8 concurrent writers enqueueing into an already-populated queue:

| backlog | rows | n | p50 ms | p99 ms | max ms | rows/s |
|--:|--:|--:|--:|--:|--:|--:|
| 1 000 | 800 | 720 | 1.61 | 3.32 | 3.86 | 4 540 |
| 10 000 | 800 | 720 | 1.39 | 3.46 | 4.22 | 5 122 |
| 100 000 | 800 | 720 | 1.58 | 3.14 | 5.42 | 4 647 |

Enqueue is **flat in backlog depth** — a 100x deeper queue moves p50 by 0.2 ms,
and the throughput spread across the sweep is inside this box's run-to-run
noise (the *middle* backlog measured fastest here, and the deepest beat the
shallowest — throughput does not order by depth at all, which is the tell that
the variation is noise rather than depth). That is the expected and desired
asymmetry: reads pay for depth, writes do not. A
start-storm is bounded by your connection pool and by Postgres write throughput,
not by anything Harvest does.

Put the two sides together and the operational picture is stark: at a 100 000-row
backlog this machine sustains ~4 600 enqueues/s against ~3 claims/s — three
orders of magnitude apart. **A queue that deep does not drain.** Nothing in the
write path warns you about it; the backlog table above is the warning.

> **Follow-up (issue #1971):** these figures describe the full scan. With the
> seek window, the claim side no longer falls with depth. See
> [the seek window](#the-seek-window-issue-1971).

Two caveats on this table. `queue::enqueue` is not a bare `INSERT`: it resolves
defaults and writes one row inside its own transaction, so the per-row latency
includes transaction and round-trip overhead — which is exactly why it is worth
measuring rather than assuming. And the throughput column is a **floor**, not a
peak: it divides *all* rows — warmup included — by the shared
barrier-to-completion window defined under [Measurement
hygiene](#measurement-hygiene), which ends at the *slowest* writer, so a writer
that finishes early still counts toward the denominator. Task spawn and join sit
outside that window by construction, so read this as a floor on sustained
throughput, not as an end-to-end figure. The `n` column (post-warmup samples
behind the latency columns) is below the `rows` column by design.

## The CI gate

`claim_budget_tests::claim_p50_at_headline_scenario_is_within_budget` runs via
the `linux` row in `.github/ci/integration-suites.txt` — so, on Linux, on
code-touching changes — and fails the build when **p50** claim latency at the
**headline scenario** (10 000 pending rows, 8 concurrent claimers, 4 queues)
exceeds its budget.

| | |
|:--|:--|
| Statistic | **p50** (see below — deliberately not p99) |
| Reference p50 | 200–234 ms across runs on a quiet reference box; ~516 ms observed on a loaded one |
| Budget | **1 500 ms** (~2.9x the worst observation, ~6.4–7.5x the quiet ones) |
| Override | `HARVEST_CLAIM_BUDGET_MS` |

### Why the gate asserts p50, not p99

The headline scenario runs 8 concurrent claimers against a 4-core box on
purpose — contention is the point of the scenario. But that makes the database
oversubscribed, and an oversubscribed tail measures the run queue rather than
the claim path. Measured across repeated runs on the reference machine:

| statistic | quiet box | loaded box | spread |
|:--|--:|--:|--:|
| p50 | ~200–234 ms | ~516 ms | **~2.3x** |
| p99 | ~300 ms | ~4 665 ms | **~15x** |

A p99 gate at this budget failed **2 runs out of 6** during review, on the same
hardware class and Postgres version that produced the published numbers. It was
not detecting regressions; it was detecting the scheduler. A separate run on a
moderately busy box measured p50 283 ms against a p99 of 1 652 ms at this same
scenario — the p99 alone would have failed a 1 500 ms gate while nothing about
the claim path had changed.

p99 is still measured, still published above, and printed in the gate's failure
message so a genuine tail regression is visible to whoever reads it. It is
simply not the assertion.

**The budget is a cliff detector, not a drift detector.** It will not catch a
predicate that makes claims 50% slower — the reference p50 itself moves 2.3x
with machine load, so no threshold on this hardware could. It catches the kind
of change that adds another per-row subplan to a scan already walking the whole
pending backlog. Being precise about how big that cliff has to be, since the
quiet-box reference spans 200–234 ms and the budget is therefore 6.4–7.5x it:

| regression scale | example | quiet box (200 ms) | quiet box (234 ms) | loaded box (516 ms) |
|:--|:--|:--|:--|:--|
| ~7.4x | a second `concurrency_key`-class subplan | 1 488 ms — **misses** | 1 741 ms — trips | 3 839 ms — trips |
| ~14.6x | doubling the rows every claim walks | 2 914 ms — trips | 3 409 ms — trips | 7 519 ms — trips |

So a depth-class regression trips everywhere, while a single-subplan-class one
trips on a loaded box and at the slow end of the quiet range but can slip
through on the fastest quiet runs. That is inherent rather than a tuning miss:
the reference moves 2.3x with load, so no single threshold separates 7.4x from
noise on this hardware. It also matters less than it looks, because the gate
runs in CI, and CI is the loaded case — 2.9x headroom, where even the smaller
cliff clears the budget by more than 2x. For drift below either cliff, run the
benchmark and compare against the per-gate table above, which runs below
saturation precisely so it can resolve smaller differences.

**The budget was derived on the reference machine, not on a CI runner.** CI
hardware is slower and shared, so the Linux CI runs are the real calibration.
The first such run (2026-08-10, `ubuntu-latest`, Docker-backed Postgres 16)
passed all seven gate tests in 108 s, with the headline scenario itself taking
about 78 s of that — comfortably inside both the 1 500 ms p50 budget and the
240 s per-scenario ceiling. So the budget derived here holds on CI hardware as
published; it has not been widened for it. If a later run proves flaky rather
than catching anything, the fix is to re-derive the number from CI observations
— not to widen it by guesswork and not to delete it; `HARVEST_CLAIM_BUDGET_MS`
exists for the one-off, and the failure message always carries the full stat
line.

Note that the measured stat line is only *printed* when the gate fails: the
manifest runner does not pass `--nocapture`, and Rust's test harness shows
captured output for failing tests only. That is the right default for a gate —
silence means "within budget" — but it does mean CI logs carry no trend data
between failures. Run the benchmark for that.

The gate also asserts five soundness properties, each of which fails loudly
rather than reporting a meaningless percentile:

* **at least 100 samples were collected** — a severe regression could otherwise
  leave the gate defending a two-sample percentile;
* **the run was not truncated** by the wall-clock ceiling — a partial run's
  percentiles describe a shorter, differently-warmed window than the published
  ones, so the gate defends a complete scenario or says so;
* **the scenario finished inside its wall-clock ceiling** (+30 s slack for task
  join). The truncation flag above is only set where the harness *checks* the
  deadline, so it cannot catch an `await` that never returns to a check; this
  assertion measures the clock directly and so does;
* **at least 90% of measured operations actually claimed a task.** Note what this
  does and does not prove: it rules out "the harness measured an empty queue",
  which is the failure mode that would silently make the gate pass. It does not
  prove each gate scenario put its *predicate* on the execution path — a
  scenario that stopped setting its trigger column would still claim 100% of its
  operations, just via the cheap `IS NULL` leg. That is what the separate
  seed-census test asserts;
* **the backlog was not drained below 80%.** `claim_task` is destructive, so a
  run that emptied the queue would be timing claims against an increasingly
  empty table. The bound is enforced two ways: the planned operation count is
  capped at `backlog / 5`, and the per-claimer split is exact, so the claimers
  between them can never execute more than that plan.

Locally, with neither Docker nor `HARVEST_TEST_DATABASE_URL`, the gate skips with
a notice. Under `CI` it **fails** instead: a performance gate that silently
no-ops when its dependency is missing is not a gate.

## Methodology

### Why not criterion

`claim_task` is **destructive** — it moves a row `PENDING → RUNNING`. Criterion
runs the measured closure thousands of times, which would drain the seeded
backlog and end up timing "claim against an empty queue", the opposite of the
thing under test. The harness instead seeds a backlog of N, performs a bounded
number of claims (never more than N/5), and reports true percentiles over the
collected per-claim latencies.

### What is actually timed

One `queue::claim_task(...)` call, wall clock, from the client. That call is **a
whole transaction**, not the single statement the `EXPLAIN` below shows — and not
a single round trip either. It issues, in order:

1. `BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED; SET LOCAL jit = off;
   SET LOCAL plan_cache_mode = force_generic_plan;
   SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off`
   (`queue::CLAIM_BEGIN_WITH_SETTINGS_SQL`, issues #1971, #2547 and #2651),
   one batch, one round trip. The level is pinned on the `BEGIN` itself
   rather than inherited, so steps 4 and 5 always get a fresh snapshot. The
   claim plan carries the cost estimate of its fallback scan, and that
   estimate can pass `jit_above_cost`. A custom plan costs more to plan
   than the claim costs to run. A bitmap scan would read a whole queue head
   instead of the window. Since issue #1971 the claim statement is also cached once per
   connection. See [the seek window](#the-seek-window-issue-1971). Before
   issue #2651 the settings were a batch of their own, one round trip after
   the `BEGIN`.
2. **The claim CTE.** The rate-limit debit and the per-key concurrency
   advisory-lock re-check are branches *within* this statement, not extra ones —
   this is the statement the `EXPLAIN` below plans. When the DR fence is in
   force (issue #954; by default only on a database with a DR marker, issue
   #1823) it carries one additional `MATERIALIZED` CTE probing
   `harvest_shard_generation` — still the same single statement and the same
   round-trip count. The published figures below were measured unfenced: the
   configuration on a database with no DR marker, and the one the plan
   applies to.
3. *(hit only)* `queue_pause::try_lock_queue_for_claim` — a
   `pg_try_advisory_xact_lock` on the queue. If it loses the race against a
   concurrent pause or resume, `queue_pause::release_claim` hands the row back
   and the call returns "no task".
4. *(hit only)* `queue_pause::release_claim_if_queue_paused` — the authoritative
   queue-pause re-check. It is a *separate statement* precisely so it takes a
   snapshot the claim could not have; folding it into the CTE would defeat it.
   The activity-pause and workflow-pause re-checks follow, each only for the
   task type it can hold.
5. *(hit on a capped concurrency key only)* `release_claim_if_over_cap`
   (issue #1971). The claim counts the key under its own snapshot, which
   predates the advisory lock. This statement counts again in a fresh
   snapshot, under the lock, and gives the row back if the key is over its
   cap.
6. `COMMIT`.

Steps 3 to 5 go to the server in one pipeline (see
[the round-trip page](performance-hot-path-round-trips.md)). The server
still runs them in order, each with its own snapshot. On a warm connection
a hit costs **four** client↔server round trips, with or without a capped
key. A miss costs **three**. Both add transaction overhead. A cold
statement prepares inside the pipeline, at one more round trip.
A lost queue lock adds one round trip for `queue_pause::release_claim`.
The `EXPLAIN` plan explains the *dominant* statement rather than the whole
measured operation. The seeded scenarios claim at most a fifth of the backlog
they seed, so their samples are overwhelmingly hits.

The tables on this page were measured before issue #2651. The settings
were then a batch of their own. The queue lock and each re-check ran
unnamed, at two round trips each. So a hit cost ten round trips, and a
miss four. See
[the hot-path statement cache](performance-hot-path-statement-cache.md).
Before issue #2654, steps 3 to 5 each took a round trip.
The tables measured before issue #1971 had no settings batch and no step
5, but their claim statement ran unnamed too. A hit there also cost ten
round trips.

That distinction is the first thing to reason about when moving this workload to
a **remote** database: the round-trip count, not the query plan, is what network
latency multiplies. Four round trips at 1 ms of network RTT is 4 ms of floor per
claim that no amount of index tuning removes. Every number on this page was
measured against a loopback server, so that floor is ~0 here and the plan
dominates; that ordering inverts across a network.

Measuring the whole call is the right thing to do — it is what a worker actually
waits for — but it means these numbers are not directly comparable to a bare
`EXPLAIN ANALYZE` of the claim query.

### Measurement hygiene

* **Percentiles are nearest-rank**, so a reported p99 is an actually-observed
  claim someone waited for, not an interpolation between two.
* **A tenth of each claimer's observations is discarded as warmup**, applied
  after collection rather than by planned index. This matters more than it
  sounds: an earlier revision discarded a flat 3 samples per claimer, and the
  headline p99 read ~2 900 ms instead of ~300 ms — the metric had become a
  cold-start measurement. Applying the fraction post-hoc also means a scenario
  cut short by its wall-clock budget still reports the samples it took instead
  of discarding all of them and printing a confident-looking `0.00 ms`.
* **The wall-clock ceiling bounds each claim, not just the loop.** `claim_task`
  is an unbounded `await`, so checking the deadline only between calls would let
  a single stalled claim — exactly the regression or database stall the ceiling
  exists to catch — run for minutes past the advertised cap. Each call is
  wrapped in a timeout derived from the remaining budget; expiry marks the run
  truncated, which the gate treats as "measurement unsound" rather than
  publishing a percentile from a partial run.
* **One deadline for the scenario, established before any claimer starts.**
  Deriving it inside each claimer — after its pool checkout — would restart the
  clock behind an unbounded `await`: a stalled or exhausted pool parks every
  claimer with no deadline yet in existence. The checkout is bounded by the same
  deadline as the claims, and the gate additionally asserts the scenario's
  measured wall clock against that ceiling, because `truncated` is only set
  where the harness *checks* the deadline and so cannot catch an `await` that
  never returns to a check.
* **`ANALYZE` runs after every seed.** Without it the planner works from stale
  statistics on a freshly bulk-loaded table and picks plans that are neither
  representative nor stable.
* **Seeding is set-based** (`INSERT ... SELECT FROM generate_series`), so a
  100k-row backlog costs one round trip.
* **The pool is always sized above the claimer count**, so a measured claim never
  includes pool-checkout queueing.
* **Every scenario truncates first**, so scenarios cannot contaminate each other.
* **Zero samples renders as `n/a`, never `0.00`.** A scenario that measured
  nothing must not publish a number that looks instantaneous. A row cut short by
  the wall-clock budget is marked `⚠`, and a row with fewer than 100 samples —
  below the floor the CI gate itself will accept — is marked `‡` and should be
  read as directional only.
* **The enqueue table gets the same warmup trim** as the claim tables, so its
  `n` column is below its `rows` column. `rows/s` deliberately divides *all*
  rows by the *whole* wall clock, warmup included, so it is a conservative floor
  on sustained throughput rather than a peak.
* **Throughput and latency use different windows, on purpose.** `claims/s` and
  `rows/s` count *every* successful operation over the *whole* wall clock,
  warmup included, because the clock starts at the first warmup call — a
  fraction whose numerator and denominator cover different spans is not a rate.
  The percentile columns exclude warmup, because there the first calls on a
  fresh connection are exactly the unrepresentative ones. The `n` column belongs
  to the latency window, so it is below the operation count the throughput
  column divides.
* **Every worker starts together, and the clock starts with them.** Each claimer
  (or writer) checks out its pooled connection and then waits at a start
  barrier, so a row labelled "8 concurrent claimers" measures eight of them
  contending, not a ramp-up in which the first is already sampling while the
  last is still connecting. The throughput denominator is **one** span shared by
  every worker — earliest resume after the barrier through the last completion —
  so pool construction is not counted as measured work and no worker's
  release-to-resume delay escapes the denominator. Timing each worker from its
  own resume and taking the widest of those would drop exactly that delay while
  keeping all of its claims in the numerator, reporting a rate the run never
  achieved; with more workers than runtime threads most of them are not polled
  at release, so the effect is not marginal. This is a *different* clock from
  the per-scenario ceiling below, which deliberately starts *before* checkout —
  `pool.get()` is an unbounded await, so a ceiling that started after it would
  not bound it.

### Profile does not matter

The gate runs in the `test` (debug) profile and the benchmark in `bench`
(release). Measured back to back at the headline scenario, they agree: p50
228–256 ms in debug against 242–256 ms in release. The work is server-side, so
the client build profile is not a meaningful variable. Numbers from the gate and
from the benchmark are directly comparable.

### Known limitations

* **Single-shard, single-host.** Multi-shard distributed load is explicitly out
  of scope for issue #786. Per-shard numbers are what this page reports; a
  sharded deployment multiplies claim capacity by shard count, which is the
  entire point of `docs/sharding.md`.
* **Tail columns in the attribution table pick up background stalls** (autovacuum,
  the OS scheduler) and are reported for completeness only.
* **The seeded backlog has a degenerate sort-key distribution.** Every seeded row
  gets `priority = 0` and the same `scheduled_at`. Since the page's central
  finding is that Postgres sorts every eligible row by
  `(CASE …, priority DESC, scheduled_at)`, sorting N *identical* keys is not
  what a production backlog looks like. A real queue with mixed priorities and
  spread arrival times may sort differently — probably not cheaper, but this is
  measured on the degenerate case and should be read that way.
* **Half the claim-path predicates are varied; the other half are not measured
  at all.** The attribution table covers five: build-id routing (#171), per-key
  concurrency (#247), the rate-limit gate (#332/#699), the circuit-breaker
  tracked set (#369) and the PAUSED skip (#383). Six more are present in the
  query on every claim but are never given anything to match in *this*
  table, so their subplans run against empty or null input here and this
  table reports nothing about their cost. Ranked by how much that omission
  is likely to matter:
  * **Capability labels (#382)** — measured directly:
    [`docs/performance-capability-labels.md`](performance-capability-labels.md) seeds `required_capabilities`
    (rather than leaving it null) and finds a real, +24–36% buffer cost on the
    claim query across the same backlog-depth sweep used everywhere else on
    this page, corroborated three independent ways (`EXPLAIN` buffers,
    `pg_relation_size` row-width growth, and an aggregate `pg_stat_statements`
    drain). The mechanism is heap-page growth from the wider stored JSONB
    payload, not a plan inefficiency — no query-shape fix applies; see that
    page for the full measurement and why.
  * **Queue pauses (#619)** — the attribution-table sweep above still only ever
    `TRUNCATE`s `harvest_queue_pauses`, so it still says nothing about this
    predicate's cost on its own. A dedicated harness variant that actively
    pauses a queue closed that specific gap and, as a direct result, replaced
    the correlated anti-join with a one-time prefilter — see
    [the queue-pause anti-join fix](#the-queue-pause-anti-join-fix). That fix
    was measured against exactly one active pause. Issue #1215 swept the
    array wider — up to 199 paused queues — and confirms the fix holds at
    that scale for a typical worker: see
    [the pause-array-size sweep](#the-pause-array-size-sweep-issue-1215) for
    why, and for the one atypical worker shape where it does not.
  * **Activity pauses (#807)** — not previously in this list at all. Issue
    #1215 swept `harvest_activity_pauses`' array size, crossed against the
    full `BACKLOG_SWEEP`, and found the claim sort spills to disk once the
    array holds around 20 rows at the 10,000-row headline depth — far below
    the [few-hundred-thousand-row depth issue #1177's own locked-scenario
    reproduction needed](#any-residual-predicate-defeats-sort-elision-issue-1177)
    to trigger the same spill against an empty pause table. That threshold
    is depth-dependent, not fixed: higher at 1,000 rows, and already crossed
    at 100,000 rows with zero paused activities. Unlike queue pauses,
    `paused_activities` reads the whole table on every claim with no bind to
    keep the array small, so this exposure needs no unusual worker shape —
    pausing 20 or more activity types during a multi-service incident is
    realistic on its own, at the headline depth. See
    [the pause-array-size sweep](#the-pause-array-size-sweep-issue-1215) for
    the full measurement. No query-shape fix is proposed here.
    **Follow-up (issue #1971):** the seek window sorts at most a few hundred
    window rows, so this spill no longer occurs when the window decides the
    claim. The full scan still spills when it runs as a fallback. See
    [the seek window](#the-seek-window-issue-1971).
  * **`schedule_to_close` (#378)** — measured directly:
    [`docs/performance-schedule-to-close.md`](performance-schedule-to-close.md) seeds `schedule_to_close_at`
    (rather than leaving it null) and **confirms this page's own suspicion on
    magnitude, but not on mechanism**: a small, real shared-buffer-hit cost
    (+3.6% to +7.5% across the two backlog depths where both labels land on
    the same plan — the 100,000-row depth's committed run has the two
    labels land on *different* plans for the candidate scan, so it does not
    get a clean percentage; see that page's "100,000-row plan choice"
    section), corroborated by two
    standalone MVCC-bloat scripts, one bulk and one per-row — heap +5.2%
    both, the partial index itself +90% (30→57 pages, a small base that
    reads as a large percentage for the same reason the `dirtied`/`written`
    EXPLAIN counters do below) —
    nowhere near the 20% impact floor, measured where a percentage is
    stable: shared-buffer-hit totals, and `harvest_task_queue`'s total
    on-disk footprint growth (+12.3%: heap plus every index plus TOAST,
    measured directly with `pg_total_relation_size` rather than summed
    from a chosen subset of relations — `no-schedule-to-close` grows 324
    pages total, `schedule-to-close` grows 364), not against the
    `dirtied`/`written` EXPLAIN counters' own small base (4→5, 2→3) or the
    index's own page count on its own, which that page reports as absolute
    counts instead of floor-compared percentages — Codex review flagged
    that a percentage on a base that small (+25%/+50% dirtied/written;
    +90% for the index alone) is unstable and would not track the real
    per-claim cost. Codex review
    caught that the predicate text alone (a plain inline column test) is not
    the whole story: `harvest_task_queue` carries a partial index on this
    column for the timeout scanner, and the claim `UPDATE` writes a new
    entry to it for every `schedule-to-close` row — a fixed, depth-independent
    +1 dirtied/+1 written page at every backlog depth tested, additive with a
    separate row-width effect on the candidate scan that *does* scale with
    depth. Review also caught that the harness's first seeded deadline gave
    every row the byte-identical value, letting B-tree deduplication
    understate the index's real growth by roughly 3x — fixed by seeding a
    distinct, per-row deadline instead. See that page's "Plan" and
    "Write-side cost" sections for the buffer- and storage-level evidence.
    One thing did **not** reproduce cleanly across this pass's several
    capture runs: the real 10,001-call `pg_stat_statements` drain's
    aggregate delta varied run to run, but only the most recent run's
    artifacts are ever committed -- the repro script overwrites the same
    canonical filenames each time -- so that page states only the one
    auditable, committed number for driving the real `claim_task()`
    function (**+4.2%**, combining `claim_task_query()`'s own SQL with the
    two post-claim queue-/activity-pause rechecks it also issues on every
    successful claim — `claim_task_query()` alone is +1.9%, reported
    separately since it's what the `EXPLAIN`-based evidence above is built
    on), without asserting a range, a frequency, or a direction (e.g.
    "always positive") for runs whose evidence no longer exists in the
    repository to audit. An earlier revision of this page's real-drain
    figures and buffer deltas used a confounded seeding methodology
    instead: the two labels had been seeded with independently-random
    `id`/`activity_id` values, and since every claim's non-HOT `UPDATE`
    touches every applicable index on the table, not just the one this
    predicate adds, some of what had looked like a `schedule_to_close_at`
    effect on the main query may have been that confound instead — see
    that page's "Workload" section for the fix. That earlier revision's
    own artifacts are no longer committed (the repro script overwrites
    the same canonical filenames every run), so this page does not cite
    its pre-fix percentages or draw a magnitude conclusion from the
    comparison. The committed run now shows the two labels landing on *different* plans at
    the 100,000-row depth, with the expensive one on `no-schedule-to-close`
    this time (an earlier, since-superseded committed run had neither
    label on the expensive plan, so this is the only committed data point
    for which label it lands on). That page's "100,000-row plan choice"
    section is explicit that this does **not** show the instability is
    unrelated to `schedule_to_close_at` — populating that column changes
    the planner's actual row-count estimate for the shared candidate scan
    (68,360 vs. 99,990 in this run's own committed plans, both against a
    real 100,000 rows), so a plan flip either way is equally consistent
    with that predicate's effect on planner inputs and with unrelated
    `ANALYZE`-sample noise; the page does not have the evidence to tell
    those apart. That same section also explains why it asserts
    no frequency, ratio, or before/after count for this, including why an
    earlier revision's "N of M runs" framing, and later a spelled-out
    sample-of-two-against-two restating the same statistic in prose, both
    had to be walked back once those runs' artifacts were no longer
    available to audit. **This is a different question from issue #1177's
    finding** (see
    [any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177))
    that this same column independently defeats sort-elision/`LIMIT`
    pushdown regardless of its value — a plan-*eligibility* effect. This
    page's capture measures the column's marginal buffer/storage cost
    against `claim_task_query()` exactly as it stands today, where the
    `CASE` key and the other always-present residual predicates already
    force the collapsed plan shape in both the seeded and unseeded state
    (every committed plan needs the same external-merge `Sort` regardless
    of which scan feeds it, including the 100,000-row depth's committed
    run, where the two labels land on different scans but the identical
    sort either way) — so the two findings don't conflict: #1177 explains why
    dropping this predicate alone would not recover the cheap plan, while
    this page measures what it costs to keep it, holding the already-collapsed
    plan shape fixed.
    **Follow-up (issue #1971):** these figures predate the seek window and
    the fillfactor of 80 that issue #1811 set. The default claim now runs the
    full scan measured here only as a fallback. See
    [the seek window](#the-seek-window-issue-1971).
  * **Worker sessions (#606)** — measured directly, on a genuinely different
    axis from issue #1177 just below: `docs/performance-worker-sessions.md`
    seeds `session_id` and `sticky_worker_id`/`sticky_until`/`sticky_timeout`
    via a per-row `INSERT`-then-`UPDATE`-then-`COMMIT` lifecycle matching
    `queue::enqueue()`'s real per-task write (as issue #606's hard-pin design
    always writes them) and finds a real, moderate-to-large buffer cost on the
    claim query — +40.9% on a single first claim against a cache-warm table
    at the 10,000-row headline depth, corroborated by a real 10,001-call
    production-shaped drain at +29.0% (same order of magnitude, unlike an
    earlier bulk-transaction capture this page's own history superseded).
    Mechanism: row-width growth compounded by MVCC bloat from the second
    write, not a plan inefficiency — no query-shape fix applies; see that
    page for the full measurement, including why it does not isolate worker
    sessions from ordinary sticky routing's own cost (measured separately,
    immediately below), and an open question about seeding transaction
    granularity for multi-activity decision fan-outs that a review round
    raised but this pass did not chase down.
    This is a buffer-cost measurement, not a plan-eligibility one — it does
    not supersede or overlap with issue #1177's finding that worker
    sessions' predicate, like `schedule_to_close`'s and sticky routing's,
    independently defeats sort-elision (see immediately below); the two are
    answers to different questions about the same predicate.
    **Follow-up (issue #1971):** these figures predate the seek window and
    the fillfactor of 80 that issue #1811 set. The default claim now runs the
    full scan measured here only as a fallback. See
    [the seek window](#the-seek-window-issue-1971).
  * **Sticky routing (#235)** — measured directly:
    [`docs/performance-sticky-routing.md`](performance-sticky-routing.md)
    seeds `sticky_worker_id`/`sticky_until`/`sticky_timeout` (session_id left
    `NULL`, isolating this predicate from worker sessions' own) via the same
    per-row `INSERT`-then-`UPDATE`-then-`COMMIT` lifecycle
    `queue::enqueue()`'s real write uses for an ordinary sticky pin, reusing
    the `no-sticky` control's exact `id`/`activity_id` values in their
    original physical insertion order (a Codex review finding on this page's
    own PR caught an earlier revision seeding each label's B-trees with
    independently-random keys instead — see that page's Harness correction
    section), and finds a real, moderate buffer cost that **grows
    monotonically across every published depth** — +18.9% at 1,000 rows,
    +32.9% at the 10,000-row headline depth, +36.2% at 100,000 rows —
    corroborated by a real 10,001-call production-shaped drain at +18.3%.
    Mechanism: the same row-width/MVCC growth worker sessions' page
    documents, smaller in magnitude since only one column pair is set
    rather than two — no query-shape fix applies. Both labels choose the
    identical `Seq Scan` plan shape at every depth including 100,000 rows;
    an earlier revision of this measurement reported a plan-shape crossover
    there, which review traced to the same seeding confound rather than to
    `sticky_worker_id` itself — see that page for the corrected capture.
    What issue #1177 adds is a
    different kind of evidence, not a cost figure: in isolation, sticky
    routing's predicate — together with `schedule_to_close`'s and worker
    sessions', both also measured — independently defeats sort-elision and
    `LIMIT` pushdown regardless of the value it is tested against,
    reproducing the same collapsed plan shape this page's own headline
    finding describes. See
    [any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177).
    In the full production query the `CASE` key and the always-present
    predicates already force that same collapse regardless of any one of
    these three, so this page's own cost measurement above is what fills
    the gap that plan-eligibility finding cannot. "cheap inline column
    tests" was this page's own now-retracted reading of their
    *plan-eligibility* effect, not a corrected *cost* measurement —
    replacing one unsupported cost claim with another would have been no
    improvement, which is why all three now carry a real measurement
    instead.
    **Follow-up (issue #1971):** these figures predate the seek window and
    the fillfactor of 80 that issue #1811 set. The default claim now runs the
    full scan measured here only as a fallback. See
    [the seek window](#the-seek-window-issue-1971).
* **Queue count is a parameter, but it is not swept.** `Scenario.queues`
  parameterizes how many distinct queues the backlog spreads across, and every
  published row holds it at 4. Backlog depth and claimer count *are* varied.
  Spreading the same backlog over more queues does not obviously help — the
  claim filter is `queue_name = ANY($1)`, so a worker bound to all four still
  scans all four — but that is an expectation, not a measurement.
* **The scheduler tick and the timeout scanner are not benchmarked here.** They
  are separate hot paths and separate work.

## See also

* `benches/claim_bench.rs` — the report generator.
* `tests/integration/claim_bench_support.rs` — the harness, shared verbatim
  between the benchmark and the gate so published and gated numbers can never be
  produced by different code.
* `tests/integration/claim_budget_tests.rs` — the gate.
* `docs/sharding.md` — what to do when the backlog table says you have outgrown
  one shard.
* `docs/perf-artifacts/queue-pause-claim-anti-join/` — committed before/after
  `EXPLAIN`/`pg_stat_statements` evidence for
  [the queue-pause anti-join fix](#the-queue-pause-anti-join-fix).
* `cargo xtask perf queue-pause-claim` — regenerates that
  evidence from a clean checkout.
* `docs/perf-artifacts/pause-array-size/` — committed `EXPLAIN` evidence for
  [the pause-array-size sweep](#the-pause-array-size-sweep-issue-1215).
* `cargo xtask perf pause-array-size-claim` — regenerates
  that evidence from a clean checkout.
* `docs/perf-artifacts/concurrency-key-claim-predicate/` — committed
  before/after `EXPLAIN`/`pg_stat_statements` evidence for
  [the concurrency-key gate fix](#the-concurrency-key-gate-fix).
* `cargo xtask perf concurrency-key-claim` — regenerates
  that evidence from a clean checkout.
* `docs/perf-artifacts/claim-paused-gate/` — the PAUSED-run gate after the
  `idx_harvest_we_paused` partial index (issue #2212, PR #2215). With 50
  PAUSED-run tasks at the queue head, claim buffers fall from 6,515 to 1,289
  at 1,000,000 executions. The claimed ids are identical. Its `run.sh`
  regenerates the evidence.
* [`docs/performance-capability-labels.md`](performance-capability-labels.md) — the capability-labels claim
  predicate (#382) measurement referenced above.
* `docs/perf-artifacts/capability-labels-claim-predicate/` — committed
  `EXPLAIN`/`pg_stat_statements` evidence for that measurement.
* `cargo xtask perf capability-labels-claim` — regenerates
  that evidence from a clean checkout.
* [`docs/performance-schedule-to-close.md`](performance-schedule-to-close.md) — the `schedule_to_close_at` claim
  predicate (#378) measurement referenced above.
* `docs/perf-artifacts/schedule-to-close-claim-predicate/` — committed
  `EXPLAIN`/`pg_stat_statements`/heap-growth evidence for that measurement.
* `cargo xtask perf schedule-to-close-claim` — regenerates
  that evidence from a clean checkout.
* [`docs/performance-worker-sessions.md`](performance-worker-sessions.md) — the worker-sessions claim predicate
  (#606) measurement referenced above.
* `docs/perf-artifacts/worker-session-claim-predicate/` — committed
  `EXPLAIN`/`pg_stat_statements` evidence for that measurement.
* `cargo xtask perf worker-session-claim` — regenerates
  that evidence from a clean checkout.
* [`docs/performance-history-ceiling.md`](performance-history-ceiling.md) — a separate scanner, not part of
  `claim_task_query()`: the workflow-history-ceiling check
  (`timeout::enforce_workflow_history_ceiling`, issue #493) fixed a
  correlated `harvest_events` event-count subquery that was evaluated twice
  per RUNNING execution on every timeout-scanner tick.
* Issue #1177 — reproduction and full `EXPLAIN` captures for
  [any residual predicate defeats sort-elision](#any-residual-predicate-defeats-sort-elision-issue-1177).
* [`docs/design/DESIGN-1971.md`](design/DESIGN-1971.md) — the planning record and design of
  [the seek window](#the-seek-window-issue-1971).
* [`docs/performance-claim-batched-seek-and-refine.md`](performance-claim-batched-seek-and-refine.md) —
  issue #1340's batched seek-and-refine claim (`queue::claim_task_batched`,
  additive, not wired into the default claim path), measured against the
  single-row query above.
* `docs/perf-artifacts/claim-batched-seek-and-refine/` — committed `EXPLAIN`
  evidence for that measurement.
* `cargo xtask perf claim-batched-seek-and-refine` —
  regenerates that evidence from a clean checkout.
* [`docs/performance-keyed-claim-running-counts.md`](performance-keyed-claim-running-counts.md)
  — a keyed claim counted every running task (issue #2744). A window count
  per pending key cuts the keyed claim from 1,094 to 112 buffers per call.
* [`docs/performance-task-queue-hygiene.md`](performance-task-queue-hygiene.md) —
  claim latency after 1M terminal task rows, before and after the
  terminal-task janitor and table tuning (issue #1811).
* [`docs/performance-deep-backlog.md`](performance-deep-backlog.md) — the claim
  path on a seeded, skewed 1M-row backlog with 10% dead tuples (issue #1956).
  It measures the depth scaling that issue #1340 left open.

### Other profiling notes

Instruction/allocation-count profiling passes over other hot paths, each a
standalone note rather than part of the claim-path attribution table above:

* [`docs/performance-replay.md`](performance-replay.md) — `WorkflowReplayer`'s
  in-memory replay path against issue #135's CPU-path budget; shipped fix.
* [`docs/performance-verify.md`](performance-verify.md) —
  `ReplayVerifier::verify_dir`'s opaque-payload guard fast-path; shipped under
  maintainer override after falling short of the autonomous gate.
* [`docs/performance-schema-validation-lazy-path.md`](performance-schema-validation-lazy-path.md)
  — lazy JSON-Pointer path construction in schema validation (issue #373).
* [`docs/performance-schema-validate-kind-gated-lookups.md`](performance-schema-validate-kind-gated-lookups.md)
  — kind-gated keyword lookups in schema validation (Ir -18.8%).
* [`docs/performance-det-check.md`](performance-det-check.md) — fusing a
  redundant per-line comment scan in `harvest det-check` (issue #778).
* [`docs/performance-det-check-line-trim.md`](performance-det-check-line-trim.md)
  — an ASCII-fast-path `str::trim()` replacement for the same scan's
  per-line whitespace trim; a real but sub-floor win (best corrected
  variant: 2.35% instruction reduction against a >=5% floor) — a negative
  result. An earlier cut of the same variant had a real vertical-tab
  correctness bug, caught by review before it shipped.
* [`docs/performance-dag-graph.md`](performance-dag-graph.md) — hoisting a
  per-node rebuild out of `GET /dag-run-graph` (issue #690).
* [`docs/performance-dag-build-simulate.md`](performance-dag-build-simulate.md) —
  `DagBuilder::build` and `DagSimulator::run`; a negative result.
* [`docs/performance-dlq-aggregate.md`](performance-dlq-aggregate.md) — DLQ
  aggregate grouping (issue #385/#613); a measured fix that was reverted after
  review found a regressing input shape — a negative result.
* [`docs/performance-dlq-merge.md`](performance-dlq-merge.md) — the DLQ
  cross-shard merge stage that runs after the grouping above; redundant key
  clones removed.
* [`docs/performance-stall-diagnosis.md`](performance-stall-diagnosis.md) — an
  allocation-free ranking pass over `GET /api/harvest/workflows/{id}/diagnose`
  (issue #809).
* [`docs/performance-diagnose-latency.md`](performance-diagnose-latency.md) —
  end-to-end wall-clock latency of that same endpoint against a real
  Postgres, confirming issue #809's published `p95 < 500 ms` claim with a
  measured number across fan-out width, fleet size, and the replay path
  (issue #1194).
* [`docs/performance-workflow-children-traversal.md`](performance-workflow-children-traversal.md)
  — batching the N+1 in `GET /workflows/{id}/children?depth=N` (issue #786-adjacent).
* [`docs/performance-history-bloat-filter.md`](performance-history-bloat-filter.md)
  — the `min_history_events` and `history_bloat_min_events` filters of three
  `crates/autumn-harvest-plugin/src/api/` queries. `COUNT(*) >= N` counted every
  event of a run. A bounded `EXISTS (... OFFSET N-1 LIMIT 1)` reads at most N
  rows (buffers 3,976 → 94 on a 448,175-event run, -97.6%). Shipped.
* [`docs/performance-schedule-overdue-aux.md`](performance-schedule-overdue-aux.md)
  — the same N+1 shape in `GET /admin/schedules`'s overdue-aux computation
  (issue #696).
* [`docs/performance-schedule-overdue-pass.md`](performance-schedule-overdue-pass.md)
  — the aux-lookup fix's own named follow-up: the identical N+1 shape in
  `scheduler::overdue_schedule_pass`, the scheduler tick's periodic
  overdue-gauge sampler (issue #696).
* [`docs/performance-usage-report-activity-lookback.md`](performance-usage-report-activity-lookback.md)
  — indexing the activity-attempt lookback LATERAL join in `GET /admin/usage`
  (issue #596), the one CTE the 2026-07 usage-report-indexes migration missed.
* [`docs/performance-external-outbox-scan.md`](performance-external-outbox-scan.md)
  — indexing both sides of the three external signal/cancel/await outbox claim
  queries, and pinning their plan against a stale row estimate (issue #1486).
* [`docs/performance-external-outbox-idle.md`](performance-external-outbox-idle.md)
  — a pending table for the same three claims, so an idle claim no longer
  reads the request history (issue #2724). After a vacuum of the new table,
  942,191 buffers become 0 at 200,000 resolved requests.
* [`docs/performance-quota-history-bytes.md`](performance-quota-history-bytes.md)
  — measuring the `history_bytes` admission check's cost claim (issue #946
  AC7); partially inaccurate claim, no fix identified.
* [`docs/performance-quota-reconcile-candidate-scan.md`](performance-quota-reconcile-candidate-scan.md)
  — `reconcile_quota_keys_from` candidate-scan cost under mixed-deployment
  skew (issue #1226 follow-up); confirms the scaling risk is a permanent
  per-tick cost, not a rollout expense, and diagnoses a planner
  cardinality misestimate as the cause. That pass shipped no fix. Issue #1631
  (PR #1855) later made the scan seek once per registered name. A tick now
  reads at most `batch_size` rows per name.
* [`docs/performance-codec-rotation-reencrypt.md`](performance-codec-rotation-reencrypt.md)
  — skipping a JSON round-trip in the codec-key-rotation re-encryption sweep
  (issue #948).
* [`docs/performance-sqlite-runtime-drive.md`](performance-sqlite-runtime-drive.md)
  — the first profiling harness for `autumn-harvest-sqlite`; findings only, no
  local fix cleared the floor.
* [`docs/performance-sqlite-hot-path.md`](performance-sqlite-hot-path.md)
  — compiled statements, a warm history and one sync fewer per activity on
  the `SqliteRuntime` drive path.
* [`docs/performance-sqlite-reclaim-probe.md`](performance-sqlite-reclaim-probe.md)
  — the run reclaim of each drive cycle probes before its `UPDATE`, so it
  builds no ephemeral b-tree. A short run allocates 42% fewer bytes.
* [`docs/performance-sqlite-driver-idle.md`](performance-sqlite-driver-idle.md)
  — an idle SQLite driver waits for its next deadline, not a tick. Idle CPU
  falls 95% with 1,000 parked runs, and a timer fires within 5 ms.
* [`docs/performance-sqlite-sealed-drain.md`](performance-sqlite-sealed-drain.md)
  — the drain of the runs that a connection sealed. Each call opened a write
  transaction on the `TEMP` database, even with nothing to drain. The drain
  was 5.40% of all `Ir` and 47.59% of all heap bytes in the throughput
  harness. It now reads first and deletes only a row it read: -41.83% heap
  bytes and -3.59% `Ir`.
* [`docs/performance-cold-decision-lent-history.md`](performance-cold-decision-lent-history.md)
  — the Postgres worker lends its history to each replay, and a parked run
  shares that one history with its resident workflow.
* [`docs/performance-activity-pending-read.md`](performance-activity-pending-read.md)
  — an activity start, completion and failure read the events of their own
  activity id, not the full history of the run (issue #2784).
* [`docs/performance-redis-claim-roundtrip.md`](performance-redis-claim-roundtrip.md)
  — a duplicate `ensure_group` round trip on every `RedisTaskQueue::claim`
  poll, measured in socket-syscall counts (PR #1387).
* [`docs/performance-schedule-bulk-audit.md`](performance-schedule-bulk-audit.md)
  — the per-row audit-insert N+1 in the Vantage schedules bulk-pause/resume
  actions (issue #951), batched into one chunked insert call per shard
  (multiple statements past 4,999 matched rows).
* [`docs/performance-dlq-bulk-discard.md`](performance-dlq-bulk-discard.md) —
  the per-row `DELETE` N+1 in `POST /dead-letters/discard` (issue #1421),
  batched into one `DELETE ... WHERE id = ANY($1)` call.
* [`docs/performance-mixed-suspension-timer-batch.md`](performance-mixed-suspension-timer-batch.md)
  — the per-timer lookup, `NOW()` and `INSERT` N+1 in a mixed suspension
  batch (`persist_mixed_suspension_batch`), batched to one statement each
  (statements per park `4n` → 4).
* [`docs/performance-activity-fanout-enqueue.md`](performance-activity-fanout-enqueue.md)
  — the per-activity `INSERT` N+1 in a workflow decision's
  `ScheduleActivity` fan-out (`persist_scheduled_activities` /
  `persist_mixed_suspension_batch`), batched into one multi-row `INSERT`
  call via `queue::enqueue_batch` (`enqueue_calls` n → 1 at every swept
  size).
* [`docs/performance-mutex-lease-reclaim.md`](performance-mutex-lease-reclaim.md)
  — the per-key three-statement N+1 in `mutex::reclaim_expired_leases_and_wake`,
  the durable-mutex lease scanner's crash-recovery sweep, collapsed into
  one statement per key (`calls` -66.7% at every swept size; buffers flat
  by design, so the fix is measured in DB-socket syscalls instead: `sendto`
  -44.5%, `recvfrom` -40.9%).
* [`docs/performance-broken-session-scan.md`](performance-broken-session-scan.md)
  — the two `harvest_task_queue.session_id` seeks in
  `sessions::enforce_broken_sessions`, which had no index after migration
  `20261003201739`. A partial index cut their buffers by 99.7% and the
  pass total by 91.4% at 1,600 broken sessions, with identical outcomes.
* [`docs/performance-mutex-terminal-sweep-table-present.md`](performance-mutex-terminal-sweep-table-present.md)
  — `mutex::sweep_terminal_holder_and_wake`, reached from the workflow
  completion-trigger evaluator (skipped on a successfully-retried failure),
  continue-as-new sealing, and reset, issuing its `table_present()`
  migration guard three redundant times in one transaction (issue #691
  follow-up); `calls` is really 3 → 1, but measured on a single reused
  connection (matching production) the buffer delta is 0 — Postgres's own
  backend-local syscache
  already makes calls 2 and 3 free. No fix ships.
* [`docs/performance-metrics-sampler-guard.md`](performance-metrics-sampler-guard.md)
  — four worker samplers issuing SQL with no `metrics.is_enabled()` guard
  (issue #1428), eliminated entirely rather than reduced (pool-touch count
  and corroborating `strace` `connect` calls both N → 0).
* [`docs/performance-population-sampler-cadence.md`](performance-population-sampler-cadence.md)
  — two population samplers ran on the 500 ms poll interval and used 77% of
  the buffers at 1M executions (issue #2668). A 15 s interval cuts the calls
  by 30 times.
* [`docs/performance-gauge-sample-interval.md`](performance-gauge-sample-interval.md)
  — six more gauge samplers ran on the poll interval, and the stranded-work
  query had a quadratic plan. A `NOT EXISTS` probe fixes the plan. One 15 s
  gauge interval cuts the sampler buffers per worker-hour by 98.3% at the
  small size.
* [`docs/performance-dlq-depth-counter.md`](performance-dlq-depth-counter.md)
  — the DLQ depth gauge read every dead letter: 744,158 buffers per call at
  1M dead letters. A counter of delta rows, kept by triggers, makes it 1
  buffer. A one-row dead-letter write costs about 2 to 4 buffers more.
* [`docs/performance-concurrency-live-index.md`](performance-concurrency-live-index.md)
  — the concurrency gauge read the whole task queue (issue #2678). A partial
  index on the live keyed rows cuts each call by 93% at each size.
* [`docs/performance-completion-trigger-outbox-queue.md`](performance-completion-trigger-outbox-queue.md)
  — the per-row `harvest_schedules` lookup in
  `completion_trigger::enforce_completion_triggers_outbox`'s cross-shard
  relay scan, batched into one `workflow_name = ANY($1)` call via
  `resolve_target_queues_batch` (`lookup_calls` n → 1 at every swept size).
* [`docs/performance-completion-callback-outcome-batch.md`](performance-completion-callback-outcome-batch.md)
  — the completion-callback scanner's per-row `apply_outcome` UPDATE in
  `completion_callback::fire_due_on_conn`, batched into one write per outcome
  class (`Delivered`, `Backoff`), not one per row (statement calls 100 → 2 on
  the measured mixed tick, PR #1748).
* [`docs/performance-critical-path.md`](performance-critical-path.md) — a
  redundant second edge-set traversal in
  `critical_path::CriticalPathAnalyzer::analyze`'s sink detection, folded
  into the existing per-level DP loop (instructions -15.45%, PR #1500).
* [`docs/performance-poison-pill-orphan-recheck.md`](performance-poison-pill-orphan-recheck.md)
  — the per-orphan worker-liveness re-check in
  `poison_pill::reclaim_orphaned_tasks`'s requeue path, folded into the
  write that follows the row-lock statement, not the row lock itself
  (3-to-2 statement reduction; total statements -33% at every swept size;
  worker-liveness calls n → 0, PR #1545).
* [`docs/performance-queue-coverage.md`](performance-queue-coverage.md) — the
  O(pending queues x workers x queues-per-worker) nested scan in
  `queue_coverage::partition_uncovered_and_paused`, the per-shard core of
  `GET /admin/queue-coverage` (issue #774), indexed into an O(1)-average
  `HashSet` lookup per pending queue (instructions -83.6%; falls back to
  the original direct scan for a `?queue_name=`-filtered single-row call).
* [`docs/performance-build-reachability-fanout.md`](performance-build-reachability-fanout.md)
  — the per-build N+1 in `build_routing::all_build_reachability`, the
  Vantage Builds page and `GET /admin/builds`'s counter query (issue #171),
  batched into three grouped queries (one per source table) instead of one
  combined query per distinct build id.
* [`docs/performance-history-export.md`](performance-history-export.md) — a
  self-referential re-serialization loop in `history_export::export_history`,
  the archival-export path `retention.rs`'s reclamation sweep calls per
  retiring execution (issue #524/#698/#772/#798), solved as an O(1) fixed
  point (instructions -22.08%, alloc bytes -19.89%).
* [`docs/performance-history-fingerprint.md`](performance-history-fingerprint.md)
  — a per-event canonicalization buffer in
  `shard_rebalance::history_fingerprint`, the replay-determinism check a
  shard migration runs on both sides of a copy (`docs/sharding.md`), fixed
  by reusing one buffer across events (alloc bytes -16.45%).
* [`docs/performance-lineage.md`](performance-lineage.md) — the `visited`/
  `next`/`node.children` vecs in `lineage::LineageWalk`/
  `LineageTreeReport::finish`, the in-memory half of
  `GET /workflows/{id}/lineage` (issue #621), pre-sized from what each level
  actually admits; `nodes` and `by_parent` stay growing from empty after a
  post-review correction (instructions -2.37%, alloc bytes -27.12%, this
  fix's final fifth-round-corrected numbers).
* [`docs/performance-outbox-start-relay.md`](performance-outbox-start-relay.md)
  — the per-row delivery-mark N+1 in
  `outbox::drain_workflow_start_outbox_batch`, the workflow-start outbox
  relay's periodic drain (issue #1620), batched into one
  `UPDATE ... FROM UNNEST(...)` call per outcome (delivered, failed) per
  chunk of `OUTBOX_MARK_FLUSH_EVERY` outcomes, not one call per row and
  not one call per drain (review-round correction: chunking, not a single
  end-of-drain flush, bounds how long a row's claim stays held;
  `mark_calls` n → 1/3/7 at n=5/20/50, an eightfold constant-factor
  reduction, not a complexity-class one; `mark_buffers` -28.2% at n=50).
* [`docs/performance-harvest-verify-split-top.md`](performance-harvest-verify-split-top.md)
  — `autumn-harvest-verify`'s `util::split_top`, the balanced-delimiter
  splitter every path/type decomposition in the MIR-level determinism
  analyzer goes through (issue #962), guarded with a first-byte check
  before its `starts_with` call (instructions -13.54%, PR #1597).
* [`docs/performance-status-summary-stalled.md`](performance-status-summary-stalled.md)
  — `status_summary::count_stalled_candidates`'s correlated `NOT EXISTS`
  anti-join, 86.9% of a `GET /admin/status` request's buffers on a
  3,000-active-execution fixture (issue #1643), rewritten as a
  `MATERIALIZED` CTE anti-joined by equality (`Nested Loop Anti Join` →
  `Hash Anti Join`; -97.8% buffers in the execution-heavy regime, a
  smaller but real win in the other two measured regimes, PR #1656).
* [`docs/performance-queue-fairness.md`](performance-queue-fairness.md) —
  `queue_fairness::weighted_queue_order`, the weighted-random queue-selection
  step `Worker::poll_once` runs on every poll once an operator configures
  `WorkerConfig::queue_weights` (issue #515), 53.72% of a 16-queue/20,000-poll
  harness; a per-queue `String` clone eliminated by returning a borrowed
  permutation instead (instructions -36.26%, allocations -76.18%).
* [`docs/performance-payload-codec-owned-transform.md`](performance-payload-codec-owned-transform.md)
  — `payload_codec::{encode_payload, decode_payload}`'s identity-codec fast
  path, run once per payload-bearing field of every workflow event ever
  appended or replayed (`store.rs`'s `encode_event`/`decode_event`), 52.05%
  of a 454,000-event-round-trip harness's allocation blocks; a redundant
  `serde_json::Value` clone eliminated by taking the field by value
  (`std::mem::take`) instead of borrowing it from the event tree the caller
  already owns (instructions -36.89%, allocation blocks -52.05%).
* [`docs/performance-decode-event-payload-move.md`](performance-decode-event-payload-move.md)
  — `PayloadCodecs::decode_event` moves each payload tree into its field
  instead of letting serde rebuild it (issue #2136). `decode_event` drops
  54.3% of its instructions in `payload_codec_profile`. The note also
  records the allocator and `preserve_order` alternatives measured for that
  issue.
* [`docs/performance-encode-event-payload-move.md`](performance-encode-event-payload-move.md)
  — `PayloadCodecs::encode_event_owned` moves each payload tree into the
  stored value, and `encode_event` clones instead of a serde copy (issue
  #2499). `payload_codec_profile` drops 19.4% of its instructions.
* [`docs/performance-event-row-encode-text.md`](performance-event-row-encode-text.md)
  — the append path binds each row as encoded JSON text from
  `PayloadCodecs::encode_event_json`, so it no longer clones the event
  (issue #2804). The row encode drops 61.0% of its instructions and 92.6%
  of its allocation blocks in `event_row_encode_profile`.
* [`docs/performance-parent-close-cascade-unfinished-handlers.md`](performance-parent-close-cascade-unfinished-handlers.md)
  — the per-child `harvest_events` N+1 in
  `check_and_report_unfinished_handlers`'s parent-close-cascade callers,
  spanning eighteen call sites across `worker.rs`, `timeout.rs`,
  `execution.rs`, and `completion_trigger.rs`; batched into a chunked
  `eq_any` query via `check_and_report_unfinished_handlers_batch` (calls
  400→4 at a 400-child fixture, 100 executions per chunk).
* [`docs/performance-timeline-acckey-hash.md`](performance-timeline-acckey-hash.md)
  — the three-write derived `Hash` for `timeline::AccKey`, the lookup key of
  `derive_timeline` behind `GET /workflows/{id}/timeline` (issue #739, PR #1894);
  replaced by a manual impl that writes one 128-bit value (instructions
  -8.3%, callgrind).
* [`docs/performance-metrics-rs-labels.md`](performance-metrics-rs-labels.md)
  — two per-attempt string allocations. `MetricsRsRecorder` label values are
  interned as `&'static str` (instructions -10.97%, allocation blocks
  -66.65%). `CircuitBreakerRegistry` seeds its states, so its hot paths
  allocate no key (instructions -16.41%, allocation blocks -99.90%).
* [`docs/performance-standalone-activity-overhead.md`](performance-standalone-activity-overhead.md)
  — the cost of a one-step workflow against a bare activity (issue #1987).
  It writes 17 rows per job with a regular activity and 10 with a local
  activity. A bare task row writes 3, and a modelled standalone job 6.
  [ADR 0007](adr/0007-standalone-activity.md) records the decision.
* [`docs/performance-audit-chain-verify.md`](performance-audit-chain-verify.md)
  — `ChainVerifier::push` in the audit-export chain check recomputed the keyed
  HMAC state for every row. It now sets each key up once and streams the
  canonical row into the MAC (instructions -21.3%, allocation blocks -77.8%).
* [`docs/performance-timeout-refill-shared-page.md`](performance-timeout-refill-shared-page.md)
  — before issue #2126, the four task-timeout lanes read one page of live
  rows four times per pass. Lanes at one position now share one refill
  statement (refill buffers -75% at 100,000 live rows, `pg_stat_statements`).
* [`docs/performance-queue-age-gauge.md`](performance-queue-age-gauge.md)
  — before issue #2339, `oldest_pending_ages` read every eligible pending row
  on each sampler tick. It now seeks the oldest 32 rows per queue and falls back
  to the full read only when it cannot settle the answer (age buffers -88.8%,
  -98.6% and -99.5% at 20k, 100k and 300k pending rows, `pg_stat_statements`).
* [`docs/performance-queue-depth-gauge.md`](performance-queue-depth-gauge.md)
  — before issue #2356, the depth gauge counted every eligible pending row on
  each sampler tick. It now counts each queue up to 10,000 rows, by a walk of
  the index or one pass (depth buffers +7.6%, -20.1% and -36.7% at 20k, 100k
  and 300k pending rows; 22,744 to 114 for one queue of 1,000,000 rows).
* [`docs/performance-stream-append-count.md`](performance-stream-append-count.md)
  — `append_stream_chunks` counted every stored chunk of a run on each append.
  It now skips the count while the offset span plus the new chunks fits the cap
  (count buffers -99.8%, total buffers -35.5% over full stream lifetimes).
* [`docs/performance-sla-breach-scan.md`](performance-sla-breach-scan.md)
  — the soft-SLA breach scan read the whole executions table on every timeout
  tick, because the planner could not prove its predicate implies the partial
  index's. It now repeats the index clause and uses the index (buffers
  19,887 → 1 at 1,000,000 executions, `EXPLAIN (ANALYZE, BUFFERS)`).
* [`docs/performance-analyzer-large-payload.md`](performance-analyzer-large-payload.md)
  — `LargePayloadRule` in `HistoryAnalyzer::analyze` built the JSON text of
  each payload to measure it. A counting writer now measures it with no text
  (instructions -77.5%, allocated bytes -97.6%, PR #2287).
* [`docs/performance-debug-diff-redaction-probe.md`](performance-debug-diff-redaction-probe.md)
  — `debugger::is_redacted_export` in `harvest debug diff` parsed each
  snapshot into a `Value` tree to read one key. A map visitor now reads the
  key with no tree (pipeline instructions -23.7%, allocation blocks -16.5%,
  PR #2292).
* [`docs/performance-chrome-trace-export.md`](performance-chrome-trace-export.md)
  — `trace_export::export_chrome_trace` returned `json!(events)`, which
  copied the finished event tree. It now moves the vector into
  `Value::Array` (instructions -34.8%, allocation blocks -35.4%, PR #2279).
* [`docs/performance-fork-scheduled-occurrence.md`](performance-fork-scheduled-occurrence.md)
  — `fork::scheduled_occurrence` hashed every scheduled activity name to
  count one name. Two passes with no map replace it (instructions -49.2% at
  K=1000, PR #2214). The cost stays quadratic in K.
* [`docs/performance-decision-owner-baseline.md`](performance-decision-owner-baseline.md)
  — the baseline for the decision owner (issue #2248): claim latency by
  task kind on the assay #14 shape, the phases of the decision persist, and
  a criterion bench of the second fence row. Owner mode with DR on adds
  two statements and about 20% to the persist at one writer, so it fails
  the stage 1b bar of 10%. Issue #2255 fuses the two into one statement.
  The persist then passes the bar, at 9.3% faster than DR alone.
* [`docs/performance-owner-failover.md`](performance-owner-failover.md)
  — owner failover on real Postgres (issue #2254): a frozen owner, `kill -9`
  and a scale-out from 4 to 8 workers. All four tests pass. After a kill,
  the next decision runs in 10.2 s to 10.3 s, inside the 11 s bound. After
  issue #2296, a re-run settles the scale-out in 5.3 s to 5.5 s, not 8.4 s
  to 9.8 s.
* [`docs/performance-owner-decider.md`](performance-owner-decider.md)
  — stage 1b of the decision owner (issue #2255). The owner decider takes
  workflow tasks by execution, so the claim loops claim 3 tasks per
  3-activity workflow instead of 7. On a 4-CPU host the CPU limits the gain
  to 1.27x at one claim loop. The fused fence result is on the page. A
  re-run after issues #2296 and #2308 gives 1.28x at one claim loop.
* [`docs/performance-match-activity-fanout.md`](performance-match-activity-fanout.md)
  — `HistoryMatcher::match_activity` on a fan-out history (issue #2330). The
  terminal scan reads a position index, so a fan-out replay is no longer
  quadratic. At N=1000 it costs 72% fewer instructions. A sequential history
  costs 0.7% more. Issue #2338 moves the external stash, timer fire
  and child terminal scans onto the same index. At N=1000 a fan-out after one
  external signal costs 80% fewer instructions. Shipped. Before issue #2330,
  PR #2303 hashed event positions without `SipHash` (instructions -61.6% at
  N=1000).
* [`docs/performance-payload-depth.md`](performance-payload-depth.md)
  — the depth walk that the worker runs on every activity result (issue
  #2312). The walk is 10.6% of a harness that only clones and checks. The one
  idea saves at most 18.5% of the walk, so it stays unbuilt. The production
  impact is undetermined. A negative result.
* [`docs/performance-group-commit.md`](performance-group-commit.md)
  — group commit of one decision partition (issue #2256). Waiting decisions
  share one transaction, with a savepoint each. Paired bursts give 1.16x
  throughput at 16 writers and 1.33x at 64. A lone decision keeps its p50
  (0.998 of the lane with grouping off).
* [`docs/performance-fork-resolve-shapes.md`](performance-fork-resolve-shapes.md)
  — `fork::resolve_activity` and `settle_holds` on five recorded-fork decision
  shapes (issue #2000). The race-loser hold and scope-cancel paths are cubic in
  K: one sibling scan in `source_race_winner` is 91.85% of the run at K=800.
  Serve, override and miss stay quadratic. Baseline only, no code change.
* [`docs/performance-fork-race-winner-index.md`](performance-fork-race-winner-index.md)
  — `fork::settle_holds` indexes the source terminals once per batch. The
  race-loser hold and scope-cancel paths go from cubic to quadratic in K.
  Hold at K=400: -82.3% instructions. At K=800: -90.6%.
* [`docs/performance-fork-decision-compare.md`](performance-fork-decision-compare.md)
  — `fork::settle_holds` compares the source and fork decisions once per
  batch, not once per held loser. The input comparison was 66.59% of the
  race-loser hold path at K=400. Hold at K=400: -69.6% instructions. At
  K=800: -70.9%.
* [`docs/performance-fork-race-outcomes.md`](performance-fork-race-outcomes.md)
  — the sibling walk of `fork::source_race_winner` ran once per held race
  loser. It is 49.40% of the race-loser hold path at K=400. It now ranks the
  siblings once per decision. Hold at K=400: -51.4% instructions. At K=800:
  -55.4%.
* [`docs/performance-fork-hold-index.md`](performance-fork-hold-index.md)
  — `fork::held_for_its_winner` walked the fork and the source once per
  held race loser. It is 35.56% of the race-loser hold path at K=400. It
  now indexes each answer once per batch. Hold at K=400: -30.2%
  instructions. At K=800: -36.9%.
* [`docs/performance-fork-validate.md`](performance-fork-validate.md)
  — the pure checks of one fork request, `reset::resolve_reset_point` then
  `fork::validate_fork` (issue #2000). The cost is linear in the history:
  4,006 to 4,576 `Ir` per event with `LastWorkflowTask`, which runs
  `boundary_validity` twice. At P=16,500 that pass is 96.6% to 98.2% of the
  cost, mostly allocator and `format!` work on its pending keys. Baseline only.
* [`docs/performance-owner-kernels.md`](performance-owner-kernels.md)
  — the pure decision-owner kernels around each decision (issues #2249,
  #2256): partition hash 366 `Ir`, claim mask 5,844 `Ir` at 512 held
  partitions, lone batch plan 112 `Ir`. Baseline only. `plan_batch` drains a
  queue with D(D−1)/2 execution comparisons, and one renewal scans its
  tenures in O(H²).
* [`docs/performance-owner-disk-cache.md`](performance-owner-disk-cache.md)
  — `OwnerDiskCache` store, append, load and entity row (issue #2258); a
  baseline. A fresh store costs about 17,300 instructions per event and a
  load about 17,200, both linear. An append decision costs about 196,000, and
  its two new events are at most 21.75% of it. Uncached SQL parses and two SHA-256
  hashes lead the fixed cost.
* [`docs/performance-entity-sql.md`](performance-entity-sql.md)
  — `entity_sql::run`, the read-only SQL over one entity state (issue
  #2260); a baseline. Each query has a fixed cost of 411,663 instructions.
  The open, the setup statements and the close are 86.57% of a point query.
  A `json_each` scan adds about 8,179 per item and stays linear.
* [`docs/performance-entity-snapshot-replay.md`](performance-entity-snapshot-replay.md)
  — the cold replay of keyed-entity state snapshots (issue #2259) through
  `executor::run_workflow`: O(M×S) at about 172 `Ir` per snapshot byte.
  Baseline only. Skipping the discarded live snapshot, publishing the query
  view lazily and counting loaded bytes at load bound a 56.6% saving.
* [`docs/performance-entity-snapshot-lazy-live.md`](performance-entity-snapshot-lazy-live.md)
  — a replayed entity snapshot serialized the live state and dropped it
  unread. That was 23.29% of the cart replay at N=800. A replay now builds
  no live value: -28.07% `Ir` for the cart, -14.52% for the counter, and
  -18.74% heap blocks.
* [`docs/performance-entity-query-view.md`](performance-entity-query-view.md)
  — each replayed entity op serialized the state into the query view and
  dropped the old view. No query reads a view before the loop waits. That
  was 31.18% of the cart replay at N=800. The loop now publishes it when it
  waits or ends: -30.85% `Ir` for the cart, -22.88% heap blocks.
* [`docs/performance-entity-snapshot-recorded-decode.md`](performance-entity-snapshot-recorded-decode.md)
  — each replayed entity op deep-copied its recorded snapshot out of the
  matcher, decoded the copy and freed it. The copy was 24.70% of the cart
  replay at N=800. The decode now reads the recorded value in place:
  -32.28% `Ir` for the cart, -10.89% for the counter, -21.44% heap blocks.
* [`docs/performance-entity-replayed-checkpoint.md`](performance-entity-replayed-checkpoint.md)
  — a replay serialized the whole entity history to compute a checkpoint
  decision that it then read from the history. That was 25.68% of a cart
  query at N=800 and 39.57% of a counter query. Only a live decision counts
  the bytes now, and it builds no text: -25.74% `Ir` for the cart query,
  -39.54% for the counter query, -6.25% for a live cart decision.
* [`docs/performance-entity-history-bytes.md`](performance-entity-history-bytes.md)
  — a keyed entity on `SqliteRuntime`, one drive per op. Each cycle
  serialized the whole history to count its bytes: 53.13% of all `Ir` at
  N=400. A lent matcher now keeps its count, so a resident cycle counts only
  the new events: -26.33% `Ir` at N=400, -15.78% heap bytes at N=200.
* [`docs/performance-entity-cold-cycle-bytes.md`](performance-entity-cold-cycle-bytes.md)
  — the same workload. The cold cycle after a declined resident counted
  the whole history again: 36.23% of all `Ir` at N=400. The cold cycle now
  takes the count of the declined resident: -34.23% `Ir` at N=400, -18.76%
  heap bytes at N=200.
* [`docs/performance-resident-fan-out.md`](performance-resident-fan-out.md)
  — a fan-out of N activities on `SqliteRuntime`. The resident resume runs
  one step per result and parks every sibling again, so it is quadratic:
  2.28x the cold replay at N=800. Two lists of waits grew one push at a
  time: 59.3% of the heap bytes at N=400. They are now sized once: -30.69%
  heap bytes at N=400, -7.35% `Ir` at N=800. Issue #3166 tracks the rest.
* [`docs/performance-dag-drive.md`](performance-dag-drive.md)
  — a `#[dag]` run from its trigger to its end, on `SqliteRuntime`. The
  walker copied the input of each node before it matched the node, and a
  replayed node dropped the copy unread: 45.9% of the heap blocks of a cold
  24-layer graph. Only a dispatch builds the input now: -24.39% `Ir` and
  -42.42% heap blocks for that graph.
* [`docs/performance-stored-dag-drive.md`](performance-stored-dag-drive.md)
  — a stored DAG from its store row to its end, on `SqliteRuntime`. Each
  `when` check copied every upstream output up to three times: 32.17% of all
  `Ir` of a cold run with 80 list-then-act pairs. It now copies only an
  output that the text names, and once: -14.08% `Ir` for that run.
* [`docs/performance-stored-dag-cache.md`](performance-stored-dag-cache.md)
  — the same run. Each cold decision parsed, hashed and built the pinned
  document again: 43% of all `Ir` with 80 list-then-act pairs. A bounded
  cache now keeps the built DAG: -41.52% `Ir` for that run.
* [`docs/performance-race-settle.md`](performance-race-settle.md)
  — a run that waits for a signal or a child with a deadline, `N` times, on
  `SqliteRuntime`. Each settled race read the history to its end, so a
  replay was quadratic: 52.16% of all `Ir` of the signal inbox at N=400.
  An index by timer id and signal name answers it now: -50.91% `Ir` for the
  inbox, -30.38% for the child runs, -18.80% for a poller.
* [`docs/performance-race-timer-teardown.md`](performance-race-timer-teardown.md)
  — the same runs, and the deadline timers of their past races. Each decision
  deleted each of them again, one statement per race: 16.34% of all `Ir` of
  the signal inbox at N=400, and one round trip per race on Postgres.
  One statement per decision answers it now: -15.32% `Ir` for the inbox,
  and 465 to 30 deletes for 30 races on Postgres.
* [`docs/performance-sqlite-event-append.md`](performance-sqlite-event-append.md)
  — the insert triggers of an event append on `SqliteRuntime`.
  Three type tests each built a temporary B-tree on each append, and four
  each parsed the event: 38.04% of all `Ir` of the short runs was the insert.
  A test of the start of the text answers it now: -23.61% `Ir` and
  -68.34% heap bytes for one short run.
* [`docs/performance-sqlite-step-temp-tables.md`](performance-sqlite-step-temp-tables.md)
  — the claim, the first cycle and the close of a run on `SqliteRuntime`.
  Three statements each fill a temporary B-tree that they do not need:
  33.28% of all heap bytes of the short runs. None of them fills one now:
  -34.12% heap bytes and -3.19% `Ir` for one short run.
* [`docs/performance-sqlite-cron-fleet.md`](performance-sqlite-cron-fleet.md)
  — cron jobs on `SqliteRuntime` beside runs that wait for a signal. Each
  drive pass replayed the whole history of each waiting run: 17% to 44% of all
  `Ir`, and up to 73% of all heap blocks. Such a run now stays in memory:
  -35.99% `Ir` and -72.70% blocks with 20 runs of 24 steps.
* [`docs/performance-child-fan-out-drive.md`](performance-child-fan-out-drive.md)
  — a parent that starts N child runs and joins them, on `SqliteRuntime`.
  Each parent cycle checked each open child again, and wrote nothing: up to
  34% of all `Ir` at N=800. One pass over the history and one state read
  answer it now: -31.22% `Ir` at N=800, -23.41% at N=400.
* [`docs/performance-agent-model-turn.md`](performance-agent-model-turn.md)
  — `AgentHarness::model_turn`, the activity side of one agent model turn
  (issues #1973, #2264); baseline only. The delta form re-hashes the whole
  prefix on every turn (`harness.rs:433`), so a run of T turns costs O(T²):
  82.9% of all `Ir` at T=200, and 21x the full-form body. Ideas with upper
  bounds, none implemented.
* [`docs/performance-agent-sqlite-drive.md`](performance-agent-sqlite-drive.md)
  — a live agent run on `SqliteRuntime`, end to end. A chat session of N
  messages is cubic, because each decision replays each earlier message. The
  prefix check of each replayed message hashed the whole window. `chain` was
  45.97% of all `Ir` at N=50. It now compares with the last window in memory:
  -41.54% `Ir` at N=50.
* [`docs/performance-transcript-hex.md`](performance-transcript-hex.md)
  — `transcript::hex`, the digest hex of each message in an agent model turn.
  It formatted each byte with `write!`: 13.57% of all `Ir` in the `delta`
  shape at T=200. A digit table cuts the `delta` total by 12.37% and the
  `cache` total by 7.70%, with the same allocations.
* [`docs/performance-agent-window-move.md`](performance-agent-window-move.md)
  — `AgentHarness::window` for a turn with no prefix: it cloned the whole
  window, then dropped the original. A move cuts the `full` model turn body by
  72.21% and its allocations by 48.54% at T=200.
* [`docs/performance-anthropic-turn-key.md`](performance-anthropic-turn-key.md)
  — the turn keys of `ClaudeModel` in a tool loop with thinking blocks. Each
  request hashes the whole context again for each earlier turn, so a loop of
  T turns is O(T³). `turn_key` was 95.71% of all `Ir` at T=100. One running
  hash per request makes the loop quadratic: -91.16% `Ir` at T=100, -95.45%
  at T=200, with the same keys.
* [`docs/performance-anthropic-answer-key.md`](performance-anthropic-answer-key.md)
  — the key of the raw turn of each `ClaudeModel` answer. `finish` rebuilt
  and re-hashed the whole context that the body had just hashed: `replayable`
  was 25.10% of all `Ir` at T=100. The body now returns its running hash:
  -33.69% `Ir` at T=100, -34.05% at T=200, with the same keys.
* [`docs/performance-anthropic-body-copy.md`](performance-anthropic-body-copy.md)
  — the copies in the request body of `ClaudeModel`. `json!` serialized a
  deep copy of each owned `Value` it took: 14.94% of all `Ir` at T=100. The
  body now moves each tree in: -23.68% `Ir` and -57.27% allocations at T=100,
  with the same JSON text.
* [`docs/performance-agent-loop-replay.md`](performance-agent-loop-replay.md)
  — the replay of a recorded `agent_loop` run, the workflow side of the
  agent loop (issue #1973). The replay is quadratic in the tool rounds. Each
  round serializes the whole request twice and clones the transcript twice.
  The two serializations are 55.5% of the replay at N=100. Baseline only.
* [`docs/performance-agent-request-measure.md`](performance-agent-request-measure.md)
  — the size check of each agent request. Each tool round encoded the whole
  transcript two times to count its bytes: 55.43% of an `agent_loop` replay at
  N=100. The run now keeps the size of each message: -69.00% `Ir` at N=100 and
  -78.34% at N=400.
* [`docs/performance-agent-window-share.md`](performance-agent-window-share.md)
  — the window copy of each agent delta turn. Each turn cloned the whole
  window, sent only its new messages, and dropped the clone of the turn
  before: 36.72% of an `agent_loop` replay at N=100, 65.52% at N=400.
  A delta turn now copies the new messages only: -52.47% replay `Ir` at N=100
  and -81.98% at N=400.
* [`docs/performance-durable-agent-replay.md`](performance-durable-agent-replay.md)
  — the replay of a durable `agent` run, one op per user message (issue
  #2263), measured with a fixed hash seed. Past the 200-message window an op
  costs about 18.0M instructions, so the replay is linear in the ops until
  the entity checkpoint continues the run near op 288. The transcript digest
  is 34.4% of the replay at 200 ops, and the entity snapshot work 27.0%.
  Baseline only.
* [`docs/performance-agent-recall.md`](performance-agent-recall.md)
  — the long-horizon recall eval of a durable `agent` (issue #2455). It
  scores what each memory config keeps across ops: the window only,
  progress notes, store memory and episodes. The scripted CI check scores
  0.17, 1.00, 0.17 and 1.00, with notes and episodes at 1.00 by
  construction. Real-model runs go on that page.
* [`docs/performance-analyzer-large-payload.md`](performance-analyzer-large-payload.md)
  — `LargePayloadRule` in `HistoryAnalyzer::analyze`. It counts payload bytes
  without building the JSON text. Instructions fall from 1.32G to 298M, and
  allocated bytes fall 97.6%.
* [`docs/performance-debug-diff-redaction-probe.md`](performance-debug-diff-redaction-probe.md)
  — `debugger::is_redacted_export`, the first step of `harvest debug diff`.
  It reads one top-level key without building a `Value` tree. The probe
  cost 29% of the pipeline before the change.
* [`docs/performance-signals-exec-index.md`](performance-signals-exec-index.md)
  — the statements that read every signal of one execution, consumed rows
  included (issue #2367). Before the index, a retry, a PII erasure, a shard
  rebalance and each execution delete read the whole signals table. A plain
  index on `workflow_exec_id` drops the execution delete from 4,150 to 149
  buffers. The pending reads send `NOT consumed` as a literal, so a generic
  plan keeps the partial index.
* [`docs/performance-dead-letter-indexes.md`](performance-dead-letter-indexes.md)
  — the DLQ list, the callback redrive delete, each queue filter and the
  newest-age probe of the status summary (issue #2401). Before the indexes,
  each one read the whole of `harvest_dead_letters`. On 100,000 rows, a list
  page drops from 5,959 to 5 buffers, and each callback redrive delete from
  5,884 to 5. Each dead-letter insert costs about 8 more buffers. A filter
  that no index serves can now walk the `failed_at` index, which costs more
  on a shuffled heap.
* [`docs/performance-timer-pending-exec-lookup.md`](performance-timer-pending-exec-lookup.md)
  — before issue #2643, each open-timer lookup of a decision read every fired
  timer of its run. `idx_harvest_timers_exec` now holds
  `(workflow_exec_id, fired)` (timer-lookup buffers -47%, -66% and -78% for
  runs of 250, 1,000 and 2,000 timers, `pg_stat_statements`).
* [`docs/performance-hot-path-statement-cache.md`](performance-hot-path-statement-cache.md)
  — an audit of the whole hot path (issue #2651). Diesel sent most hot
  statements unnamed, so Postgres planned more than it executed: 22.2 s of
  planning against 18.6 s of execution in one `throughput` run.
  `cached_stmt` keeps them prepared (`throughput` 47.8 to 82.0 workflows/s,
  the median of six alternating pairs, `pg_stat_statements` and `perf`).
* [`docs/performance-hot-path-round-trips.md`](performance-hot-path-round-trips.md)
  — the round trips that the audit left (issue #2654). The claim rechecks
  and the wake-ingest reads go in pipelines, the notify sender reads and
  sends in one statement, and the low-risk poll-tick scanners stay
  prepared (`throughput` 71.8 to 78.5 workflows/s, the median of six
  alternating pairs, `pg_stat_statements`).
* [`docs/performance-eager-activity-start.md`](performance-eager-activity-start.md)
  — a claim and a start transaction moved each new activity from a worker to
  itself. The decision now writes the row as started (`throughput` 213.0 to
  272.4 workflows/s, the median of six alternating pairs; 27% fewer
  transactions, `pg_stat_statements`).
* [`docs/performance-decision-round-trips.md`](performance-decision-round-trips.md)
  — each statement of a task transaction waited for the reply of the one
  before. The reads now go out with `BEGIN`, and the writes share one
  pipeline (round trips of a terminal decision 16 to 3, an activity
  completion 9 to 3, an activity start 7 to 3, a scheduling decision 6 to 3,
  statement log behind a delay proxy).
* [`docs/performance-workflow-start-round-trips.md`](performance-workflow-start-round-trips.md)
  — each statement of a workflow start waited for the reply of the one
  before, and the server planned the start insert each time. A start of a free
  key now sends its three inserts at once (round trips 8 to 3, and 10 to 3
  with the admission gate, statement log behind a delay proxy).
* [`docs/performance-worker-task-stats-prune.md`](performance-worker-task-stats-prune.md)
  — each worker heartbeat ran `prune_worker_task_stats` as a sequential scan
  that parsed every cohort key. The prune now states the retention bound that
  `harvest_worker_task_stats_updated_at_idx` serves (prune buffers -97.5%,
  -98.3% and -98.2% for live fleets of 500, 2,000 and 8,000 workers,
  `pg_stat_statements`).
* [`docs/performance-scheduler-registration-pass.md`](performance-scheduler-registration-pass.md)
  — each scheduler tick read the stored row of each registered workflow
  schedule twice, also on a converged shard. The pass now reads them with one
  statement (statements per idle tick 110, 410 and 1,610 to 11 for 50, 200
  and 800 schedules, buffers -92.3% to -98.4%, `pg_stat_statements`).
* [`docs/performance-redundant-index-drop.md`](performance-redundant-index-drop.md)
  — an audit of the 73 indexes of the three hot tables (issue #2684). Five
  indexes of `harvest_events` and `harvest_workflow_executions` duplicated
  or never served a query. Dropping them cuts WAL per run by 4.1% and an
  event insert by 7.1%. Throughput does not move.
* [`docs/performance-redundant-prefix-indexes.md`](performance-redundant-prefix-indexes.md)
  — a catalog audit of all 75 tables (issue #2795) found four indexes that
  a longer index on the same table covers. Dropping them cuts the WAL of a
  payload ref insert by 40.5%, and of a completion delivery insert or
  outcome update by 23%. No reader gets more expensive.
* [`docs/performance-retention-pass-statement-cache.md`](performance-retention-pass-statement-cache.md)
  — the retention candidate loop planned five statements per candidate.
  `cached_stmt` keeps them prepared (`pg_stat_statements`, `retention_reclaim_bench`).
* [`docs/performance-claim-release-guard.md`](performance-claim-release-guard.md)
  — a by-id or by-execution task row statement could leave its key index
  for a partial index that matched its `state` or `worker_id` guard (issue
  #2713). A `CASE` guard keeps each one on its key index. On a 1M-row
  fixture, a recheck reads 24 → 6 buffers at 20 rows per worker, and
  201 → 6 after an idle analyze. A wake re-pend reads 1,411 → 4 after an
  idle analyze. A workflow task index keeps a wake at 4 buffers for a run
  with 50,000 rows.
* [`docs/performance-claim-by-id-guard.md`](performance-claim-by-id-guard.md)
  — after an idle analyze, the by-id claim and the owner take read a
  live-row partial index instead of a full index (issue #2751). A `CASE`
  guard on their state test fixes the plan. On a 1M-row fixture, the by-id
  claim reads 622 → 26 buffers, and the owner take 3,610 → 33.
* [`docs/performance-consolidation-last-pass.md`](performance-consolidation-last-pass.md)
  — each firing of the consolidation dispatcher read the last pass of each
  due agent through the GIN index on `search_attrs`, so it fetched every pass
  the agent ever had (issue #2540). An index on the agent, a running pass and
  the start lets the read stop at the first row. Firing buffers fall 45.7%,
  73.2% and 89.7% at 7, 30 and 90 days of history.
* [`docs/performance-mesh-spend-window.md`](performance-mesh-spend-window.md)
  — the mesh budget read fetched every run the mesh ever had through the GIN
  index on `search_attrs` (issue #2841). A partial index on the mesh and the
  run end, with statistics on both expressions, bounds it to the runs that can
  hold a row in the window. The daily read takes 3,775 → 1,093, 15,849 →
  1,102 and 45,122 → 1,111 buffers at 7, 30 and 90 days of history.
* [`docs/performance-llm-spend-tenant-window.md`](performance-llm-spend-tenant-window.md)
  — the tenant LLM spend read took every ledger row of each in-window run
  from the heap, then dropped the rows outside the window (issue #1997). A
  covering index on `(workflow_exec_id, recorded_at)` makes the window a key
  range. On a 6.26M-row ledger, a read of a large tenant takes 34,833 →
  16,915 buffers with a cold visibility map, and 3,024 after a vacuum.
* [`docs/performance-mutex-waiter-holder-scan.md`](performance-mutex-waiter-holder-scan.md)
  — the mutex terminal sweep found the waits of a run with a seq scan of
  `harvest_mutex_waiters`, because no index leads with `waiter_exec_id`. Each
  workflow end paid it. An index on `waiter_exec_id` makes it one probe. At
  100,000 waiter rows, the read takes 1,872 → 6 buffers, and the workload
  takes 55.7% fewer buffers.
* [`docs/performance-event-batch-fire-scan.md`](performance-event-batch-fire-scan.md)
  — the unsharded event-batch scanner fires one due batch per transaction.
  Its read had no index in `fire_at` order, so each fire read and sorted every
  due row. An index on `fire_at` makes it one probe. At 100,000 open batches,
  the read takes 1,628 → 11 buffers per fire, and the workload takes 94.7%
  fewer buffers.
* [`docs/performance-start-throttle-due-scan.md`](performance-start-throttle-due-scan.md)
  — the start-throttle scanner filtered every deferred start on the tokens of
  its bucket, so each tick read the whole backlog (issue #2835). The read now
  starts at the ready buckets. At 100,000 deferred starts, a tick that fires
  nothing takes 7,049 → 10 buffers.
* [`docs/performance-shape-census.md`](performance-shape-census.md)
  — `ShapeCensus::judge` read the dominant shape through a call that copied
  and sorted the path of every shape. It now reads the first path only. The
  workload takes 45.8% fewer instructions and 87% fewer allocations.
