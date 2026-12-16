# Pre-deploy analyses

Harvest ships a set of pure analyses that answer capacity questions before
a deploy. Each one reads a definition or a policy and returns a report. None
of them sends SQL, writes an event or needs a migration. So you can call them
from a unit test, a CI check or a build script.

| Question | Module | Entry point |
|---|---|---|
| How long can each DAG task slip? | `dag_slack` | `DagSlackAnalyzer::analyze` |
| Which DAG task should get faster first? | `dag_leverage` | `DagLeverage::rank` |
| What is the cheapest way to meet a DAG deadline? | `dag_crash` | `DagCrashPlanner::plan` |
| How many worker slots does one DAG run need? | `dag_concurrency` | `profile`, `peak_bounds` |
| How long does a DAG run take on a fixed slot count? | `dag_slot_schedule` | `DagSlotScheduler` |
| How long can a DAG run take when every task retries? | `dag_retry_envelope` | `DagRetryEnvelope::analyze` |
| Which configured attempts can a deadline let run? | `retry_envelope` | `analyze`, `analyze_defaults` |
| How much load does an outage add to a dependency? | `retry_storm` | `simulate` |
| How long an outage can one retrying call survive? | `retry_ride_through` | `profile` |
| How late does a throttled burst of starts run? | `throttle_forecast` | `forecast`, `forecast_schedules`, `steady_state` |
| Which run shapes are usual, and which are rare? | `shape_census` | `ShapeCensus` |
| Which schedules fire at the same moment? | `schedule_herd` | `forecast`, `forecast_shifted` |
| What would a breaker, debounce, limit, shed or cost policy do to a recorded trace? | `autumn_harvest_cli::*_tape` | `replay`, `sweep` |

Each module is public in the `autumn_harvest` crate and needs no cargo
feature. The policy tapes are in the `autumn_harvest_cli` crate. See
[Policy tapes](#policy-tapes). The schedule herd forecast also has a management route and a CLI
command. See [Schedule herds](#schedule-herds-schedule_herd).

## DAG analyses

The DAG analyses build on the critical path. `CriticalPathAnalyzer` in
`critical_path.rs` finds one longest path through a `DagDefinition`. See
[`performance-critical-path.md`](performance-critical-path.md) for its cost.
The modules below answer the next questions.

Each DAG analysis takes a `DagDefinition`. Build one with `DagBuilder`. A
`#[dag]` function exposes its builder function in `DagInfo::builder`.

### Task durations

`DagSlackAnalyzer` and `DagRetryEnvelope` pick the duration of each task in
this order:

1. the `start_to_close` of the task, from `.start_to_close(..)`;
2. a duration that you set with `mock_duration(name, duration)`;
3. the default duration, one second unless you call `with_default_duration`.

So a task with a timeout uses its timeout, not your mock. The name is the
activity name of the task. `CriticalPathAnalyzer` uses the same order.

### Slack (`dag_slack`)

`DagSlackAnalyzer` runs the critical path method. A forward pass finds the
earliest start of each task. A backward pass finds the latest start that
still meets the run time. The difference is the slack: how long the task can
slip before it delays the run.

- `DagSlackAnalyzer::new(dag)`, then `mock_duration` and
  `with_default_duration`, then `analyze()`.
- `DagSlackReport` holds `makespan` and one `TaskSlack` per task, in
  topological index order.
- `TaskSlack` holds `index`, `name`, `duration`, `earliest_start`,
  `earliest_finish`, `latest_start`, `latest_finish` and `slack`.
  `is_critical()` is `true` when the slack is zero.
- `DagSlackReport::critical_indices()` lists every zero-slack task in
  ascending order. Unlike `CriticalPathAnalyzer`, it reports all tied paths.
- `DagSlackReport::most_flexible()` returns the task with the most slack.
  It is the cheapest task to move to slower or cheaper capacity.

### Leverage (`dag_leverage`)

Slack says how far a task can slip. Leverage asks the reverse question: how
much faster does the run get when one task gets faster?

- `DagLeverage::new(&dag, &report)` takes the DAG and its slack report. It
  panics when the two hold a different number of tasks.
- `rank()` returns one `TaskLeverage` per task. Each one holds
  `makespan_if_free` and `saved`: the run time when the task takes no time,
  and the time that this saves. The largest saving comes first. Equal
  savings keep index order.
- `makespan_with(index, duration)` returns the run time for any other
  duration of one task. It returns `None` for an index out of range.

A task off the critical path saves nothing. A critical task saves up to the
gap to the next longest path.

### Crash plan (`dag_crash`)

A crash plan answers the cheapest way to make a run meet a deadline. It
uses greedy project crashing.

- `DagCrashPlanner::new(&dag, &report)` takes the DAG and its slack report.
  It panics on a task count mismatch, as `DagLeverage` does.
- `crashable(name, floor, cost_per_second)` lets an activity shrink to
  `floor`. Each second it gives up costs `cost_per_second`, in your own
  units. A task with no option keeps its duration.
- `plan(target)` returns a `CrashPlan`. Each step cuts the task that buys
  one second of run time at the lowest price. Equal prices keep index order.
  The plan buys only the useful part of a cut, so it never pays for extra
  slack.

`CrashPlan` holds `target`, `baseline`, `achieved`, `total_cost`, the new
`durations` and the `steps`. Each `CrashStep` holds `index`, `name`,
`shortened_by`, `cost` and `makespan_after`. A step cost rounds up to a
whole unit.

`meets_target()` is `false` when no single cut helps. Two tied parallel paths
cause this: a cut on one path leaves the other path as long as before. The
planner then stops. It does not cut two tasks together.

### Worker demand (`dag_concurrency`)

`dag_concurrency` turns a slack report into a step function of running
tasks. It answers how many worker slots a run needs to meet its makespan.

- `profile(&report, Schedule::Earliest)` starts every task at its earliest
  start. `Schedule::Latest` starts every task at its latest start.
  `Schedule` here is `dag_concurrency::Schedule`, not the cron type.
- `ConcurrencyProfile` holds `segments`. Each `Segment` holds `start`, `end`
  and `running`. Idle spans are omitted.
- `peak()` gives the most tasks that run at once. `peak_at()` gives the
  start of the first span that reaches the peak. `task_time()` gives the
  total task time, which is the same for both schedules.
- `peak_bounds(&report)` returns `(lower, upper)`: the smaller and the
  larger peak of the two schedules. The gap shows how much slack can level
  the load.

Back-to-back tasks do not count as concurrent. A task with zero duration
adds no demand. The two schedules are bounds only. A run with fewer than
`lower` slots can still meet its makespan when slack levels the load, but
these two schedules do not prove it.

### Slot-bounded schedule (`dag_slot_schedule`)

`DagSlotScheduler` runs list scheduling on a fixed number of worker slots.
A free slot takes the ready task with the earliest latest start.

- `schedule(slots)` returns a `SlotSchedule` with the run time, the delay
  against unlimited slots, and one `SlotPlacement` per task.
- `min_slots(target)` returns the schedule with the fewest slots that
  finishes by `target`. It returns `None` when `target` is shorter than the
  critical path.

List scheduling is not monotone in the slot count, so `min_slots` scans
slot counts in order. It starts at `ceil(work / target)`, because fewer
slots cannot hold the total task time in time. See
[`performance-dag-slot-min-slots.md`](performance-dag-slot-min-slots.md).

### Retry envelope of a DAG (`dag_retry_envelope`)

The critical path assumes that every task succeeds at its first attempt.
`DagRetryEnvelope` asks how long the run takes when every task uses all of
its retries.

- `DagRetryEnvelope::new(dag)`, then `mock_duration`,
  `with_default_duration` and `with_fallback_policy`, then `analyze()`.
- The duration of a task bounds one attempt. Each task then gets the worst
  case of [`retry_envelope`](#retry-envelope-retry_envelope): every attempt
  runs to its bound, and jitter picks the longest backoff.
- `with_fallback_policy(policy)` sets the retry policy of each task that sets
  none. Pass the registered default policy of your worker. With no fallback,
  a task without `.retry(..)` runs once.
- A DAG task sets no `schedule_to_close`, so no deadline cuts the retries
  short.

`DagRetryEnvelopeReport` holds:

| Field or method | Meaning |
|---|---|
| `nominal_makespan`, `nominal_path` | The run time and one critical path when each task succeeds at once. |
| `worst_case_makespan`, `worst_case_path` | The same when each task uses all of its retries. |
| `tasks` | One `TaskRetryEnvelope` per task: `attempt_bound`, `attempts`, `worst_case` and `inflation()`. |
| `inflation()` | The time that retries can add to the whole run. |
| `path_shifts()` | `true` when retries move the critical path to other tasks. |
| `unbounded_indices()` | The tasks with no worst-case bound. |

A short task with a long retry budget can overtake a long task with no
retries. `path_shifts()` shows that case. A tie between two paths goes to
the lower index, so each path is deterministic.

A policy with more than `retry_envelope::MAX_LISTED_ATTEMPTS` (10,000)
attempts has no bound. That task then has `worst_case = None`. The
`worst_case_makespan` is `None` and the `worst_case_path` is empty.

The analysis calls `retry_envelope::worst_case_without_deadline`, so it
builds no attempt list per task. See
[`performance-dag-retry-envelope.md`](performance-dag-retry-envelope.md).

### Example

The diamond below runs `a`, then `b` and `c` in parallel, then `d`.

```rust
use std::time::Duration;
use autumn_harvest::dag::DagBuilder;
use autumn_harvest::dag_concurrency::peak_bounds;
use autumn_harvest::dag_crash::DagCrashPlanner;
use autumn_harvest::dag_leverage::DagLeverage;
use autumn_harvest::dag_retry_envelope::DagRetryEnvelope;
use autumn_harvest::dag_slack::DagSlackAnalyzer;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};

fn a() {}
fn b() {}
fn c() {}
fn d() {}

let secs = Duration::from_secs;
let mut builder = DagBuilder::new();
let ta = builder.activity(a);
let tb = builder.activity(b).upstream(&ta);
let tc = builder
    .activity(c)
    .upstream(&ta)
    .retry(RetryPolicy::fixed(4, secs(1)).with_jitter(JitterPolicy::None));
let _td = builder.activity(d).upstream(&tb).upstream(&tc);
let dag = builder.build().unwrap();

let report = DagSlackAnalyzer::new(dag.clone())
    .mock_duration("a", secs(2))
    .mock_duration("b", secs(10))
    .mock_duration("c", secs(3))
    .mock_duration("d", secs(1))
    .analyze();
assert_eq!(report.makespan, secs(13));
assert_eq!(report.critical_indices(), vec![0, 1, 3]);
assert_eq!(report.tasks[2].slack, secs(7));

// Making `b` free saves 7 s. Then the path through `c` sets the run time.
let ranking = DagLeverage::new(&dag, &report).rank();
assert_eq!((ranking[0].name.as_str(), ranking[0].saved), ("b", secs(7)));

// Cut `b` to meet an 8 s deadline, at 5 units per second.
let plan = DagCrashPlanner::new(&dag, &report)
    .crashable("b", secs(1), 5)
    .plan(secs(8));
assert!(plan.meets_target());
assert_eq!(plan.total_cost, 25);

// `b` and `c` overlap in both schedules.
assert_eq!(peak_bounds(&report), (2, 2));

// With all four attempts, `c` takes 3 + 3 * (1 + 3) = 15 s and overtakes `b`.
let envelope = DagRetryEnvelope::new(dag)
    .mock_duration("a", secs(2))
    .mock_duration("b", secs(10))
    .mock_duration("c", secs(3))
    .mock_duration("d", secs(1))
    .analyze();
assert_eq!(envelope.worst_case_makespan, Some(secs(18)));
assert!(envelope.path_shifts());
```

## Retry analyses

### Retry envelope (`retry_envelope`)

A `RetryPolicy` promises `max_attempts` attempts. A `schedule_to_close`
deadline bounds all attempts and backoffs together. The two settings live in
different places, so a policy can promise attempts that the deadline never
lets run. `retry_envelope::analyze` finds them.

- `analyze(&policy, start_to_close, schedule_to_close)` takes the two
  timeouts as `Option<Duration>`. Pass `None` for a timeout that the
  activity does not set.
- `analyze_defaults(&defaults)` reads an `ActivityDefaults` value. It
  returns `None` when the value sets no retry policy. `ActivityDefaults::of`
  builds the code values of an `ActivityInfo`.
- `worst_case_without_deadline(&policy, start_to_close)` returns the
  configured attempts and the worst-case total, with no attempt list.

`RetryEnvelope` lists one `AttemptWindow` per attempt that can start before
the deadline. Each window holds `attempt` (1-based), `min_backoff`,
`max_backoff`, `earliest_start`, `latest_start` and `latest_finish`. Offsets
count from the schedule time.

| Method | Meaning |
|---|---|
| `possible_attempts()` | The attempts that can start before the deadline. |
| `unreachable_attempts()` | The configured attempts that can never start. Above zero, the deadline cuts the policy short. |
| `guaranteed_attempts()` | The attempts whose latest finish is at or before the deadline, so each one gets a full `start_to_close` window. |
| `worst_case_total()` | The latest finish of the last attempt, capped at the deadline. `None` when neither timeout bounds it. |

The earliest start assumes that each attempt fails at once and that jitter
picks the shortest delay. The latest start assumes that each attempt runs
to its `start_to_close` bound and that jitter picks the longest delay. Both
bounds hold for every jitter seed, so the report needs no sampling.

`retry_delay_bounds(&policy, retry)` gives the jitter range of one retry.
`retry` is 1-based, as in `RetryPolicy::next_delay_with_seed`. A test proves
that every seeded delay falls inside the range. See
[`retry-jitter.md`](retry-jitter.md) for the jitter modes.

`saturates_at` names the first attempt whose base backoff reaches
`max_interval`. Later attempts gain nothing from the backoff coefficient.

Limits:

- The analysis covers the delays of the policy only. An
  `ActivityFailure::with_retry_after` hint replaces the policy delay, so the
  bounds do not apply to it.
- The list stops at `MAX_LISTED_ATTEMPTS` (10,000) attempts. `truncated` is
  then `true`, `unreachable_attempts()` is 0 and `worst_case_total()` is the
  deadline.

```rust
use std::time::Duration;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::retry_envelope::analyze;

let secs = Duration::from_secs;
// Backoffs of 1, 2, 4 and 8 s, 5 s per attempt, 20 s in total.
let policy = RetryPolicy::exponential(6, secs(1)).with_jitter(JitterPolicy::None);
let envelope = analyze(&policy, Some(secs(5)), Some(secs(20)));
assert_eq!(envelope.possible_attempts(), 5);
assert_eq!(envelope.unreachable_attempts(), 1);
assert_eq!(envelope.guaranteed_attempts(), 3);
assert_eq!(envelope.worst_case_total(), Some(secs(20)));
```

### Retry storm (`retry_storm`)

A `RetryPolicy` bounds the retries of one call. It does not bound the
retries of many calls together. `retry_storm::simulate` tells how much load
an outage adds to a dependency, and when that load lands.

`simulate(&policy, budget, &scenario)` replays a steady stream of calls
through one outage. `StormScenario` holds:

| Field | Meaning |
|---|---|
| `arrivals_per_sec` | First attempts each second. |
| `traffic` | Calls arrive over `[0, traffic)`. |
| `outage_start`, `outage_end` | An attempt that starts in `[outage_start, outage_end)` fails. Any other attempt succeeds. |
| `bucket` | The width of one report bucket. |
| `horizon` | The simulation stops here. Later work counts as pending. |

`StormReport` holds one `StormBucket` per bucket, with `first_attempts`,
`retries` and `failures`. It also holds `calls`, `retries`, `succeeded`,
`exhausted`, `deferrals`, `pending_at_horizon` and `last_attempt`.

| Method | Meaning |
|---|---|
| `peak()` | The bucket with the most attempts. A tie goes to the earliest bucket. |
| `peak_ratio()` | The peak bucket against the load with no outage. 3.0 means three times the normal load. |
| `amplification()` | Attempts per call. 1.0 means that no call retries. |
| `drained_at()` | The last attempt, or `None` when work is still pending at the horizon. |

`exhausted` counts the calls whose last permitted attempt fails.

Each retry delay comes from `RetryPolicy::next_delay_with_seed`, seeded by
the call index. So the forecast shows how much jitter flattens a herd.

Pass a `RetryBudgetPolicy` as `budget` to model the retry budget. It runs
through a real `RetryBudgetRegistry`. One budget covers all calls, as for one
activity type on one worker. A retry that the budget defers waits and keeps
its attempt, as on a worker. `deferrals` counts each deferral, and one retry
can defer often. See decision 11 in
[`architecture.md`](architecture.md#key-design-decisions) for the budget.

Model limits:

- An attempt takes no time. A failure schedules the next attempt at once.
- The model ignores `schedule_to_close`. Use `retry_envelope` for the
  attempts that a deadline cuts.
- A run processes at most `MAX_SIMULATED_EVENTS` (5,000,000) events. A larger
  scenario returns `StormError::TooManyEvents`. A bad rate, a zero bucket or
  an outage that ends before it starts also returns a `StormError`.

Each run is deterministic. The overflow deferral of the budget draws from a
seed, not from `rand`. The module reads the clock once, as the base instant
of the budget, and no result depends on that instant.

```rust
use std::time::Duration;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::retry_storm::{StormScenario, simulate};

let policy = RetryPolicy::fixed(5, Duration::from_secs(1)).with_jitter(JitterPolicy::None);
let scenario = StormScenario {
    arrivals_per_sec: 100.0,
    traffic: Duration::from_secs(20),
    outage_start: Duration::ZERO,
    outage_end: Duration::from_secs(10),
    bucket: Duration::from_secs(1),
    horizon: Duration::from_secs(600),
};
let report = simulate(&policy, None, &scenario).unwrap();
// Five attempts for each call: the outage sends five times the load.
assert_eq!(report.peak_ratio(), 5.0);
```

The alert `harvest_activity_retry_storm` watches the live retry rate. See
[its runbook](runbooks/harvest-alerts.md#harvest_activity_retry_storm).

### Outage ride-through (`retry_ride_through`)

`retry_storm` asks how much load an outage adds over many calls.
`retry_envelope` asks which attempts a deadline lets start.
`retry_ride_through` joins the two questions for one call. It asks whether
the call still succeeds when its dependency is down for a given time.

`profile(&policy, failure_cost, schedule_to_close)` builds a
`RideThroughProfile`. `failure_cost` is the time that one failed attempt
takes. Use zero for a refused connection, and `start_to_close` for a hang.
Pass `None` for `schedule_to_close` when the activity sets no deadline.

The model:

- The outage starts at the schedule time and lasts `outage`.
- An attempt fails when it starts inside the outage. Any other attempt
  succeeds.
- An attempt after the first starts only before `schedule_to_close`, as in
  `retry_envelope`.

Each start time is a window, from the shortest jitter delay to the longest.
So each bound holds for every jitter seed, and the report needs no sampling.

| Method | Meaning |
|---|---|
| `recovery(outage)` | The outcome of one call through an outage of that length. |
| `guaranteed_ride_through()` | The longest outage that every jitter seed survives. Zero when no retry is sure to start before the deadline. |
| `worst_recovery_lag()` | The longest time that a healed dependency can wait for the next try, over the outages that every seed survives. |

`recovery` returns one of four values:

| `Recovery` | Meaning |
|---|---|
| `Guaranteed { earliest, latest }` | Every jitter seed gives a healthy attempt before the deadline. |
| `Possible { earliest }` | Some seeds give a healthy attempt. Others use up the attempts or reach the deadline first. |
| `Exhausted` | No seed gives a healthy attempt. The call fails. |
| `BeyondHorizon` | The outage outlasts the listed attempts, but the policy has more. The list stops at `MAX_LISTED_ATTEMPTS`. |

```rust
use std::time::Duration;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::retry_ride_through::{Recovery, profile};

let policy = RetryPolicy::fixed(4, Duration::from_secs(10)).with_jitter(JitterPolicy::None);
let ride = profile(&policy, Duration::ZERO, Some(Duration::from_secs(60)));
// The fourth attempt starts at 30 s, so a 30 s outage is always survived.
assert_eq!(ride.guaranteed_ride_through(), Duration::from_secs(30));
// A 31 s outage outlasts every attempt.
assert_eq!(ride.recovery(Duration::from_secs(31)), Recovery::Exhausted);
```

The `ActivityFailure::with_retry_after` limit of the retry envelope applies
here too.

## Throttle forecast (`throttle_forecast`)

A `ThrottlePolicy` paces workflow starts with a token bucket. Many schedules
of one workflow type often share one cron expression. They then reach one
bucket at the same instant. `throttle_forecast` tells how late the last
start runs, and whether `schedule_to_start` drops part of the burst.

- `forecast(&policy, &arrivals)` replays a list of `Arrival { at, count }`
  bursts through the bucket. The bursts may come in any order.
- `forecast_schedules(&policy, &schedules, from, until)` walks real cron and
  interval schedules with `SlotWalker`. Slots at one instant form one burst.
  All schedules share one bucket, as the schedules of one unkeyed workflow
  type do. The bucket is full at `from`.
- `steady_state(&policy, fan_out, period)` classifies a burst of `fan_out`
  starts that repeats each `period`. `SteadyState::Keeps { worst_wait }`
  means that the bucket refills before the next burst.
  `SteadyState::FallsBehind { lag_per_period }` means that the backlog grows
  each period.

`ThrottleForecast` holds one `BatchForecast` per burst. Each one holds `at`,
`count`, `admitted`, `dropped`, `first_admit`, `last_admit` and `max_wait`.
The totals are `admitted()`, `dropped()`, `max_wait()` and `drained_at()`.

Limits:

- **The waits are lower bounds.** The real scanner fires on a tick, and it
  fires at most `throttle::THROTTLE_FIRE_PER_KEY_CAP` rows of one key per
  tick. Both only add delay.
- `steady_state` refuses a policy with a `schedule_to_start` deadline, with
  `ForecastError::DeadlineDrops`. A drop bounds the backlog, so the closed
  form does not apply. Call `forecast` with the periodic bursts instead.
- A policy with a rate that is not above zero, or a burst below 1, returns
  `ForecastError::InvalidRate` or `ForecastError::InvalidBurst`.
- `forecast_schedules` reads at most `MAX_FORECAST_SLOTS` (100,000) slots.
  `truncated` is then `true`.
- The forecast models one bucket. A keyed throttle has one bucket per key.

```rust
use std::time::Duration;
use autumn_harvest::throttle::ThrottlePolicy;
use autumn_harvest::throttle_forecast::{SteadyState, steady_state};

// 300 tenants on one hourly cron under a 100/m throttle.
let policy = ThrottlePolicy::from_rate_str("100/m", None, None, None).unwrap();
let state = steady_state(&policy, 300, Duration::from_secs(3600)).unwrap();
// The burst of 100 runs at once. The other 200 drain at 0.6 s each.
assert_eq!(state, SteadyState::Keeps { worst_wait: Duration::from_secs(120) });
```

## Shape census (`shape_census`)

[`history_shape`](architecture.md#module-guide) fingerprints one history by
its ordered event type names. `shape_census` counts many of them. Feed it
the histories of one workflow type. It tells which path is the usual one,
which paths are rare, and how a new run compares.

- `ShapeCensus::new()`, then `observe(&events)` for each history.
  `observe` returns the `shape_fingerprint` of the history.
- `total()` counts the histories. `distinct()` counts the shapes.
- `shapes()` lists every shape, the most common first. `dominant()` returns
  the most common shape.
- `rare_shapes(max_share)` lists the shapes with a share of `max_share` or
  less, the rarest first.
- `judge(&events)` returns a `ShapeVerdict` for a new run. It does not
  change the census.

A `ShapeSummary` holds `fingerprint`, `count`, `share` and `path`. A
`ShapeVerdict` holds `fingerprint`, `seen`, `share` and `divergence`: the
first event index where the run leaves the dominant path. `divergence` is
`None` when the run follows the dominant path, and for an empty census.

The census keys each shape by its full name sequence. A fingerprint
collision therefore does not merge two shapes. A tie on count falls back to
the shape order, so two runs over one corpus give the same report. A payload
change does not move a shape.

```rust
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::shape_census::ShapeCensus;

let done = WorkflowEvent::WorkflowCompleted { output: serde_json::json!(1) };
let mut census = ShapeCensus::new();
census.observe(&[done.clone()]);
census.observe(&[done.clone()]);
census.observe(&[done.clone(), done.clone()]);

assert_eq!(census.dominant().map(|s| s.count), Some(2));
assert_eq!(census.rare_shapes(0.5).len(), 1);
assert_eq!(census.judge(&[done.clone(), done]).divergence, Some(1));
```

## Schedule herds (`schedule_herd`)

Each schedule passes validation alone. So nothing warns when twenty
schedules all say `0 * * * *`. At the top of each hour the scheduler then
starts twenty runs at once, and their activities reach the workers
together. The herd forecast finds these moments.

### The library

- `forecast(&schedules, from, until, bucket, min_herd)` walks each
  `(name, &Schedule)` pair over `[from, until)` with `SlotWalker`. It puts
  each fire into the bucket that starts at a whole multiple of `bucket`
  since the Unix epoch.
- A bucket becomes a `HerdSpot` when it holds at least `min_herd` distinct
  schedules. A `min_herd` of 0 counts as 2. A `bucket` under one second
  counts as one second.
- `forecast_shifted(.., lookback, shift)` calls `shift` for each slot.
  `shift` returns `Fire::Start(time)`, `Fire::Skip` or `Fire::Stop`. Pass
  the jitter offset of each schedule here, and its largest value as
  `lookback`.

`HerdForecast` holds `fires`, `spots`, `unanchored` and `truncated`. The
largest spot comes first, and spots of equal size are in time order.
`peak()` returns the largest spot. `offenders()` ranks each schedule by the
number of spots that include it. A schedule with a high count is the best
one to move to another minute.

Only cron schedules have a fixed phase. An interval schedule counts from the
end of its previous run, and a manual schedule never fires. The library
lists both as `unanchored` and leaves them out of every bucket. A schedule
that reaches `MAX_FIRES_PER_SCHEDULE` (100,000) fires in the window goes in
`truncated`.

```rust
use std::time::Duration;
use autumn_harvest::jiff::Timestamp;
use autumn_harvest::policy::Schedule;
use autumn_harvest::schedule_herd::forecast;

let hourly = Schedule::Cron("0 * * * *".to_string());
let offset = Schedule::Cron("17 * * * *".to_string());
let from = Timestamp::from_second(0).unwrap();
let until = Timestamp::from_second(3 * 3600).unwrap();
let report = forecast(
    &[("a", &hourly), ("b", &hourly), ("c", &offset)],
    from,
    until,
    Duration::from_secs(60),
    2,
);
// `a` and `b` meet at the top of each hour. `c` fires alone.
assert_eq!(report.spots.len(), 3);
assert_eq!(report.offenders()[0], ("a".to_string(), 3));
```

### The endpoint and the CLI

`GET /admin/schedules/herd` runs the forecast over every stored schedule.
`harvest schedule herd` calls it and prints a table. See
[`management-api.md`](management-api.md#schedule-herd-forecast)
for the parameters and the body.

The route applies the scheduler rules that the library leaves to its
caller:

- It applies the jitter of each schedule, as the scheduler does.
- It lists paused, auto-paused, exhausted, manual and unparsable schedules
  as `inactive`. It lists interval schedules as `unanchored`.
- Each schedule stops at its `end_at` and at the end of its `max_runs`
  budget.

Limits:

- **Calendar exclusions are not applied yet.** A slot that a calendar skips
  still counts. Use the [schedule preview](runbooks/schedule-preview.md) to
  see the calendar effect on one schedule.
- A schedule whose budget at the window is unknown goes in `truncated`. So
  does a schedule whose jitter can carry a run past its next slot.
- The SQLite plugin serves the route with the same projection over the
  rows of its Harvest file. One file is one shard, so the report names
  shard `0`.

The slot walk parses each cron expression once per walk. See
[`performance-schedule-slot-walk.md`](performance-schedule-slot-walk.md).


## Policy tapes

A policy tape replays a recorded trace through the production code of one
policy, not a copy of its rules. So a tape shows what the policy would have
done to real traffic before it ships. Each tape is a module of the
`autumn_harvest_cli` crate. Each one is pure. It sends no SQL, and its
results do not depend on the clock. The breaker, debounce and shed tapes
clamp each offset to `tape_clock::TAPE_HORIZON`, the last instant that the
engine timestamps hold, so a far offset saturates and never panics.

| Tape | Policy | The trace | The report answers |
|---|---|---|---|
| `breaker_tape` | `CircuitBreakerPolicy` | Call times and outages | How fast the breaker trips and recovers, the calls that it wastes and shields, and the healthy calls that it blocks. |
| `debounce_tape` | `DebouncePolicy` | Triggers with their inputs | How many runs each key starts, how long the first trigger of a burst waits, and how often `max_wait` caps a run. |
| `limit_tape` | `AdaptiveLimitPolicy` | Phases of dependency capacity | How the cap follows each change of capacity, how long it takes to settle, and how many attempts fail on the way. |
| `shed_tape` | `LoadShedPolicy` | Backlog ages and start times | Each shed episode, the starts that it sheds, and the starts that a stale sample leaks. |
| `cost_tape` | `CostHold` | Cost samples and task arrivals | The cost that a threshold avoids, and the held tasks that it loses. See [Cost-aware deferral](cost-deferral.md#pick-a-threshold-from-a-real-trace). |

Each tape has `replay` for one policy. `debounce_tape`, `limit_tape`,
`shed_tape` and `cost_tape` also have `sweep`, which replays a list of
policies or knob values.

### Breaker tape (`breaker_tape`)

`replay(policy, &calls, &outages)` drives the production
`CircuitBreakerRegistry`, with its generation fence and its rolling window.
A call that starts inside an outage fails with a retryable error. Any other
call succeeds. `steady_calls(start, end, every)` builds an even call trace.

Each `OutageScore` of `TapeReport::outages` holds `detection_lag` (from the
outage start to the trip), `recovery_lag` (from the outage end to the
close), `wasted` and `shielded`. `TapeReport` also counts `trips()` and
`blocked_healthy()`, the healthy calls that an open breaker refused. Sparse
traffic makes each recovery slower, because only a call can probe.

```rust
use std::time::Duration;
use autumn_harvest_cli::breaker_tape::{Outage, replay};
use autumn_harvest::policy::CircuitBreakerPolicy;

let s = Duration::from_secs;
let policy = CircuitBreakerPolicy::new(3, s(60), s(5));
let calls: Vec<Duration> = (0..60).map(s).collect();
let report = replay(policy, &calls, &[Outage::new(s(10), s(30))]);
let score = &report.outages[0];
// Calls at 10 s, 11 s and 12 s fail, so the breaker trips at 12 s.
assert_eq!(score.detection_lag, Some(s(2)));
// The first probe after the outage runs at 32 s and closes the breaker.
assert_eq!(score.recovery_lag, Some(s(2)));
```

### Debounce tape (`debounce_tape`)

[Debounced workflow starts](debounce.md) describes the policy that this
tape replays.

`replay(&policy, &triggers)` takes the key of each trigger from the
production key resolver, and each deadline from the production deadline
functions. A trigger with no key starts its own run at once. A key longer
than `DEBOUNCE_KEY_MAX_BYTES` is rejected, as admission rejects it, and
starts no run. `replay` fires each row exactly at its deadline. A real
poller adds up to one poll interval. `replay_with_lag` and `sweep_with_lag`
take that claim lag. A trigger that arrives after the deadline but before
the claim joins the row, as the production upsert does.

Each `TapeRun` holds `key`, `first_seen`, `last_seen`, `fires_at`,
`triggers` and `capped`. `TapeReport` holds `claim_lag` and `rejected`, and
gives `worst_delay()` and `capped_runs()`.
`sweep(&policy, &windows, &triggers)` returns one `SweepRow` per window,
with `runs`, `collapsed`, `worst_delay`, `capped_runs` and `rejected`.

```rust
use std::time::Duration;
use autumn_harvest::debounce::DebouncePolicy;
use autumn_harvest_cli::debounce_tape::{Trigger, replay};
use serde_json::json;

let s = Duration::from_secs;
let policy = DebouncePolicy {
    key_expr: "input.user_id",
    window: s(30),
    max_wait: Some(s(300)),
};
// A user saves five times, ten seconds apart.
let tape: Vec<Trigger> = (0..5)
    .map(|i| Trigger::new(s(10 * i), json!({ "user_id": "u1" })))
    .collect();
let report = replay(&policy, &tape);
assert_eq!(report.runs.len(), 1);
assert_eq!(report.runs[0].triggers, 5);
// The last save is at 40 s, so the run starts at 70 s.
assert_eq!(report.runs[0].fires_at, s(70));
assert_eq!(report.worst_delay(), Some(s(70)));
```

### Limit tape (`limit_tape`)

The adaptive limit proves one fixed point: against a dependency whose
latency grows above a knee, the cap settles near
`tolerance * knee + QUEUE_SIZE`. The fixed point does not say how long the
cap takes to get there, or how many attempts fail on the way. The limit
tape answers both.

`replay(policy, slots, &phases, horizon)` drives the production
`AdaptiveLimitRegistry`. Each `Phase` holds from its offset until the next
one starts. In a phase, the dependency answers in `base` up to `knee`
concurrent calls, and slower in proportion above it. A phase can also fail
each attempt above its knee, for a hard limit such as a connection pool.
Demand never runs out, and the model has no noise, so a replay is
reproducible.

Each `PhaseReport` holds the `fixed_point`, `answered` and `overloaded`
counts, `min_cap`, `max_cap`, `cap_at_end`, `settled_cap` and
`reached_band_after`, the time that the cap took to reach the band of the
fixed point. `goodput()` and `overload_share()` summarize a phase.
`fixed_point(&policy, knee)` computes the fixed point alone.

```rust
use std::time::Duration;
use autumn_harvest::policy::AdaptiveLimitPolicy;
use autumn_harvest_cli::limit_tape::{Phase, replay};

let ms = Duration::from_millis;
let policy = AdaptiveLimitPolicy::new(1, 200);
// The dependency serves 40 calls at once, then loses three quarters of it.
let phases = [Phase::new(ms(0), ms(10), 40), Phase::new(ms(20_000), ms(10), 10)];
let report = replay(policy, 500, &phases, ms(40_000)).unwrap();
assert_eq!(report.phases.len(), 2);
// The cap follows the knee down.
assert!(report.phases[0].cap_at_end > report.phases[1].cap_at_end);
assert!(report.phases[1].reached_band_after.is_some());
```

### Shed tape (`shed_tape`)

A load-shed gate has a trip age and a clear age. A narrow band between them
reacts fast but can flap on a noisy sample. A wide band holds the gate shut
long after the backlog drains. A gate also fails open when its last sample
is older than `stale_after`, so a slow sampler leaks starts into a
saturated queue.

`replay(policy, sample_interval, &samples, &starts)` drives the production
`LoadShedder`. Each sample carries the age of the oldest claimable task. A
sample at the same time as a start lands first. Samples at the same offset
keep their tape order, so the last one decides the gate.
`periodic_samples(every, &ages)` builds an even sample trace.

Each `Episode` holds `tripped_at`, `ended_at`, `end` (`EpisodeEnd`) and
`peak_age`. `ShedReport` counts `shed()`, `admitted()` and `leaked()`, and
sums `shedding_time()`. `sweep` replays a list of policies.

```rust
use std::time::Duration;
use autumn_harvest::load_shed::LoadShedPolicy;
use autumn_harvest_cli::shed_tape::{EpisodeEnd, periodic_samples, replay};

let s = Duration::from_secs;
let policy = LoadShedPolicy::new(s(60), s(20), s(5)).unwrap();
let ages = [s(0), s(70), s(90), s(40), s(10), s(0)];
let samples = periodic_samples(s(5), &ages);
let starts = [s(2), s(7), s(12), s(17), s(22), s(27)];
let report = replay(policy, s(5), &samples, &starts);
// The sample at 5 s trips the gate. The sample at 20 s clears it.
assert_eq!(report.episodes.len(), 1);
assert_eq!(report.episodes[0].tripped_at, s(5));
assert_eq!(report.episodes[0].ended_at, Some(s(20)));
assert_eq!(report.episodes[0].end, EpisodeEnd::Cleared);
// The starts at 7 s, 12 s and 17 s are shed.
assert_eq!(report.shed(), 3);
```
