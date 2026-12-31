# The timer teardown of the past deadline races of a run

`wait_for_signal_timeout` and `spawn_child_workflow_timeout` race a result
against a durable timer. When the result wins, the run deletes the timer row.
The delete adds no event, so a cold replay asks for it again, for each past
race. Each request was one `DELETE`. Decision `R` of a run sent `R` of them,
and a run of `R` races sent `O(R²)`. Almost none of them found a row.

[`performance-race-settle.md`](performance-race-settle.md) named this cost and
left it open. Both backends had it. On Postgres each delete is one network
round trip inside the decision transaction.

Baseline at `trunk-dev` `a264dec`.

## Workload

On SQLite,
[`benches/composition_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/composition_drive_profile.rs)
drives a run from its start to its end:

- `signals_timeout`: an inbox. The run waits for an order with a one-hour
  deadline, charges it, and repeats `N` times.
- `children_timeout`: the run starts one child with a one-hour deadline, waits
  for it, and repeats `N` times.
- `signals`, `children` and `deadlines` are the controls. No race of theirs
  drops a timer.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench composition_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
export COMPOSITION_PROFILE_SHAPE=signals_timeout COMPOSITION_PROFILE_N=400
valgrind --tool=callgrind --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes cg.out
valgrind --tool=dhat --dhat-out-file=dhat.out "$BIN"
```

On Postgres, `many_sequential_child_timeouts_leave_no_deadline_behind` runs 30
children one after the other on a real worker, each with a one-hour deadline.
`pg_stat_statements` counts its statements:

```bash
# HARVEST_TEST_DATABASE_URL names a migrated Postgres with pg_stat_statements.
psql "$HARVEST_TEST_DATABASE_URL" -c 'SELECT pg_stat_statements_reset()'
cargo test -p autumn-harvest --test integration -- --exact \
  child_timeout_tests::many_sequential_child_timeouts_leave_no_deadline_behind
psql "$HARVEST_TEST_DATABASE_URL" -c "SELECT calls, rows, query
  FROM pg_stat_statements WHERE query LIKE 'DELETE FROM \"harvest_timers\"%'"
```

## Profile

Callgrind, whole program. The totals move by about 0.1% between runs, because
the maps of the engine use a random hash seed.

| Shape | N | Total `Ir` | `apply_cancel_race_losers` |
|---|---:|---:|---:|
| `signals_timeout` | 100 | 631,066,915 | |
| `signals_timeout` | 200 | 1,949,606,592 | |
| `signals_timeout` | 400 | 6,824,019,642 | 16.34% |
| `children_timeout` | 100 | 641,383,088 | |
| `children_timeout` | 200 | 1,793,689,248 | 10.60% |
| `children_timeout` | 400 | 5,803,003,514 | 13.03% |

The largest inclusive costs of `signals_timeout` at N=400:

| Cost | Share of `Ir` |
|---|---:|
| Cold replay of the run | 68.54% |
| Activity match and its output clone, in that replay | 27.04% |
| Race match, in that replay | 23.02% |
| `apply_cancel_race_losers`, the target | 16.34% |
| `queue::delete_pending_timer`, inside the target | 15.06% |

On Postgres the run of 30 races sends 465 deletes, and 30 of them find a row.
That is 30 x 31 / 2, in each of three runs.

## Hypothesis

A decision needs one answer: which of these timers still has a row? One read
or one delete gives it for all past races. The teardown then costs one
statement per decision, not one per past race. That takes most of the 16.34%
at N=400, and 435 of the 465 deletes on Postgres.

## Change

**Postgres.** `queue::delete_pending_timers` deletes a list of timers with one
`DELETE ... timer_id = ANY($2)`. `apply_race_loser_cancellations` collects the
timers of its batch and sends one delete. The cancel of a losing child can fire
a due deadline of the parent, so the timers named before that child still go
first.

**SQLite.** A statement is a local call, so the cheap form is a read. The first
teardown of a batch reads the timer ids of the run with
`queue::timer_ids_up_to`, from the primary key index alone. A timer with no row
then needs no delete. Three rules keep the result the same:

- A read before another command does not show a timer that the command arms. So
  the read serves only the teardowns that follow each other. A later teardown
  deletes by id.
- The read stops after one row per losing timer. A run with more rows deletes
  by id, so a run with many old timers pays no long scan.
- A batch with one losing timer deletes by id, with no read.

The same rows go, in the same transaction. The history and the results do not
change.

## Results

Same harness, same session, callgrind whole program:

| Shape | N | Before `Ir` | After `Ir` | Delta |
|---|---:|---:|---:|---:|
| `signals_timeout` | 100 | 631,066,915 | 566,708,037 | -10.20% |
| `signals_timeout` | 200 | 1,949,606,592 | 1,690,594,473 | -13.29% |
| `signals_timeout` | 400 | 6,824,019,642 | 5,778,891,049 | -15.32% |
| `children_timeout` | 100 | 641,383,088 | 598,678,882 | -6.66% |
| `children_timeout` | 200 | 1,793,689,248 | 1,622,087,889 | -9.57% |
| `children_timeout` | 400 | 5,803,003,514 | 5,118,995,203 | -11.79% |
| `signals` (control) | 400 | 714,084,538 | 714,323,519 | +0.03% |
| `children` (control) | 200 | 1,538,506,854 | 1,538,554,535 | +0.00% |
| `deadlines` (control) | 200 | 1,851,589,283 | 1,854,801,432 | +0.17% |

The teardown is now 1.22% of `signals_timeout` and 1.21% of
`children_timeout` at N=400.

Dhat, whole program, N=200:

| Shape | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
|---|---:|---:|---:|---:|---:|---:|
| `signals_timeout` | 738,881,589 | 729,592,280 | -1.26% | 3,116,515 | 2,938,635 | -5.71% |
| `children_timeout` | 916,162,703 | 909,622,544 | -0.71% | 2,465,215 | 2,347,069 | -4.79% |

Postgres, 30 races, the same in each of three runs before and after:

| Counter | Before | After | Delta |
|---|---:|---:|---:|
| `DELETE FROM harvest_timers` calls | 465 | 30 | -93.5% |
| Rows deleted | 30 | 30 | 0 |

The count was quadratic in the races of the run. It is now one per decision.
`a_replay_of_many_races_deletes_its_timers_in_one_statement` holds it.

## What is left

- A run that waits on a race replays cold for each decision. That is 80.85% of
  `signals_timeout` at N=400 after the change. A resident resume of a race
  needs a design decision.
- The replay clones each recorded activity output to give it to the body. The
  body owns the value, so a cheaper form changes the public API.
