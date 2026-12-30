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
