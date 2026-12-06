# `fork::settle_holds`: index the source terminals once per batch

A recorded fork (issue #2000) settles the race losers of each decision batch
in `settle_holds` (`crates/autumn-harvest/src/fork.rs`). The worker calls it
in the decision transaction, through `serve_recorded_activities`.
[`performance-fork-resolve-shapes.md`](performance-fork-resolve-shapes.md)
found that its `hold` and `scope` paths are cubic in the batch size K. That
page lists the first idea of its table: index the first non-loser terminal
of each source activity once per call. This page measures that idea.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`). Wall-clock timing is not admissible evidence
on this shared-vCPU machine.

## Workload

[`benches/fork_resolve_profile.rs`](../crates/autumn-harvest/benches/fork_resolve_profile.rs)
drives the public `fork` API. The `hold` shape forks
`race(join_all(K), timer)` where the timer won. The `scope` shape forks a
cancellation scope of K activities that a signal cancelled. Both histories
are built before the measured loop. The harness is unchanged by this work.

```bash
BIN=$(cargo bench -p autumn-harvest --bench fork_resolve_profile --no-run \
  --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="fork_resolve_profile") | .executable')
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=callgrind --branch-sim=no --cache-sim=no --callgrind-out-file=cg.out "$BIN"
callgrind_annotate --inclusive=yes --threshold=99 cg.out
FORK_RESOLVE_PROFILE_SHAPE=hold FORK_RESOLVE_PROFILE_N=400 valgrind \
  --tool=dhat --dhat-out-file=dhat.json "$BIN"
```

## Baseline

Measured on `trunk-dev` at `cf9f3b9`, 2026-12-06. Host: 4 logical CPUs,
valgrind-3.22.0, Rust 1.99.1.

### Profile, `hold` at K=400

| Entry | Inclusive Ir | Share |
|---|---:|---:|
| Program total | 1,331,229,569 | 100% |
| `settle_holds` | 1,309,079,942 | 98.34% |
| `held_for_its_winner` | 1,309,011,271 | 98.33% |
| `source_race_winner` | 1,133,195,000 | 85.12% |
| The sibling `find` in `source_race_winner` | 1,128,425,600 | 84.77% |
| `resolve_activity` | 14,175,598 | 1.06% |

A second run gave a total of 1,331,229,130. The target is the sibling scan.
It is 84.77% of the run. For each held loser, `resolved_before` scans the
source prefix once per sibling. So a batch costs O(K × K × N).

### Scaling

| Shape | K | Total Ir | `settle_holds` Ir |
|---|---:|---:|---:|
| `hold` | 100 | 32,825,088 | 29,279,614 |
| `hold` | 200 | 195,616,859 | 187,292,974 |
| `hold` | 400 | 1,331,229,569 | 1,309,079,942 |
| `hold` | 800 | 9,779,136,088 | 9,708,323,534 |
| `scope` | 100 | 33,356,592 | 29,781,248 |
| `scope` | 200 | 197,114,638 | 188,732,550 |
| `scope` | 400 | 1,337,120,891 | 1,314,483,091 |
| `scope` | 800 | 9,805,389,172 | 9,734,299,231 |

Each doubling of K multiplies `settle_holds` by 6.4, then 7.0, then 7.4. The
ratio tends to 8, so the path is cubic.

The `serve` shape at K=1000 is the control. Its total is 119,640,107. Its
`settle_holds` costs 767,763, because it holds no loser.

### Allocations, `hold` at K=400

dhat: 1,919,766 bytes in 15,228 blocks. Peak 1,604,919 bytes in 12,812
blocks.
