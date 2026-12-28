# 🏛️ Keystone findings: what the multi-process SQLite design (#2948) must decide (single-writer assumption in 41 of 163 files)

> **Review (2026-12-28).** The review condition fired: PR #3182 merged on
> 2026-12-27 with most of #2948.
>
> - **Design inputs.** [ADR 0026](../adr/0026-sqlite-shards-on-the-fleet.md)
>   rejects run claims in one shared file and keeps one driver for each
>   file. So the single-writer decisions below still hold for each file, and
>   the lease columns, the one-way door named below, were not built.
> - **Parity gaps.** The gap lists fell from 64 to 3. The lists are no longer
>   a full measure. Issue #3195 has 92 unticked items on 2026-12-28, and
>   merged PRs already cover some of them.
> - **Lead time.** No finding. From 2026-12-21 to 12-27, 8 PRs changed both
>   backends and stayed open 19.4 hours at the median. The 4 Postgres-only
>   PRs stayed open 28.4 hours. The sample is small.
> - **Batch size.** PR #3182 alone added 195,054 lines in 799 files over 6
>   days, and drew 119 review threads.
> - **Next door.** The control database formats close at the next release. See
>   [the deferral record](2026-12-28-sqlite-fleet-wire-format-deferral.md).
>
> This closes the review. The parity re-check stays due by 2027-03-21.

**Status:** findings memo. No RFC. The design belongs to the ADR that issue
#2948 asks for. This memo gives that ADR its evidence and names the parts
that are hard to undo.
**Date:** 2026-12-21. **Pinned at:** `trunk-dev` `a85f3961`.
**Follows:** the 2026-12-07 Keystone negative result on the SQLite parity
cost (not written up; numbers repeated below).

## 🎯 Scope

Two questions about the SQLite backend.

1. Does the parity rule (CLAUDE.md, "Postgres and SQLite Parity") cost
   measurable delivery time now? On 2026-12-07 it did not.
2. Issue #2948 asks for several worker processes on one SQLite file. That
   ends the single-writer design. What does that design have to decide, and
   which of those choices are one-way doors?

## 📈 Evidence

### Parity cost (tier 2, git and the pull request API)

Window: first-parent commits on `trunk-dev`, 2026-11-21 to 2026-12-20, 148
PRs. "PG core" means a change under `crates/autumn-harvest/src` or
`crates/autumn-harvest/migrations`. "SQLite" means any path that contains
`sqlite`.

| PR class | PRs | Median hours open | p75 hours | Median commits | Median lines added |
|---|---:|---:|---:|---:|---:|
| PG core only | 44 | 7.3 | 13.7 | 3 | 2,042 |
| PG core and SQLite | 18 | 6.7 | 16.0 | 5.5 | 3,004 |
| SQLite only | 19 | 4.9 | 16.9 | 3 | 948 |
| Neither | 67 | 11.0 | 18.9 | 2 | 179 |

The share of PG-core PRs that also touch SQLite rose from 9% (52 of 581,
2026-07-15 to 12-07) to 29% (18 of 62). Since 2026-12-07 it is 12 of 24.
The rule is doing what it says. A PR that builds both backends is larger,
but it does not stay open longer. The median is 0.6 hours shorter, and
the p75 is 2.3 hours longer.

The parity gap lists that `cargo xtask audit parity-gaps` ratchets:

| Date | `RUNTIME_GAPS` | `COMMAND_GAPS` | `OPTION_GAPS` | `ROUTE_GAPS` | Total |
|---|---:|---:|---:|---:|---:|
| 2026-12-10 | not yet added | | | | |
| 2026-12-14 | 6 | 1 | 13 | 113 | 133 |
| 2026-12-20 | 5 | 0 | 4 | 55 | 64 |

Half the gaps closed in six days. Of the 64 left, 28 cite issue #2948
(3 runtime, 3 option, 22 route). So #2948 is the largest single block of the
remaining parity work.

### The single-writer assumption (tier 2, the source tree)

The SQLite backend states the one-writer rule in 84 places, in 41 of the
163 source files of `crates/autumn-harvest-sqlite/src` and
`crates/autumn-harvest-plugin/src/sqlite`. Three of them carry an accepted
decision.

1. **Open-time reclaim.** `queue::reclaim_orphaned_running` returns every
   `RUNNING` task to `PENDING` on each open. Its doc comment says it is safe
   "because this backend is single-server". A second process that opens the
   file takes back the claims of the first. `lock.rs` (issue #1834) exists
   to stop exactly that.
2. **The unsynced claim commit** (ADR 0019, decision 3). It is safe because
   "each open returns a `RUNNING` row to `PENDING`". That argument is
   decision 1. With leases it must be argued again.
3. **The warm history cache** (ADR 0019, decision 2).
   `HistoryCache::same_data_version` drops every entry when
   `PRAGMA data_version` changes. Any commit by another connection changes
   it. A probe confirmed that a commit from a second process moves the
   value of the first. With two writing processes, each foreign commit
   empties the cache of the other.

### Spike (tier 3, a throwaway Python claim loop)

N processes share one WAL file. Each loop claims the oldest `PENDING` row
with `BEGIN IMMEDIATE`, sets owner, `epoch + 1` and a lease end, commits,
optionally sleeps for a body, and completes with an owner and epoch fence.
The busy timeout is 5 s. The host has 4 cores and an ext4 virtual disk,
where `fsync` is cheap. The absolute numbers flatter a real disk. The ratios
between rows are the result.

| Processes | Body | Tasks/s | `SQLITE_BUSY` errors | Fence losses | Claim p99 (ms) | Tasks per process (min to max) |
|---:|---:|---:|---:|---:|---:|---|
| 1 | none | 5,634 | 0 | 0 | 0.05 | 16,901 |
| 2 | none | 5,181 | 0 | 0 | 0.07 | 6,306 to 9,237 |
| 4 | none | 4,621 | 0 | 0 | 1.17 | 2,258 to 4,939 |
| 8 | none | 4,577 | 0 | 0 | 3.38 | 954 to 2,238 |
| 1 | 1 ms | 720 | 0 | 0 | 0.11 | 2,161 |
| 2 | 1 ms | 1,286 | 0 | 0 | 1.18 | 1,920 to 1,938 |
| 4 | 1 ms | 1,970 | 0 | 0 | 3.22 | 1,466 to 1,497 |
| 8 | 1 ms | 2,456 | 0 | 0 | 8.32 | 694 to 1,053 |

Three results:

- **Correctness is not the risk.** No run saw a busy error or a lost fence.
- **Throughput of the store does not scale.** With no body, 8 processes
  commit 19% fewer tasks than 1. Writes are serial. Extra processes add
  only the bodies that they run in parallel. One process with more
  in-process slots gets the same gain.
- **Claim latency grows with writers.** The p99 claim wait goes from 0.11
  ms to 8.32 ms at 8 processes. With no body, the share per process is
  uneven (954 to 2,238), because the busy handler has no queue.

So a second process buys **availability** (a crash of one is recovered by
the other), not throughput. The ADR should state that, so nobody adds
processes to go faster.

## 🧭 Do nothing / decide later

#2948 is not optional. Mark's rule of 2026-12-06 removed every SQLite
non-goal, and the issue records it. So "never" is not an option. "Later" is.
If #2948 waits, 28 of the 64 gap entries stay open. Nothing else breaks:
the lock file refuses a second process today, so no user can reach the
unsafe state. Deferring costs only the open gaps.

## 💡 Hypothesis

#2948 is a one-way door in one place only: the lease columns and the
reclaim rule it writes into user database files. Every other part (queue
routing, the `/workers` registry, a cross-process wake-up) is code that a
later release can change. The cost of undoing the on-disk part is a schema
change on files that the project does not host. Each user must open the
file with the new version. Estimate: 2 to 3 engineer-weeks to reverse,
mostly the upgrade path and its tests.

## 🔧 What the #2948 ADR must decide

These are inputs for the ADR. They are not a decision of this memo.

1. **The reclaim rule.** Open-time reclaim goes. A lease end and an epoch
   fence take its place, as on Postgres (see the decision owner fence rules
   in CLAUDE.md: compare holder and epoch, never the lease end, on commit).
2. **ADR 0019, decision 3.** The unsynced claim needs a new safety argument
   under leases, or it goes back to `synchronous = FULL` in multi-process
   mode.
3. **ADR 0019, decision 2.** A cache that empties on every foreign commit
   is no cache. Options: drop entries only for the runs another process
   touched, or keep the cache off in multi-process mode.
4. **Mode or default.** Single-writer mode keeps all three decisions above
   intact. A multi-process mode that the operator turns on keeps the
   single-writer path at its measured cost. The spike gives no throughput
   reason to make multi-process the default.
5. **Scope of "one database".** The spike covers processes on one host.
   SQLite locks are not safe over a network file system. `open_replicated`
   ships WAL frames to a replica. A libSQL server, named in the issue, is a
   different store. The ADR should name which of these it covers.

## ⚖️ Alternatives

- **Defer #2948.** Valid, and costs only the 28 open gap entries. Mark's
  rule makes this a scheduling choice, not a scope choice.
- **Leases in the file, opt-in mode (the boring one).** Single-writer stays
  the default. Reversal cost is the schema change above.
- **Leases in the file, always on.** Each user pays the cache and sync
  costs of points 2 and 3 for availability they may not need.
- **One elected writer, other processes forward to it.** This is RPC with a
  failover. It adds a network contract inside one host. Not recommended
  without a measured need.

## 🗺️ Path

1. Write the #2948 ADR with points 1 to 5. **Abort point:** the ADR alone
   changes no code and no file format.
2. Add the lease and epoch columns as nullable, written only in
   multi-process mode. A single-writer file is unchanged.
3. Replace open-time reclaim with lease expiry in multi-process mode only.
4. Queues, the worker registry and the wake-up, each in its own PR.

## 📊 Success metric

- Parity gaps: 64 on 2026-12-20. Target 0. The 28 entries that cite #2948
  close with it.
- Single-writer drive cost: unchanged by steps 2 and 3. The Bolt and
  Ledger SQLite benches are the fitness functions.
- Review date: 2027-03-21, or when #2948 merges, whichever comes first.
  Re-run the parity table at that date. If PRs that touch both backends
  then stay open 25% longer than PG-only PRs at the median, the parity cost
  becomes a finding.

## 🔬 Reproduce

Run from the repository root.

```sh
git fetch --unshallow origin trunk-dev
# The share of PG-core PRs that touch SQLite
for h in $(git log --first-parent origin/trunk-dev --since=2026-11-21 --format=%h); do
  f=$(git show --name-only --format= "$h")
  s=$(echo "$f" | grep -qi sqlite && echo 1 || echo 0)
  p=$(echo "$f" | grep -qE '^crates/autumn-harvest/(src|migrations)/' && echo 1 || echo 0)
  echo "$s$p"
done | sort | uniq -c
# Single-writer statements
grep -rniE 'single[- ]server|single[- ]writer|one writer|sole writer|only writer|one process' \
  crates/autumn-harvest-sqlite/src crates/autumn-harvest-plugin/src/sqlite --include=*.rs | wc -l
```

Lead times come from the pull request record of the GitHub app connector
(`created_at`, `merged_at`, `commits`, `additions`) for each `(#n)` in the
first-parent log. Gap counts are the string entries of each `const` that
`xtask/src/audit/parity_gaps.rs` lists, read at each commit with
`git show <commit>:<path>`.

The spike loop, per process (`isolation_level=None`, WAL, `busy_timeout=5000`):

```python
c.execute("BEGIN IMMEDIATE")
r = c.execute("SELECT id, epoch FROM t WHERE state='PENDING' ORDER BY id LIMIT 1").fetchone()
c.execute("UPDATE t SET state='RUNNING', owner=?, epoch=epoch+1, lease_until=? WHERE id=?",
          (me, time.time() + 30, r[0]))
c.execute("COMMIT")
time.sleep(BODY)
c.execute("BEGIN IMMEDIATE")
n = c.execute("UPDATE t SET state='DONE' WHERE id=? AND owner=? AND epoch=?",
              (r[0], me, r[1] + 1)).rowcount
c.execute("COMMIT")
```

The table holds 400,000 `PENDING` rows with an index on `(state, id)`. The
claim commit runs at `synchronous = NORMAL` and the completion at `FULL`,
as ADR 0019 does. Each configuration ran for 3 s.
