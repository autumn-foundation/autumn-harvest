# 🏛️ Keystone [deferred]: freeze the SQLite fleet wire formats (trigger: the release PR for the first version after 0.12.0)

**Status:** deferral record. No code change.
**Date:** 2026-12-28. **Pinned at:** `trunk-dev` `278b5dc9`.
**Follows:** [ADR 0026](../adr/0026-sqlite-shards-on-the-fleet.md) and the
[2026-12-21 findings](2026-12-21-sqlite-multi-process-findings.md).

- **Decision:** when do the rows that SQLite fleet processes exchange on the
  control database become a compatibility contract? These are the task
  market, the inbox and the worker registry.
- **Door:** two-way today. No release has these tables, so a change breaks no
  released version. It closes at the first release that ships them. From
  then on, [the version skew rule](../upgrading/README.md#supported-version-skew)
  makes N-1 and N share them. A change then takes two releases, expand and
  contract. Estimate: 1 to 2 engineer-weeks for each format change, against
  under one day now.
- **Default path:** do not freeze yet. Six open PRs still change these
  formats. Until the release, change a format in place. Write no fallback
  for a build that never shipped.
- **Seam kept open:** the `revision` column of `harvest_fleet_tasks`. The
  spike below shows that it already protects activity rows, not only
  decisions. Keep it in the first release. A first release without it
  could never be told to skip a row.
- **Trigger:** the release PR for the first version after 0.12.0. No date or
  owner is recorded for it. In that PR:
  1. Fold the added columns into each `CREATE TABLE`, and drop the fallbacks
     for revision 0. **Abort point:** each later step is independent.
  2. Return an activity claim whose payload does not parse. Today it stays
     claimed (see the spike).
  3. State the SQLite fleet in the version skew section. It covers Postgres
     only today.
  4. Commit one stored sample row of each format, and a test that reads it.
     This is the fitness function.
- **Second trigger:** the release after that one. Its N-1 has a fleet, so
  `mixed-version-smoke` can then run a SQLite leg.

**Confirmed (2026-12-31).** Step 1 drops the upgrade path for a control
database that an unreleased `trunk-dev` build created. The maintainer
confirmed that no such database must survive. The drop still waits for the
trigger.

## Evidence

**No release has the formats (tier 2).** `git grep` finds no
`harvest_fleet_*` table in `v0.12.0` (2026-12-16). PR #3204 noted the same
for the market.

**The formats still move (tier 2).** Growth on `trunk-dev` since the first
commit of each format. Each of those commits is from 2026-12-23. No name was
removed.

| Format | First | Now | Later additions |
|---|---:|---:|---:|
| Market payload structs (4), fields | 49 | 70 | 21 |
| Inbox and front ops, variants | 8 | 19 | 11 |
| Market, inbox and registry tables, columns | 44 | 59 | 15 |

Of the 15 columns, 14 have an `ALTER TABLE` that upgrades only a table from
an unreleased build. On 2026-12-28, PRs #3203, #3208, #3213, #3214, #3220
and #3222 change the files that hold these formats. Five of them add
a note on how to read a row or a post of an older build.

**Spike (tier 3).** Two throwaway tests ran the real serving loop of the
market against edited rows.

| Row | Result |
|---|---|
| Activity row with `revision = 2` | Skipped. It stays `PENDING` for a newer worker, with no crash strike. |
| 3 activity rows at revision 0, with a field of a type that this build cannot parse | One live worker claimed all 3 in 5 s. It ran none and returned none. |

The second result is not reachable between processes of one build. From the
code, such a claim ends only at the total deadline of the task, or when the
worker dies. So a future format change that forgets to raise the revision
stalls work instead of failing.

**If nothing is decided for 12 months.** The first release freezes whatever
the formats are on that day, with fallbacks for builds nobody ran. Nothing
breaks before the release. That is why this is a deferral and not an RFC.

## Reproduce

```sh
git fetch --unshallow origin trunk-dev; git fetch origin tag v0.12.0
git grep -lE 'harvest_fleet_(inbox|tasks|layout|workers)' v0.12.0 -- crates   # none
cd crates/autumn-harvest-plugin/src/sqlite
grep -n 'ADD COLUMN' market.rs inbox.rs registry.rs
```

For the spike, add two tests to `market/serving_tests.rs`. Publish
`task("quick")` through `Market::publish`, then edit the row with one of
these statements, and run `Serving::serve` for 3 to 5 seconds:

```sql
UPDATE harvest_fleet_tasks SET revision = 2;
UPDATE harvest_fleet_tasks SET task = json_set(task, '$.max_attempts', 'unbounded');
```

Run them with
`cargo test -p autumn-harvest-plugin --features sqlite --lib -- spike_ --nocapture`
and print `state` and `claimant` of each row.
