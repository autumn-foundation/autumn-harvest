# 🏛️ Keystone findings: conflict census re-check (migration table in `0.5.0.md`, 9 of 58 conflicted merges)

**Status:** findings memo. No RFC, no architecture decision. Each change named
here is a two-way door for the implementing team.
**Date:** 2026-12-14. **Window:** PR-branch merges dated 2026-11-17 to 2026-12-14.
**Pinned at:** `trunk-dev` `d4491ee2f`, PR head refs fetched 2026-12-14.
**Follows:** [`2026-11-16-branch-merge-conflict-census.md`](2026-11-16-branch-merge-conflict-census.md).
The full re-run stays due on or before 2027-02-16.

## Question

The census named two findings. Finding 1 was the compact `openapi.json`.
Assay 0019 said "pursue" on 2026-11-23, and the fix has not shipped. This
re-check asks two things. Does finding 1 still cost anything? Which append
point costs the most now?

## Evidence (tier 2)

The method is the census method, unchanged. Each merge of `trunk-dev` into a
PR branch is merged again with `git merge-tree --write-tree`. The census
script ran over PR refs 2600 and up. Only merges dated after the census are
counted.

| Measure | Census (2026-08-27 to 11-16) | Re-check (11-17 to 12-14) |
|---|---:|---:|
| Merges into PR branches | 703 | 82 |
| Conflicted merges | 485 (69%) | 58 (71%) |
| PRs with a merge / with a conflict | 285 / 217 | 48 / 40 |
| Compact `openapi.json` conflicts | 71 (14.6%) | **0** |
| `docs/upgrading/0.5.0.md` conflicts | 61 (12.6%) | **9 (15.5%), 6 PRs** |

Top sources in the re-check window, by conflicted merges:

| Merges | PRs | Share of 58 | Path | Shape |
|---:|---:|---:|---|---|
| 9 | 6 | 15.5% | `docs/upgrading/0.5.0.md` | migration table. 10 of 11 hunks add rows only. |
| 7 | 5 | 12.1% | `docs/architecture.md` | prose and module tables |
| 6 | 6 | 10.3% | `autumn-harvest/Cargo.toml` | old path. Branches cut before the `crates/` move (#2822). |
| 5 | 5 | 8.6% | `autumn-harvest-agent/examples/agent_refine.rs` | old path, same cause |
| 4 | 4 | 6.9% | `Cargo.lock` | generated |
| 4 | 3 | 6.9% | `docs/telemetry.md` | metric tables |

The old-path rows are a one-time cost of the `crates/` move. They stop when the
branches cut before it are gone.

Change rate fell in the window. `trunk-dev` took 130 commits from 2026-11-23,
against about 60 a week in October. So absolute counts are not comparable with
the census. Shares are.

## Finding 1 update: the compact `openapi.json` cost fell to zero

The census success metric was "0 conflicted merges on the compact copy within a
month". The re-check measures 0, with no fix. Seven PRs changed the compact
copy since 2026-11-23, so the file still changes. The cause of the drop is not
measured. Fewer parallel API branches is the likely one.

So the do-nothing option of finding 1 now has a measured cost of zero. Assay
0019 showed that option 1 is safe. It did not show that option 1 is needed.
Leave the fix unscheduled. Revisit it if the 2027-02-16 census counts any
conflict on the compact copy again.

## Finding 2 update: the migration inventory is the top append point

`every_release_migration_is_in_the_upgrade_guide` in
`crates/autumn-harvest/tests/integration/migration_hygiene.rs` reads one
constant, `UPGRADE_GUIDE = "docs/upgrading/0.5.0.md"`. So each new migration
adds one row to the table in section 2 of the 0.4.0 to 0.5.0 guide. The
current release is 0.12.0. The table holds 143 rows, and each later guide
links to it.

Two migration PRs open at the same time add rows at the same tail. Git cannot
order them, so the second merge always conflicts. 17 PRs added a migration in
the window. 6 of them paid at least one conflict in this file. 10 of the 11
conflict hunks add rows only on both sides, so the resolution is "keep both".

## Do nothing for 12 months

Nothing breaks. No schema, wire contract or replay property depends on the
table. The cost is one manual "keep both" resolution for each pair of
migration PRs that overlap in time. At the window rate, that is about 9
resolutions in 4 weeks. The cost scales with parallel migration branches.

## Impact floor

The table is 15.5% of conflicted merges in the window. That is below the 20%
floor for change failures. Conflicts are not failures, and no lead-time data
for migration PRs exists. So this memo does not clear the floor for an RFC.
It records the mechanism and the options. It decides nothing.

## Door class and reversal cost

Two-way. Each option below changes no public API, no schema and no served
bytes. Reversal is one revert, in hours. Under the Keystone charter the
implementing team decides in a PR description.

## Options for the implementing team

1. **Move the table to its own file with `merge=union`.** Put the rows in
   `docs/upgrading/migrations.md`, one row per line. Mark that file
   `merge=union` in `.gitattributes`, as for
   `.github/ci/integration-suites.txt`. Point `UPGRADE_GUIDE` at it, and add a
   guard that the rows are sorted and unique. A union merge keeps both rows.
   A row that two branches edit differently comes out twice, and the
   unique-key guard fails on it. Cost: under one day.
2. **A fragment per migration.** Each migration directory keeps its own row.
   A command regenerates the table, as for `docs/changelog.d/`. No shared tail
   remains. Cost: about two days, plus a new generator.
3. **Do nothing.** The measured cost is about 9 trivial resolutions in 4
   weeks.

Do not mark `0.5.0.md` itself `merge=union`. It holds prose, and a union merge
of prose keeps both sides of a real conflict with no marker.

## Side observation

The header comment of `.github/ci/integration-suites.txt` is out of order.
Its lines are sorted alphabetically, so the header does not read. The scramble
dates from #1305 (2026-09-03). Its likely cause is a whole-file `sort -u` in
place of the header-preserving command that the header documents. The data
rows and the runner are not affected.

## Success metric

Conflicted merges on the migration table: 9 in the window. A fix under option
1 or 2 should take it to 0 in the next 4-week window. The 2027-02-16 census
checks it, together with the compact `openapi.json` at 0.

## Reproduce

Run from the repository root.

```sh
git fetch --unshallow origin trunk-dev
git fetch origin '+refs/pull/*/head:refs/remotes/pr/*'
python3 -I census.py 2600 > conflicts.json
```

`census.py` is the script in the census memo, with one change: it keeps only
refs whose PR number is at least `sys.argv[1]`. Filter `conflicts.json` by
`date >= "2026-11-17"`, then count rows and paths. To class a hunk as
add-only, redo the merge with
`git -c merge.conflictStyle=diff3 merge-tree --write-tree`. A hunk is
add-only when both sides contain every base line.

```sh
# Migration PRs in the window
git log --first-parent origin/trunk-dev --since=2026-11-17 --format=%h \
  -- crates/autumn-harvest/migrations autumn-harvest/migrations | wc -l
# Rows in the inventory table
grep -c '^| `20' docs/upgrading/0.5.0.md
```
