# ⛏️ Prospect: does `merge=union` resolve the append registries correctly? (kill 2, pursue 1: `STALE` 17.6% and 69.2% vs a 5% kill line, `lib.rs` 11 of 11 agree, ledger #20)

> Status: **measured.** The pre-registration is
> [`docs/rnd/2026-11-30-registry-union-merge-preregistration.md`](../rnd/2026-11-30-registry-union-merge-preregistration.md),
> committed and pushed (`50c058d80`, 09:11 UTC) before any apparatus or run. It is
> unchanged.

## 🎯 Question

For each of three append registries, does `merge=union` give the same file as
the resolution that a session committed by hand? The population is every
recorded merge of `trunk-dev` into a PR branch in which the file conflicted.

**Decision:** finding 2 of the Keystone census
`docs/rnd/2026-11-16-branch-merge-conflict-census.md`. It offers `merge=union`
or a fragment directory for each registry. **Decider:** the repository
maintainer, in the PR that implements the choice.

## ⚖️ Pre-registration

Graded per file. `STALE` means that the union output keeps a line that the
committed resolution does not have. Agree means byte-equal or the same line
multiset.

| line | rule | verdict |
|:--|:--|:--|
| L0 (validity) | at least 10 pairs for the file | else `undetermined` |
| L1 (kill) | `STALE` above 5% of pairs | kill |
| L2 (kill) | agree below 75% of pairs | kill |
| L3 (pursue) | agree at least 90% and `STALE` at most 2% | pursue |

Time box: half a day. Used: about 10 minutes of wall time to the graded result.

## 🔍 Prior art

- The census counts conflicted merges per path. It reports that 60 of 61
  conflicted hunks in `docs/upgrading/0.5.0.md` add rows only. It does not
  compare a union result with the committed resolution.
- `.gitattributes` sets `merge=union` on `.github/ci/integration-suites.txt`.
  A sort-and-unique guard catches its residue, so its failures are loud.
- `git merge-file --union` keeps both sides of a conflicted hunk. So it keeps a
  stale line when a side rewrites a line.
- The ledger has no entry on this question.

## 🧪 Apparatus

`docs/assays/apparatus/0020-registry-union-merge/assay.py`, one Python file
with no dependency. It walks every merge commit on each fetched PR head, runs
`git merge-tree --write-tree` on the two parents, and keeps the pairs that
conflict on a registry. For each pair it runs `git merge-file --union` on the
three blobs and compares the output with the blob in the merge commit. The raw
output is `results.json` in the same directory.

### Stubs list

1. The file guards are not run as tests on the union outputs.
   `guard_check.py` reimplements the migration guard for the
   `docs/upgrading/0.5.0.md` pairs only.
2. A merge with more than one merge base would use the first base. The
   population has 0 such pairs, so this stub does not bind.
3. A rebased branch, and a merge that was never pushed, are not visible. The
   population is a floor.
4. A merge reachable from two PR heads counts once, under the first PR in ref
   order.
5. The comparison is by line multiset. It does not parse Markdown or Rust.

## 📊 Assay

Conditions: git 2.43.0, Linux x86_64, `trunk-dev` unshallowed at `73fbc7499`,
1,918 PR heads fetched on 2026-11-30. The walk saw 713 two-parent PR merges
dated 2026-08-27 to 2026-11-30. 105 pairs are in the population, dated
2026-08-31 to 2026-11-20. Git is deterministic, so one run is the full run.

| file | pairs | PRs | `EXACT` | `REORDER` | `STALE` | `EXTRA` | agree | add-only hunks |
|:--|--:|--:|--:|--:|--:|--:|--:|--:|
| `docs/upgrading/0.5.0.md` | 68 | 39 | 30 | 25 | 12 | 1 | 80.9% | 68 of 70 |
| `docs/testing/formal-methods.md` | 26 | 19 | 7 | 1 | 18 | 0 | 30.8% | 8 of 26 |
| `formal/verus/src/lib.rs` | 11 | 10 | 10 | 1 | 0 | 0 | 100.0% | 11 of 11 |

Control: the default merge conflicts on 105 of 105 pairs, by construction.
Each one cost a manual resolution.

| file | L0 | L1 (`STALE` > 5%) | L2 (agree < 75%) | L3 |
|:--|:--|:--|:--|:--|
| `docs/upgrading/0.5.0.md` | met (68) | **met, 17.6%** | not met | not met |
| `docs/testing/formal-methods.md` | met (26) | **met, 69.2%** | **met, 30.8%** | not met |
| `formal/verus/src/lib.rs` | met (11) | not met, 0% | not met | **met, 100%, 0%** |

### Worst cases

**`docs/upgrading/0.5.0.md`, 12 `STALE` pairs.** The conflicted hunks add rows
only in 68 of 70 cases. Union still fails, because the resolver did more than
join the two sides:

- 6 pairs renumber a migration at merge time. Union keeps the row under the old
  version, for example `20260727000000_harvest_audit_export` next to the
  resolved `20260728000000_harvest_audit_export` (PR #1261, `98a66aba2`).
- 2 pairs edit the text of a row that the other side also touched (PR #1903
  `4f34edc66`, PR #2092 `aeb7c3314`).
- 2 pairs keep a row that the resolver dropped. PR #2096 (`cff55c63a`) keeps a
  second `harvest_llm_ledger` row under another version. PR #2321
  (`590ae46fd`) keeps a row the resolution has no copy of.
- 2 pairs keep both versions of a prose paragraph (PR #1264 `12c9f91a0`,
  PR #2745 `7cc51880b`).

The census add-only test does not predict union safety in this file. A hunk
can add rows only on both sides and still need a renumber.

**`docs/testing/formal-methods.md`, 18 `STALE` pairs.** Most are one proof row
that both sides extend. Union keeps two rows with the same key. For example,
PR #2598 (`5ab9f301a`) gives two `agent_sampling.rs` rows, each with a
different kernel list, where the resolution has one merged row. 15 of the 18 pairs are proof
rows of this kind. 2 keep two versions of the Verus pin paragraph, and 1 keeps
two versions of a model paragraph.

**`formal/verus/src/lib.rs`.** 10 pairs are byte-equal. The one `REORDER` pair
(PR #2595) puts two `mod` lines in the other order. Rust does not depend on
`mod` order.

**Guard diagnostic, added after review, not graded.**
`guard_check.py` applies the logic of
`every_release_migration_is_in_the_upgrade_guide` to each union output. It
takes the migration names from the tree of the merge commit. Of the 12
`STALE` pairs, 7 fail the guard, because the union output lacks the row of a
renumbered or new migration. So those 7 are loud. 5 pass the guard, so they
are silent: PR #1264 `12c9f91a0`, PR #1903 `4f34edc66`, PR #2092 `aeb7c3314`,
PR #2321 `590ae46fd` and PR #2745 `7cc51880b`. The silent rate is 5 of 68
(7.4%), which is also above the 5% line. The one `EXTRA` pair (PR #1596
`a1e89a5db`) fails the guard. The guard run on the five silent pairs reads
the current guard. A guard that differed at the merge date is not modelled.

**Diagnostic, not graded.** The renumbers cluster before the second-precision
migration rule of 2026-09-01. From 2026-09-02, `docs/upgrading/0.5.0.md` has
5 `STALE` pairs of 61 (8.2%). That still exceeds the 5% kill line.

## 🏁 Verdict

- **`docs/upgrading/0.5.0.md`: kill.** `STALE` 17.6% against a 5% line.
  The guard catches some of the residue, not all of it.
  `every_release_migration_is_in_the_upgrade_guide` checks that each migration
  has a row. It reads the rows into a set, so a stale or duplicate row passes
  on its own. A union output that also lacks a needed row fails. The guard
  diagnostic below counts both cases.
- **`docs/testing/formal-methods.md`: kill.** `STALE` 69.2% against a 5% line,
  and agree 30.8% against a 75% line. Its conflicts are row edits, not
  appends.
- **`formal/verus/src/lib.rs`: pursue.** 11 of 11 agree, 0 `STALE`, against a
  90% and 2% line. L0 holds by one pair, so the sample is small. A duplicate
  `mod` line fails to compile (E0428) in the `verus` CI job, so a residue is
  loud.

For the two killed files, the census's other remedy, a fragment directory,
remains. This assay did not test it.

## 💰 Cost to productionize (`formal/verus/src/lib.rs` only)

One line, under one hour:

1. Add `formal/verus/src/lib.rs merge=union` to `.gitattributes`, with a
   comment in the style of the existing entry. Stub 1: confirm that the
   `verus` job runs on each PR that changes this file, so a duplicate `mod`
   fails before merge.
2. Re-run this apparatus on or before 2027-02-16, with the census check, to
   confirm 0 conflicts on the file.

No engine gate applies. The change touches no `*.rs` comment, query,
migration or table.

## 🔬 Reproduce

Run from the repository root. The full fetch is about 1,900 refs.

```sh
git fetch --unshallow origin trunk-dev
git fetch origin '+refs/pull/*/head:refs/remotes/pr/*'
python3 -I docs/assays/apparatus/0020-registry-union-merge/assay.py > results.json
python3 -I docs/assays/apparatus/0020-registry-union-merge/guard_check.py results.json
```

The walk takes about 2.5 minutes. A later fetch adds merges dated after
2026-11-30 to the walk only if `HI` in the script changes.
