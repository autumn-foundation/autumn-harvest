# Pre-registration: `merge=union` on the append registries (assay ledger #20)

> Committed **before** any apparatus or measurement for #20. Nothing in this file
> changes after the first graded run. **Status: registered.**

Registered 2026-11-30 on `trunk-dev` `73fbc7499`. Ledger #17 stays registered and
unrun. It waits for a go-ahead, so this assay takes a different question.

## 🎯 Question

For each of three append registries, does `merge=union` give the same file as
the resolution that a session committed by hand? The measure covers every
recorded merge of `trunk-dev` into a PR branch in which the file conflicted.

The three registries are the ones that finding 2 of the census names:

- `docs/upgrading/0.5.0.md`, the migration table.
- `docs/testing/formal-methods.md`, the proof table.
- `formal/verus/src/lib.rs`, the `mod` list.

**Decision this feeds:** finding 2 of the Keystone census
`docs/rnd/2026-11-16-branch-merge-conflict-census.md`. The census offers two
remedies, `merge=union` in `.gitattributes` or a fragment directory, and names
no rule yet. **Decider:** the repository maintainer, the one human author the
census names, in the PR that implements the choice.

**What changes:** on pursue for a file, one `.gitattributes` line removes its
conflicts, at the cost of one line of config. On kill for a file, union is
unsafe there, and that file needs a fragment directory or nothing.

## 🔍 Prior art

- The census counts conflicted merges per path. It states that 60 of 61
  conflicted hunks in `docs/upgrading/0.5.0.md` add rows only. It does not
  check the other two files, and it does not check the union result against
  the committed resolution.
- `.gitattributes` already sets `merge=union` on
  `.github/ci/integration-suites.txt`. Its header states the failure mode:
  union does not dedupe or sort, so a duplicate or reorder residue is possible.
- `git merge-file --union` documents that it keeps the lines of both sides of
  a conflicted hunk, in order, ours first. So when one side edits or deletes a
  line that the other side also touches, union keeps the old line and the new
  line. That is the silent failure under test.
- The assay ledger has no entry on this question.

## Riskiest assumption first

That the conflicted hunks in these files are add-only at a shared tail. A
hunk in which a side changes an existing row makes union keep a stale row. A
guard may not see it. The apparatus measures this directly, so it runs first
and alone.

## Unit and arms

**Unit:** one (merge commit, registry path) pair. A pair is in the population
when the merge commit is on a PR branch (`refs/pull/*/head`, not on
`trunk-dev`), is dated 2026-08-27 to 2026-11-30, has two parents, and
`git merge-tree --write-tree` of its parents lists the path as a conflict.

- **Control (incumbent):** the default merge. Every pair in the population
  conflicts, by construction. So every pair costs a manual resolution.
- **Arm U (union):** `git merge-file -p --union ours base theirs` on the three
  blobs of the path. `ours` is the first parent, `theirs` the second, `base`
  the merge base of the two parents.
- **Reference:** the blob of the path in the merge commit itself, which is the
  resolution that a session committed.

Each pair is classed by line multiset, after removal of trailing `\r`:

- `EXACT`: the Arm U bytes equal the reference bytes.
- `REORDER`: same line multiset, different order.
- `STALE`: Arm U has a line, or a copy of a line, that the reference does not
  have. This is the silent failure.
- `EXTRA`: not `STALE`, but the reference has lines that Arm U lacks. The
  resolver added content beyond both sides.

A pair is **agree** when it is `EXACT` or `REORDER`.

## ⚖️ Lines (set now, numeric, graded per file)

| line | rule | verdict |
|:--|:--|:--|
| L0 (validity) | the file has at least 10 pairs in the population | else `undetermined` for that file |
| L1 (kill) | `STALE` pairs above 5% of the file's pairs | kill |
| L2 (kill) | agree pairs below 75% of the file's pairs | kill |
| L3 (pursue) | agree pairs at least 90%, **and** `STALE` pairs at most 2% | pursue |

A file that meets no kill line and misses L3 is `undetermined`. Pursue needs L0
and L3. A miss on L1 or L2 is a kill. `EXTRA` pairs count against agree, so a
resolver's extra edit is graded as a union miss. That is conservative on purpose.

## Worst cases (reported, not graded)

- Every `STALE` pair, with the stale lines quoted.
- Pairs whose merge has more than one merge base. Arm U uses the first base,
  so the report counts these and lists their classes.
- An add-only check per pair, as in the census: each conflicted hunk under
  `diff3` in which both sides contain every base line.

## Conditions

- git 2.43.0, Linux x86_64. `trunk-dev` unshallowed. PR heads fetched as
  `+refs/pull/*/head:refs/remotes/pr/*` on 2026-11-30.
- Every pair in the population is graded. None is dropped. A merge reachable
  from more than one PR head counts once.
- Git is deterministic, so one run is enough. The report states that.

## Containment

- Branch `claude/happy-gauss-4pysov`. Apparatus in
  `docs/assays/apparatus/0020-registry-union-merge/`.
- Read-only on git objects. No `.gitattributes` change reaches a commit.
- No production data, no spend, no network beyond `git fetch`.

## Time box and budget

Half a day of wall time from this commit. It does not extend without a written
re-charter.

## Stubs expected

The file guards (`formal_models_coverage`, `migration_hygiene` and others) are
not run on Arm U outputs. A `REORDER` pair may fail an order guard, which is a
loud failure, not a silent one. A rebased branch, and a merge never pushed, are
not visible.
