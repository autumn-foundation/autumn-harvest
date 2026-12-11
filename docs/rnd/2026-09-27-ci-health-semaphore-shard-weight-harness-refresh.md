# 🚦 Semaphore CI health — refresh the stale shard-weight-drift harness (PR #1703): shard 0, not shard 19, is the real bottleneck

**Status:** harness PR (refresh plus a genuine counting-logic fix). No new
flake or product bug diagnosed this session; `trunk-dev`'s head is green and
the SOURCE-completion hang series (closed 2026-09-25) has no recurrence.
What started as a staleness refresh of a 5-day-stale open PR (#1703) turned
up a real undercounting bug once Codex review checked the harness's row
selection against `ci.yml` itself: shard 0 runs an extra, unconditional
workload (the `linuxpart` osclass) the harness never modeled, so every
prior version — PR #1703's included — under-reported shard 0's total by
196 test executions and missed that it is this job's actual heaviest shard.

## 🎯 Verdict path

Unchanged: `ci.yml`'s `pull_request` trigger against `trunk-dev`,
`test-db-linux` (now 21-shard, Docker-backed Postgres). The `lint` job's
`docs/audits/*.py` checks are the ungated, always-run report layer this
session's change lives in.

## 🌡️ Symptom

The last report in this series (`docs/rnd/2026-09-25-...-series-closed.md`)
flagged PR #1703 (`shard-weight-drift.py`, opened 2026-09-22) as stale: three
days old then, branch `mergeable_state: unknown`, and nothing had re-run its
`--self-test`/`--sweep` against the manifest after the shard rebalance
(11→21, PR #1707) and whatever suites landed since. This session checked: the
PR is still open and unmerged five days on, still un-rebased.

Pulling PR #1703's `shard-weight-drift.py` and running it against today's
checkout surfaces three concrete defects, not just staleness in the
abstract:

1. **The self-test itself now fails.** `enabled_features_for_row("autumn-harvest", "-")`
   asserted `{"db", "unified-dag-execution"}`; the crate's real default
   feature set (read from `crates/autumn-harvest/Cargo.toml`, not hand-copied) is
   now `{"db", "unified-dag-execution", "tls"}` — `tls` was added by
   `f53bb36` (issue #1717, merged 2026-09-24, two days after PR #1703 opened).
   The harness's own production code was never wrong; only the self-test's
   hand-written expected value, which is exactly the kind of fixture that
   goes stale the moment a crate's defaults change and nobody re-runs it.
2. **The findings table is stale, not just old.** Re-running the full script
   against today's manifest (156 `linux` rows, `SEMAPHORE_SHARD_COUNT = 21`)
   finds a completely different set of colliding shards than the 09-22
   report recorded (151 rows, `SEMAPHORE_SHARD_COUNT = 11`). None of the
   seven 09-22 collisions still collide — shard 0's `integration_e2e`/
   `quota_enforcement_tests` pair, the PR's headline example, now land on
   shards 12 and 2 respectively, un-collided. Today's collisions are a
   different set entirely:

   | Shard | Colliding rows (ordinal, weight) |
   |---|---|
   | 4  | `shard_rebalance_db_tests` (88, 112), `workflow_rerun_integration` (151, 68) |
   | 6  | `admission_gate_authoritative` (6, 34), `dispatch_redis` (153, 33) |
   | 8  | `event_partitioning_tests` (29, 155), `rate_limit_bucket_gc_tests` (50, 30) |
   | 10 | `interface_schema_integration` (115, 31), `stall_diagnosis_integration` (136, 79) |
   | 13 | `capability_miss_tests` (13, 46), `pacing_override_integration` (118, 46) |
   | 19 | `backup_verify_tests` (82, 57), `ui_integration` (145, 149) |

   Re-running `--sweep` (N=9..24) against today's manifest confirms the
   PR's core claim still holds under today's data, not just 09-22's: no
   swept count reaches zero heavy-suite collisions; the floor is 4, at
   N=18 and N=20 only. The rebalance (PR #1707) moved the collision, as
   the script's own docstring already predicted it would, rather than
   removing it — this is now demonstrated on two different manifests five
   days apart, not asserted once.

   **This table itself went stale twice in one day (Codex review, this
   PR's second round).** The numbers above were regenerated once already
   earlier on 2026-09-27 (6 collisions became 5, `SEMAPHORE_SHARD_COUNT`
   was still 21 but the specific shards differed from the 09-22 set) —
   and then, before this PR merged, a `trunk-dev` merge landed mid-review
   (issue #1429's Redis dispatch follow-ups grew `dispatch_redis` from 21
   to 33 tests, crossing `HEAVY_THRESHOLD`), adding the shard-6 collision
   above and dropping the sweep floor's N-values from {18, 19, 20, 24} to
   {18, 20}. Both prior versions of this table are visible in this PR's
   own commit history for anyone who wants the demonstration; this report
   carries only the final numbers, from the tree this PR actually merges.
   The lesson is the harness's own thesis proving itself on its own PR: a
   report-only script's findings are a snapshot, correct only as of the
   commit that generated them, and this repository's manifest moves fast
   enough to falsify one within a single review cycle.

3. **A real counting-logic gap, not staleness (Codex review, this PR's
   third round): shard 0's `linuxpart` workload was never counted.**
   `ci.yml`'s `test-db-linux` job runs a second, unconditional step on
   `matrix.shard == 0` only — the whole `linuxpart` osclass (9 rows, the
   partitioned-`harvest_events`-layout re-run from issue #958 AC2),
   sequentially, on top of shard 0's normal `linux`-row allocation. The
   harness never read `linuxpart` rows at all, so every prior run of this
   script (both today's regenerations above, and every number in PR
   #1703) under-reported shard 0's real total by that entire second pass —
   196 test executions as of today's manifest, including a second copy of
   the 120-test `integration_e2e` filter. Fixed by pinning `linuxpart`'s
   weight onto shard 0 unconditionally, independent of
   `SEMAPHORE_SHARD_COUNT` (`linuxpart_rows_in_order()` /
   `shard_report()`'s new `linuxpart_weights` parameter). This changes the
   headline finding, not just a number: shard 0's real total is 316, the
   heaviest shard in the job, not shard 19's previously-reported 269 — and
   shard 0 has its own two-heavy-suite collision now
   (`cross_region_dr_tests` from the `linux` allocation, `integration_e2e`
   from `linuxpart`) that no prior version of this script, including
   PR #1703's, ever surfaced. The final table, from the tree this PR
   merges:

   | Shard | Colliding rows (ordinal, weight) |
   |---|---|
   | 0  | `cross_region_dr_tests` (84, 31), `integration_e2e` (linuxpart, 120) |
   | 4  | `shard_rebalance_db_tests` (88, 112), `workflow_rerun_integration` (151, 68) |
   | 6  | `admission_gate_authoritative` (6, 34), `dispatch_redis` (153, 33) |
   | 8  | `event_partitioning_tests` (29, 155), `rate_limit_bucket_gc_tests` (50, 30) |
   | 10 | `interface_schema_integration` (115, 31), `stall_diagnosis_integration` (136, 79) |
   | 13 | `capability_miss_tests` (13, 46), `pacing_override_integration` (118, 46) |
   | 19 | `backup_verify_tests` (82, 57), `ui_integration` (145, 149) |

   The sweep floor is unchanged in value (4) but not in which counts reach
   it — N=18 and N=20 only, once every shard-0 total in the sweep also
   carries the `linuxpart` addendum.

## 🔍 Diagnosis

Test-vs-product verdict: **neither** — this is not a flake, it's a
report-only static-analysis harness with two distinct defect classes.

The self-test and stale-table issues (1 and 2 above) are a fixture that
drifted out of sync with the live state it inspects, not a logic bug:
`Cargo.toml`'s `default` feature list, and the manifest/shard-count PR
#1703's table was computed from, are both externally-owned state from this
harness's point of view. A self-test or a hand-copied table that snapshots
either will break, or go quietly wrong, the moment that state moves.

The `linuxpart` omission (3 above) is different in kind: a genuine
undercounting bug in the harness's own counting logic, present since PR
#1703's first version and carried into every regeneration of this PR until
Codex's third review round caught it. `ci.yml` runs a real, unconditional
extra workload on shard 0 that the script simply never modeled — this is
not state moving under the script, it is the script never having read the
right input. Both defect classes matter for the same reason: a report-only
harness's whole value is that its numbers can be trusted without re-running
it by hand, and both a stale snapshot and an incomplete model produce a
plausible-looking, wrong number.

Root-cause category for *why nobody caught the first two in 5 days*: the PR
was never merged, so it never ran in `ci.yml`'s `lint` job (which would have
caught the self-test regression the next time any PR touched
`autumn-harvest`'s default features) — an unmerged report-only harness
protects nothing. The `linuxpart` gap is a different category: nobody who
reviewed PR #1703's four prior rounds cross-checked its row-selection logic
(`osclass == "linux"`, one specific string) against every place `ci.yml`
actually invokes `run-suites.sh` for `test-db-linux` — only against the
`row_ordinal` arithmetic within that one selection.

## 🔧 Treatment

This session cannot push to PR #1703's branch (different session's ongoing
work, and this session's own instructions bind it to a different branch), so
rather than leave a second stale review cycle on that PR, this change
re-lands the same harness, corrected, as a fresh PR from this session's own
branch:

1. **Superseded within this same PR (Codex review, round 1 on this PR):**
   the first push here fixed the self-test by adding `"tls"` to its
   hard-coded expected feature set. Codex correctly flagged that as the same
   defect one level down — `main()` runs `self_test()` unconditionally
   (including on every real, non-`--self-test` invocation), so the *next*
   legitimate default-feature change on `autumn-harvest` would break this
   PR's own newly-wired `lint` step the same way `tls` just broke PR #1703's.
   The actual fix, landed second: `self_test()` now redirects the module's
   `REPO_ROOT` to a disposable fixture crate tree (a temp `Cargo.toml` with
   an invented `default = ["alpha", "beta"]`) for the duration of the
   `crate_default_features`/`enabled_features_for_row` assertions, so the
   self-test no longer depends on `autumn-harvest`'s real feature list at
   all — nothing to hand-copy, nothing to go stale.
2. Replaced the docstring's 09-22 findings table and sweep claim with a
   dated update reflecting today's manifest and shard count, regenerated a
   second time after the mid-review `trunk-dev` merge — explicitly marking
   the older tables as historical (kept for the rounds of Codex-review
   corrections to the counting logic they document) rather than a claim
   about current state, so the next session doesn't have to re-discover
   that the numbers moved.
3. **Behavior change, not just a data refresh:** added
   `linuxpart_rows_in_order()` and a `linuxpart_weights` parameter to
   `shard_report()`/`sweep()` so shard 0's total and heavy-collision check
   include the `linuxpart` osclass's weight, pinned to shard 0
   unconditionally rather than assigned by `ordinal % shard_count`. Added
   a `self_test()` case covering the pinning behavior directly (fixed
   shard weights plus a fixed `linuxpart` addendum, asserting the total
   lands on shard 0 regardless of shard count) rather than relying only on
   the full-manifest run to exercise it.
4. Same `ci.yml`/`docs/audits/README.md` wiring PR #1703 proposed: one new
   `lint`-job step, report-only (always exits 0), catalogued.

Items 1 and 2 are a data refresh and a self-test fix; item 3 is a genuine
logic fix to the counting algorithm, found only because Codex's third
review round checked the harness's row selection against `ci.yml` itself
rather than trusting the manifest alone.

**Carried forward again, still not fixed:** the migration-bundle-completeness
gap first named in `docs/rnd/2026-09-24-...-confirmed-fixed.md:254-266` and
re-flagged in the 09-25 closure report. Verified again this session:
`migration_hygiene.rs`'s `no_new_handrolled_migration_bundles_outside_allowlist`
(crates/autumn-harvest/tests/integration/migration_hygiene.rs:533) still only checks
(1) no new file outside `ALLOWED_HANDROLLED_MIGRATION_INCLUDES` reintroduces a
hand-rolled bundle and (2) no allowlisted entry has gone stale — neither
direction diffs an allowlisted bundle's included migrations against the full
`migrations/` directory. This is the actual root cause class behind the
now-closed `integration_e2e.rs:1383` hang (a hand-rolled `INIT_SQL` silently
missing a migration), and it can recur through the same allowlist today. Not
fixed here: it is a real product/test-harness change, one mechanism per PR,
and this session's PR is already the harness refresh above.

## 📊 Measurement

Before (PR #1703's branch, as opened 2026-09-22, run against today's
checkout): `--self-test` fails with an `AssertionError` on
`enabled_features_for_row`; the full run reports shard 0's total as 120 and
shard 19 as the heaviest shard at 269, because `linuxpart` rows are never
read. After (this PR's final commit): `--self-test` passes, including the
new pinning-behavior case; a full run resolves all 156 `linux` rows plus 9
`linuxpart` rows with no unresolved-file warnings, and correctly reports
shard 0's total as 316 (now the actual heaviest shard) with its own
two-heavy-suite collision; `--sweep` completes N=9..24 with every shard-0
total in the sweep carrying the `linuxpart` addendum, and reproduces the
"floor is 4, at N=18/20 only" claim above. `audit-catalog-coverage.py` and
`comment-hygiene.py --base origin/trunk-dev` both pass clean (0 changed
`.rs` files, so comment hygiene is a no-op; the new script is catalogued).
`corpus-link-check.py` exits 0 (its pre-existing local-Windows-path findings
in `docs/plans/2026-06-22-canary-swarm-fixes.md` are unrelated and unchanged
by this diff).

Separately, this session checked `trunk-dev`'s own CI health since the
09-25 closure report: the current head (`8924bfc9`) is green, and the last
15 `pull_request`-event `ci.yml` runs sampled show only `success` or
`cancelled` (superseded-by-a-later-push on the same PR, not a failure)
conclusions — no new `Test DB (linux, *)` failure signature to report.

## 🔬 Reproduce

```sh
# Confirm PR #1703's harness fails its own self-test against today's
# Cargo.toml (fetch its branch, copy the script into place to get
# REPO_ROOT resolution right, run from the repo root):
git fetch origin claude/youthful-mendel-oykopw
git show origin/claude/youthful-mendel-oykopw:docs/audits/shard-weight-drift.py \
  > docs/audits/shard-weight-drift.py
python3 docs/audits/shard-weight-drift.py --self-test   # -> AssertionError

# Confirm the real default feature set has "tls" now:
grep -A3 '^\[features\]' crates/autumn-harvest/Cargo.toml

# After checking out this session's fix instead:
python3 docs/audits/shard-weight-drift.py --self-test   # -> self-test: ok
python3 docs/audits/shard-weight-drift.py                # -> 156+9 rows, shard 0 total 316 (max), 7 collisions, N=21
python3 docs/audits/shard-weight-drift.py --sweep         # -> floor 4 collisions, N=18/20

# Confirm trunk-dev head is green and no new failure signature:
# (via actions_list/list_workflow_runs, event=pull_request, status=completed,
# on ci.yml) — sample the last ~15 runs and grep conclusions for anything
# other than success/cancelled.
```
