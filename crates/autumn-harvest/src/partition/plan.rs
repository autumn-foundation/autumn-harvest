//! The large-live-table migration plan.

use super::cohort::cohort_start;
use super::config::EnableOptions;
use super::constants::BOUNDED_RENAME_FN;
use super::constants::DEFAULT_PARTITION;
use super::constants::EXEC_FK_TRIGGER;
use super::constants::LEGACY_PARTITION;
use super::constants::LEGACY_RENAME_SUFFIX;
use super::constants::PARTITION_PREFIX;
use super::create::ts_literal;
use super::enable::bounded_rename_fn_sql;
use super::enable::copy_acl_sql;
use super::plan_guards::dependent_views_guard_sql;
use super::plan_guards::explicit_publications_guard_sql;
use super::plan_guards::index_shape_check_sql;
use super::plan_guards::operator_triggers_guard_sql;
use super::plan_guards::publications_guard_sql;
use super::plan_guards::row_security_guard_sql;
use super::plan_guards::unique_index_guard_sql;
use super::plan_guards::unreplayable_constraints_guard_sql;
use super::sql::cohort_function_sql;
use jiff::Timestamp;

/// One statement of the large-live-table conversion plan.
///
/// The plan exists in exactly one form, this list, and [`migration_plan`]
/// renders it. That makes it *executable*. An earlier revision printed the
/// catalog-driven parts as prose ("emit one line per object from: SELECT
/// format(…)"). An operator who ran the generated file verbatim never renamed
/// the legacy constraints. Step 4 then aborted on `ADD CONSTRAINT
/// harvest_events_pkey`, because the old schema-scoped index still held the
/// name. Everything catalog-driven is a `DO` block now. An integration test
/// runs these steps against a real populated database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStep {
    /// Numbered phase this statement belongs to (1-5), for the rendered script.
    pub phase: u8,
    /// The SQL, without a trailing semicolon.
    pub sql: String,
    /// `true` when the statement cannot run inside a transaction block —
    /// `CREATE INDEX CONCURRENTLY`. Each must be sent on its own.
    pub concurrent: bool,
}

/// The conversion plan for a **large live** `harvest_events`, as executable
/// statements.
///
/// [`enable_partitioning`](super::enable_partitioning) runs the same algorithm in one transaction. That is
/// right for a fresh or small table and wrong for a ten-million-row one. The
/// index builds and the constraint validation would hold `ACCESS EXCLUSIVE`
/// for their whole duration, blocking every append. These steps move both out
/// of the lock window. `CREATE INDEX CONCURRENTLY` builds without blocking
/// reads or writes. `ADD CONSTRAINT … NOT VALID` + `VALIDATE CONSTRAINT` does
/// the full scan under `SHARE UPDATE EXCLUSIVE`. Concurrent readers and
/// writers do not conflict with that lock. Because the constraint is then
/// valid, `ATTACH PARTITION` skips its own verification scan entirely.
///
/// What remains inside the exclusive window is metadata-only: a rename, a
/// `CREATE TABLE`, and the `ATTACH`.
// One ordered list of statements. Splitting it would scatter a runbook that has
// to be read (and executed) top to bottom across helpers that only concatenate.
#[allow(clippy::too_many_lines)]
#[must_use]
pub fn migration_plan_steps(opts: &EnableOptions, now: Timestamp) -> Vec<PlanStep> {
    let width = opts.cohort_width_secs.max(1);
    let lookahead = opts.lookahead_cohorts;
    let lock_ms = opts.lock_timeout.as_millis().max(1);
    let suffix_len = LEGACY_RENAME_SUFFIX.len();
    let cutover_lit = ts_literal(cohort_start(now, width));
    let pk_idx_check =
        index_shape_check_sql(&format!("{LEGACY_PARTITION}_pk_idx"), &["id", "cohort"]);
    let exec_event_idx_check = index_shape_check_sql(
        &format!("{LEGACY_PARTITION}_exec_event_idx"),
        &["workflow_exec_id", "event_id", "cohort"],
    );

    let step = |phase: u8, sql: String| PlanStep {
        phase,
        sql,
        concurrent: false,
    };
    let concurrent = |phase: u8, sql: String| PlanStep {
        phase,
        sql,
        concurrent: true,
    };

    let mut steps = vec![
        // ── 1: refuse outright if the table is already partitioned ────────
        //
        // Re-running the plan after a completed step 4 is not a no-op, it is
        // destructive. Step 3's guard looks for its constraint BY NAME on
        // `harvest_events`. The conversion renamed the legacy constraint onto
        // the legacy partition. So on the new parent the guard finds nothing.
        // It adds `CHECK (cohort < cutover) NOT VALID` to the live partitioned
        // parent. `NOT VALID` skips the scan of existing rows but still
        // enforces the check for NEW ones. Their cohort is at or after the
        // cutover by construction. Every later append fails, on a shard that
        // was working.
        //
        // First, before anything mutates. Repeated inside step 3, because the
        // runbook tells an operator to re-run that step alone after a failed
        // validation.
        step(
            1,
            "DO $harvest_relkind_958$\nBEGIN\n    \
             IF (SELECT c.relkind FROM pg_class c\n          \
             JOIN pg_namespace n ON n.oid = c.relnamespace\n         \
             WHERE c.relname = 'harvest_events'\n           \
             AND n.nspname = current_schema()) = 'p' THEN\n        \
             RAISE EXCEPTION 'harvest #958: harvest_events is already partitioned. This \
             plan converts an ordinary table, and re-running it over a converted one adds \
             the legacy cohort CHECK to the live parent, where NOT VALID still enforces it \
             for new rows and every append then fails. Nothing to do.';\n    \
             END IF;\nEND\n$harvest_relkind_958$;"
                .to_string(),
        ),
        // ── 1: refuse early if logical replication would break ────────────
        //
        // First, before hours of `CONCURRENTLY` index building, because the
        // remedy is one `ALTER PUBLICATION` on the primary. `enable_partitioning`
        // makes the same check in Rust; the scripted path needs its own, since
        // it never calls it. See `incompatible_publications` for why a
        // leaf-publishing publication silently stops the standby.
        step(
            1,
            "DO $harvest_pub_958$\nDECLARE bad text;\nBEGIN\n    \
             SELECT string_agg(DISTINCT t.pubname, ', ') INTO bad\n      \
             FROM pg_publication_tables t\n     \
             WHERE t.schemaname = current_schema()\n       \
             AND t.tablename = 'harvest_events';\n    \
             IF bad IS NOT NULL THEN\n        \
             RAISE EXCEPTION 'harvest #958: harvest_events is published by %. The \
             partitioned layout is not compatible with a flat logical-replication \
             subscriber: leaf partition names the standby has no tables for, and \
             reclamation by DROP TABLE which is never replicated, leaving the standby \
             with dangling events it reports as Incoherent. publish_via_partition_root \
             fixes only the first. Run the partitioned layout on the subscriber too, or \
             drop the publication, before re-running this plan.', bad;\n    \
             END IF;\nEND\n$harvest_pub_958$;"
                .to_string(),
        ),
        // ── 1: refuse early if row security would be silently dropped ─────
        //
        // Same reason as the publication guard, and same phase: before
        // anything mutates. `enable_partitioning` makes this check in Rust;
        // the scripted path needs its own because it never calls it. See
        // `row_security_config` — the swap keeps the grants and loses the
        // policies, so the rows a policy was filtering become readable.
        step(
            1,
            "DO $harvest_rls_958$\nDECLARE pols text; rls bool;\nBEGIN\n    \
             SELECT COALESCE(bool_or(c.relrowsecurity OR c.relforcerowsecurity), false)\n      \
             INTO rls\n      \
             FROM pg_class c\n      \
             JOIN pg_namespace n ON n.oid = c.relnamespace\n     \
             WHERE c.relname = 'harvest_events' AND n.nspname = current_schema();\n    \
             SELECT string_agg(p.polname, ', ' ORDER BY p.polname) INTO pols\n      \
             FROM pg_policy p\n      \
             JOIN pg_class c ON c.oid = p.polrelid\n      \
             JOIN pg_namespace n ON n.oid = c.relnamespace\n     \
             WHERE c.relname = 'harvest_events' AND n.nspname = current_schema();\n    \
             IF rls OR pols IS NOT NULL THEN\n        \
             RAISE EXCEPTION 'harvest #958: harvest_events has row level security              configured (policies: %). Phase 4 replaces it with a table built by CREATE              TABLE ... (LIKE ...), which copies neither the row-security flags nor any              policy, while the owner and grants ARE replayed onto the replacement — so the              same roles would reach a table with row security off and rows a policy had              been filtering would become readable. Drop the policies if obsolete, or              reproduce them on the converted layout by hand, before running this plan.',              COALESCE(pols, 'none, but row security is enabled');\n    \
             END IF;\nEND\n$harvest_rls_958$;"
                .to_string(),
        ),
        // ── 1: refuse early over a unique index missing `cohort` ──────────
        //
        // Same reason and same phase as the guards above.
        // `enable_partitioning` makes this check in Rust; the scripted path
        // needs its own because it never calls it. See
        // `refuse_if_unique_index_without_cohort` — Postgres requires the
        // partition key in every unique index on a partitioned table, and
        // phase 4 replays every captured index verbatim.
        step(1, unique_index_guard_sql("harvest_uniq_958")),
        // ── 1: refuse early over a view depending on harvest_events ───────
        //
        // Same reason and same phase as the guards above.
        // `enable_partitioning` makes this check in Rust; the scripted path
        // needs its own because it never calls it. See `dependent_views`.
        // Postgres tracks a view's dependency by OID, not by name. A
        // dependent view would keep pointing at the renamed relation after
        // phase 4, silently returning fewer rows than it should.
        step(1, dependent_views_guard_sql("harvest_view_958")),
        // ── 1: refuse early over an operator trigger on harvest_events ────
        //
        // Same reason and same phase as the guards above.
        // `enable_partitioning` makes this check in Rust; the scripted path
        // needs its own because it never calls it. See `operator_triggers`.
        // `CREATE TABLE ... (LIKE ...)` does not carry triggers. An operator
        // trigger would stay on the renamed legacy table after phase 4. It
        // would then stop firing for every new row from cutover onward.
        step(1, operator_triggers_guard_sql("harvest_trg_958")),
        // ── 1: refuse early over a constraint not carried by CREATE TABLE
        // ... (LIKE ...) ──────────────────────────────────────────────────
        //
        // Same reason and same phase as the guards above.
        // `enable_partitioning` makes this check in Rust; the scripted path
        // needs its own because it never calls it. See
        // `unreplayable_constraints`. A `CHECK` or foreign-key constraint
        // would stay enforced on the renamed legacy table after phase 4.
        // It would then silently stop applying to any row appended from
        // cutover onward.
        step(
            1,
            unreplayable_constraints_guard_sql("harvest_constraint_958", &cutover_lit),
        ),
        // ── 1: bake the chosen width into the cohort function ─────────────
        step(1, cohort_function_sql(width)),
        // ── 2: the partition-key indexes, built without blocking ──────────
        //
        // A cancelled or failed `CREATE INDEX CONCURRENTLY` leaves the index
        // behind, INVALID. It is the build most likely to be lost, since it
        // runs for hours on the table this plan exists for. `IF NOT EXISTS`
        // then reports success on a re-run without looking at
        // `pg_index.indisvalid`. So the invalid index survives to phase 4.
        // There `ATTACH PARTITION` cannot reuse it, and builds a replacement
        // *while holding the parent-wide exclusive lock*. The window the plan
        // promises is metadata-only becomes a full index build with every
        // append queued behind it.
        //
        // Dropped, not reindexed. A plain `DROP INDEX` on an invalid index is a
        // catalog change with no readers to wait for. The `CONCURRENTLY` build
        // below then rebuilds it without blocking.
        //
        // Matching by schema and name alone selected any invalid index
        // anywhere bearing one of these three reserved names, on any table.
        // An operator's own cancelled concurrent build could share a name. It
        // could sit on an unrelated table. It could sit on the right table
        // with different columns. It could even sit on the right table and
        // columns with different semantics -- non-unique, partial,
        // expression-based, a non-default opclass, descending order, or
        // `NULLS NOT DISTINCT`. The loop below checks all of that per name.
        // `we_created_at_idx_owned_check_sql` applies the same shape rigor
        // before `disable_partitioning` drops that index. A mismatch refuses.
        // It neither silently destroys the unrelated object nor leaves it
        // squatting on the name this plan needs to (re)build under.
        //
        // `NULLS NOT DISTINCT` is checked through `pg_get_indexdef`, not
        // `pg_index.indnullsnotdistinct` directly. See `index_shape_check_sql`
        // for the identical fix. That column does not exist before
        // `PostgreSQL` 15, and `docs/partitioned-events.md` still supports 14.
        // A literal reference would fail this `DO` block to parse on every
        // supported-14 deployment, even one with no invalid index at all.
        //
        // The shape checks also look at the access method. Every reserved
        // name here is built as a btree. Take an operator's own failed
        // `CREATE INDEX CONCURRENTLY ... USING hash` at the same reserved
        // name, over the same columns. It can still pass every other check.
        // A hash opclass can be the default one too, and hash carries no sort
        // options, so `indoption` is all zero regardless. Left unchecked, this
        // loop would drop that operator's index and replace it with harvest's
        // own btree. That is the "destroy the unrelated object" outcome the
        // rest of this shape rigor refuses.
        step(2, "BEGIN".to_string()),
        step(2, format!("SET LOCAL lock_timeout = '{lock_ms}ms'")),
        step(
            2,
            format!(
                "DO $harvest_reindex_958$\nDECLARE idx record; ok boolean;\nBEGIN\n    \
                 FOR idx IN SELECT c.oid AS idxoid, c.relname AS n, t.relname AS tbl,\n                            \
                 i.indrelid AS reloid, i.indkey AS indkey, i.indnkeyatts AS nkeyatts,\n                            \
                 i.indnatts AS natts, i.indisunique AS uniq,\n                            \
                 i.indpred AS pred, i.indexprs AS exprs, i.indclass AS opclasses,\n                            \
                 i.indoption AS opts, c.relam AS relam\n                       \
                 FROM pg_class c\n                \
                 JOIN pg_index i ON i.indexrelid = c.oid\n                \
                 JOIN pg_namespace n2 ON n2.oid = c.relnamespace\n               \
                 JOIN pg_class t ON t.oid = i.indrelid\n               \
                 WHERE n2.nspname = current_schema() AND NOT i.indisvalid\n                 \
                 AND c.relname IN ('{LEGACY_PARTITION}_pk_idx',\n                                   \
                 '{LEGACY_PARTITION}_exec_event_idx',\n                                   \
                 'idx_harvest_we_created_at')\n    \
                 LOOP\n        \
                 ok := idx.pred IS NULL AND idx.exprs IS NULL\n              \
                 AND idx.relam = (SELECT oid FROM pg_am WHERE amname = 'btree')\n              \
                 AND NOT EXISTS (SELECT 1 FROM unnest(idx.opclasses) AS oc(opclass)\n                             \
                 JOIN pg_opclass op ON op.oid = oc.opclass WHERE NOT op.opcdefault)\n              \
                 AND NOT EXISTS (SELECT 1 FROM unnest(idx.opts) AS o(bits) WHERE bits <> 0);\n        \
                 IF idx.n = '{LEGACY_PARTITION}_pk_idx' THEN\n            \
                 ok := ok AND idx.tbl = 'harvest_events' AND idx.uniq\n                  \
                 AND pg_get_indexdef(idx.idxoid) NOT ILIKE '%NULLS NOT DISTINCT%'\n                  \
                 AND idx.nkeyatts = 2 AND idx.natts = 2\n                  \
                 AND (SELECT array_agg(a.attname::text ORDER BY k)\n                         \
                 FROM generate_series(0, 1) k\n                         \
                 JOIN pg_attribute a ON a.attrelid = idx.reloid AND a.attnum = idx.indkey[k]\n                      \
                 ) = ARRAY['id', 'cohort'];\n        \
                 ELSIF idx.n = '{LEGACY_PARTITION}_exec_event_idx' THEN\n            \
                 ok := ok AND idx.tbl = 'harvest_events' AND idx.uniq\n                  \
                 AND pg_get_indexdef(idx.idxoid) NOT ILIKE '%NULLS NOT DISTINCT%'\n                  \
                 AND idx.nkeyatts = 3 AND idx.natts = 3\n                  \
                 AND (SELECT array_agg(a.attname::text ORDER BY k)\n                         \
                 FROM generate_series(0, 2) k\n                         \
                 JOIN pg_attribute a ON a.attrelid = idx.reloid AND a.attnum = idx.indkey[k]\n                      \
                 ) = ARRAY['workflow_exec_id', 'event_id', 'cohort'];\n        \
                 ELSIF idx.n = 'idx_harvest_we_created_at' THEN\n            \
                 ok := ok AND idx.tbl = 'harvest_workflow_executions' AND NOT idx.uniq\n                  \
                 AND idx.nkeyatts = 1 AND idx.natts = 1\n                  \
                 AND idx.indkey[0] = (SELECT a.attnum FROM pg_attribute a\n                                        \
                 WHERE a.attrelid = 'harvest_workflow_executions'::regclass\n                                          \
                 AND a.attname = 'created_at');\n        \
                 ELSE\n            \
                 ok := false;\n        \
                 END IF;\n        \
                 IF ok THEN\n            \
                 EXECUTE format('DROP INDEX %I', idx.n);\n        \
                 ELSE\n            \
                 RAISE EXCEPTION 'harvest #958: an invalid index named % exists on %, not \
the table or shape this plan expects to (re)build under that reserved name. Drop it (or \
rename it) by hand, then re-run this plan.', idx.n, idx.tbl;\n        \
                 END IF;\n    \
                 END LOOP;\nEND\n$harvest_reindex_958$;"
            ),
        ),
        step(2, "COMMIT".to_string()),
        concurrent(
            2,
            format!(
                "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {LEGACY_PARTITION}_pk_idx\n    \
                 ON harvest_events (id, cohort)"
            ),
        ),
        concurrent(
            2,
            format!(
                "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS \
                 {LEGACY_PARTITION}_exec_event_idx\n    \
                 ON harvest_events (workflow_exec_id, event_id, cohort)"
            ),
        ),
        // The sweeper's tier-1 drop gate. It is on `harvest_workflow_executions`,
        // the busiest table in the schema. So the concurrent form is not
        // optional here. A plain build holds SHARE for its duration, and every
        // insert, state update and retention delete waits behind it.
        //
        // Unlike `enable_sql`, this step does not stamp
        // `WE_CREATED_AT_IDX_OWNERSHIP_TAG`. `CREATE INDEX CONCURRENTLY`
        // must run alone, outside any transaction. It cannot also check
        // pre-existence and conditionally tag in one atomic step the way
        // `enable_sql`'s single transaction does. An index this plan
        // builds is therefore never dropped by `disable_partitioning`,
        // which requires the tag. That is the safe default. Leaving the
        // index behind costs an operator one manual `DROP INDEX`.
        // Dropping an untagged index on a guess could destroy one of
        // theirs instead.
        concurrent(
            2,
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_harvest_we_created_at\n    \
             ON harvest_workflow_executions (created_at)"
                .to_string(),
        ),
        // ── 3: pre-validate so ATTACH skips its own scan ──────────────────
        //
        // Both statements carry a bounded lock wait, and neither may be run
        // bare. `NOT VALID` skips the table scan but still takes
        // `ACCESS EXCLUSIVE` to write the catalog row. `VALIDATE` takes
        // `SHARE UPDATE EXCLUSIVE`. Behind one idle-in-transaction reader,
        // either request queues. Postgres queues lock requests in order, so
        // every append that arrives after it queues behind the ALTER. That is
        // the opposite of what this phase is for. It exists so the
        // conversion's expensive work happens with the shard *online*. Failing
        // fast leaves the operator a bounded, retryable error instead.
        step(3, "BEGIN".to_string()),
        step(3, format!("SET LOCAL lock_timeout = '{lock_ms}ms'")),
        // Guarded, not bare. This phase is TWO transactions, and the half-done
        // state is reachable by design. The constraint lands, then the
        // validation scan hits its bounded lock wait and rolls back. The
        // runbook's answer is "clear the blocker and re-run step 3". An
        // unconditional ADD CONSTRAINT fails with `duplicate_object` before
        // the validation is retried. Bounding the lock wait would then trade a
        // hang for a dead end. Regenerating the plan does not help, since it
        // bakes in the same constraint name.
        step(
            3,
            format!(
                "DO $harvest_cohort_ck_958$\nBEGIN\n    \
                 IF (SELECT c.relkind FROM pg_class c\n          \
                 JOIN pg_namespace n ON n.oid = c.relnamespace\n         \
                 WHERE c.relname = 'harvest_events'\n           \
                 AND n.nspname = current_schema()) = 'p' THEN\n        \
                 RAISE EXCEPTION 'harvest #958: harvest_events is already partitioned; \
                 adding the legacy cohort CHECK to the live parent would make every \
                 append fail. Nothing to do.';\n    \
                 END IF;\n    \
                 IF NOT EXISTS (SELECT 1 FROM pg_constraint\n                    \
                 WHERE conname = '{LEGACY_PARTITION}_cohort_ck'\n                      \
                 AND conrelid = 'harvest_events'::regclass) THEN\n        \
                 ALTER TABLE harvest_events\n            \
                 ADD CONSTRAINT {LEGACY_PARTITION}_cohort_ck\n            \
                 CHECK (cohort < {cutover_lit}) NOT VALID;\n    \
                 END IF;\nEND\n$harvest_cohort_ck_958$;"
            ),
        ),
        step(3, "COMMIT".to_string()),
        // A separate transaction, deliberately: the whole point of `NOT VALID`
        // is that the scan below happens outside the window that added the
        // constraint.
        step(3, "BEGIN".to_string()),
        step(3, format!("SET LOCAL lock_timeout = '{lock_ms}ms'")),
        step(
            3,
            format!("ALTER TABLE harvest_events VALIDATE CONSTRAINT {LEGACY_PARTITION}_cohort_ck"),
        ),
        step(3, "COMMIT".to_string()),
        // ── 4: THE WINDOW — one transaction, metadata only ────────────────
        step(4, "BEGIN".to_string()),
        step(4, format!("SET LOCAL lock_timeout = '{lock_ms}ms'")),
        // The recheck below is only as good as the lock it
        // runs under. `BEGIN` and `SET LOCAL` take no lock on
        // `harvest_events` at all. Every statement up to this point is a
        // plain catalog read, ACCESS SHARE at most. Without this explicit
        // `LOCK TABLE`, a concurrent `CREATE VIEW` could still commit
        // after the recheck. It could still commit before the actual
        // rename several steps below. That is exactly the race being
        // closed. Taking ACCESS EXCLUSIVE here, once, makes every
        // catalog read for the rest of this transaction see a state
        // that cannot change before the rename commits. That covers the
        // recheck, the phase-2 completeness assertion, and the
        // index-definition capture alike.
        step(
            4,
            "LOCK TABLE harvest_events IN ACCESS EXCLUSIVE MODE".to_string(),
        ),
        // Phase 1's unique-index check has the identical
        // hours-long gap to phase 4's rename. An operator could add a
        // compatible-looking constraint-backed unique index in that gap.
        // It would pass phase 1 clean, and still have it silently dropped
        // by `capture_index_defs` at phase 4. Recheck it too, under the
        // same lock.
        step(4, unique_index_guard_sql("harvest_uniq_cutover_958")),
        // Phase 1's dependent-view check ran hours before
        // this window, under this plan's online path. A view created (or
        // repointed) at `harvest_events` in that gap would pass phase 1
        // clean, then silently go stale after the rename below anyway.
        // Re-run the identical check now, holding the lock this phase
        // actually converts under, so the state being checked is the
        // state being converted.
        step(4, dependent_views_guard_sql("harvest_view_cutover_958")),
        // Phase 1's trigger check has the identical gap
        // the view recheck above just closed. Recheck it too, under the
        // same lock.
        step(4, operator_triggers_guard_sql("harvest_trg_cutover_958")),
        // Phase 1's constraint check has the identical gap
        // the view and trigger rechecks above just closed. Recheck it too,
        // under the same lock.
        step(
            4,
            unreplayable_constraints_guard_sql("harvest_constraint_cutover_958", &cutover_lit),
        ),
        // This in-lock block rechecked unique indexes,
        // views and triggers, but not row security or publications.
        // Those are phase 1's other two guards, with the identical
        // hours-long gap. Recheck both too, under the same lock.
        step(4, row_security_guard_sql("harvest_rls_cutover_958")),
        step(4, publications_guard_sql("harvest_pub_cutover_958")),
        // Still before anything renames, so a plan resumed over a lost
        // phase-2 build aborts before it has renamed anything. Without it,
        // `ATTACH PARTITION` below discovers the missing index only once the
        // exclusive lock is held, and builds it there.
        //
        // Checks SHAPE, not just name and `indisvalid` (issue #1270 item
        // 11). An operator's own pre-existing, valid index can happen to
        // hold one of these two fixed names. That makes phase 2's
        // `IF NOT EXISTS` skip building the real one. This assertion must
        // not count that impostor as ready.
        step(
            4,
            format!(
                "DO $harvest_assert_958$\nDECLARE n int;\nBEGIN\n    \
                 SELECT count(*) INTO n FROM pg_class c\n      \
                 JOIN pg_index i ON i.indexrelid = c.oid\n      \
                 JOIN pg_namespace ns ON ns.oid = c.relnamespace\n     \
                 WHERE ns.nspname = current_schema() AND i.indisvalid\n       \
                 AND i.indrelid = 'harvest_events'::regclass\n       \
                 AND ({pk_idx_check} OR {exec_event_idx_check});\n    \
                 IF n <> 2 THEN\n        \
                 RAISE EXCEPTION 'harvest #958: phase 2 left % of 2 valid, correctly-shaped \
                 indexes on harvest_events. ATTACH PARTITION would build the missing one \
                 while holding ACCESS EXCLUSIVE. Re-run phase 2, then this window.', n;\n    \
                 END IF;\nEND\n$harvest_assert_958$;"
            ),
        ),
        // Captured BEFORE the rename, so each definition still names
        // `harvest_events` and replays verbatim onto the new parent. The two
        // indexes built in step 2 are excluded: replaying them would duplicate
        // the constraint indexes added below.
        step(
            4,
            format!(
                "CREATE TEMP TABLE harvest_events_idx_defs ON COMMIT DROP AS\n  \
                 SELECT pg_get_indexdef(i.indexrelid) AS def\n    \
                 FROM pg_index i\n    \
                 JOIN pg_class c ON c.oid = i.indrelid\n    \
                 JOIN pg_namespace n ON n.oid = c.relnamespace\n   \
                 WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()\n     \
                 AND NOT EXISTS (SELECT 1 FROM pg_constraint con\n                      \
                 WHERE con.conindid = i.indexrelid)\n     \
                 AND c.oid <> 0\n     \
                 AND i.indexrelid::regclass::text NOT IN\n         \
                 ('{LEGACY_PARTITION}_pk_idx', '{LEGACY_PARTITION}_exec_event_idx')"
            ),
        ),
        step(
            4,
            "ALTER SEQUENCE harvest_events_id_seq OWNED BY NONE".to_string(),
        ),
        step(
            4,
            format!("ALTER TABLE harvest_events RENAME TO {LEGACY_PARTITION}"),
        ),
        // Renaming a table renames neither its indexes nor its constraints.
        // Without this, the new parent cannot reclaim their schema-scoped
        // names, and `ADD CONSTRAINT harvest_events_pkey` below aborts.
        //
        // The rename target is never a bare `obj.n || suffix`. See
        // `bounded_rename_fn_sql` for why that silently fails to free a name
        // already at Postgres's 63-byte identifier limit. It also explains
        // how the safe name is computed instead. `CREATE FUNCTION` is valid
        // as its own top-level statement here, unlike in `enable_sql`'s
        // single `DO` block. So it is its own step here, dropped again once
        // the rename loop is done.
        step(4, bounded_rename_fn_sql()),
        step(
            4,
            format!(
                "DO $harvest_rename_958$\nDECLARE\n    \
                 obj record;\n    \
                 renamed text;\n    \
                 renamed_fkey text;\n    \
                 renamed_pkey text;\n    \
                 renamed_uniq text;\n\
                 BEGIN\n    \
                 FOR obj IN SELECT conname AS n FROM pg_constraint\n                \
                 WHERE conrelid = '{LEGACY_PARTITION}'::regclass\n                  \
                 AND right(conname, {suffix_len}) <> '{LEGACY_RENAME_SUFFIX}'\n    \
                 LOOP\n        \
                 renamed := {BOUNDED_RENAME_FN}('constraint', '{LEGACY_PARTITION}'::regclass,\n                            \
                 obj.n, '{LEGACY_RENAME_SUFFIX}');\n        \
                 -- Review finding: the DROPs below used to assume this\n        \
                 -- always returns `obj.n || '{LEGACY_RENAME_SUFFIX}'`. It does\n        \
                 -- not when that name is already taken -- an operator's own\n        \
                 -- constraint could happen to be named\n        \
                 -- `harvest_events_pkey{LEGACY_RENAME_SUFFIX}`, for one -- in\n        \
                 -- which case the function disambiguates to a different\n        \
                 -- name. A hard-coded DROP would then remove that unrelated\n        \
                 -- operator constraint and leave the actual renamed original\n        \
                 -- in place, so ATTACH PARTITION later fails on more than one\n        \
                 -- primary key. Capturing the real returned name here, per\n        \
                 -- built-in constraint, is what the DROPs below actually\n        \
                 -- target.\n        \
                 IF obj.n = 'harvest_events_workflow_exec_id_fkey' THEN\n            \
                 renamed_fkey := renamed;\n        \
                 ELSIF obj.n = 'harvest_events_pkey' THEN\n            \
                 renamed_pkey := renamed;\n        \
                 ELSIF obj.n = 'harvest_events_workflow_exec_id_event_id_key' THEN\n            \
                 renamed_uniq := renamed;\n        \
                 END IF;\n        \
                 EXECUTE format('ALTER TABLE {LEGACY_PARTITION} RENAME CONSTRAINT %I TO %I',\n                       \
                 obj.n, renamed);\n    \
                 END LOOP;\n    \
                 FOR obj IN SELECT indexname AS n FROM pg_indexes\n                \
                 WHERE schemaname = current_schema() AND tablename = '{LEGACY_PARTITION}'\n                  \
                 AND right(indexname, {suffix_len}) <> '{LEGACY_RENAME_SUFFIX}'\n    \
                 LOOP\n        \
                 EXECUTE format('ALTER INDEX %I RENAME TO %I', obj.n,\n                       \
                 {BOUNDED_RENAME_FN}('index', NULL, obj.n, '{LEGACY_RENAME_SUFFIX}'));\n    \
                 END LOOP;\n    \
                 -- The FK's ON DELETE CASCADE is the delete storm being\n    \
                 -- eliminated; its insert-time half lives on in the trigger\n    \
                 -- below. The old PK and unique constraint must go too:\n    \
                 -- ATTACH propagates the parent's, and a table may have only\n    \
                 -- one primary key. Dropped by the captured name, not a\n    \
                 -- hard-coded guess -- see the review finding above. `NULL`\n    \
                 -- means the original never existed, so there is nothing to\n    \
                 -- drop.\n    \
                 IF renamed_fkey IS NOT NULL THEN\n        \
                 EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I',\n                       \
                 renamed_fkey);\n    \
                 END IF;\n    \
                 IF renamed_pkey IS NOT NULL THEN\n        \
                 EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I',\n                       \
                 renamed_pkey);\n    \
                 END IF;\n    \
                 IF renamed_uniq IS NOT NULL THEN\n        \
                 EXECUTE format('ALTER TABLE {LEGACY_PARTITION} DROP CONSTRAINT %I',\n                       \
                 renamed_uniq);\n    \
                 END IF;\nEND\n$harvest_rename_958$"
            ),
        ),
        step(
            4,
            format!("DROP FUNCTION {BOUNDED_RENAME_FN}(text, oid, text, text)"),
        ),
        step(
            4,
            format!(
                "CREATE TABLE harvest_events\n    \
                 (LIKE {LEGACY_PARTITION} INCLUDING DEFAULTS INCLUDING COMMENTS \
                 INCLUDING STORAGE)\n    PARTITION BY RANGE (cohort)"
            ),
        ),
        // `LIKE` copies no owner and no ACLs — see `copy_acl_sql`.
        step(4, copy_acl_sql(LEGACY_PARTITION, "harvest_events")),
        // WITHOUT THIS every new row keeps the `-infinity` sentinel and lands
        // in the legacy partition forever, which looks fine until nothing is
        // ever droppable. `clock_timestamp()`, not `now()`: `now()` is
        // transaction START time, so a long transaction begun before a cohort
        // boundary would stamp the previous, already-closed cohort.
        step(
            4,
            "ALTER TABLE harvest_events\n    \
             ALTER COLUMN cohort SET DEFAULT harvest_event_cohort(clock_timestamp())"
                .to_string(),
        ),
        step(
            4,
            "ALTER TABLE harvest_events\n    \
             ADD CONSTRAINT harvest_events_pkey PRIMARY KEY (id, cohort)"
                .to_string(),
        ),
        step(
            4,
            "ALTER TABLE harvest_events\n    \
             ADD CONSTRAINT harvest_events_workflow_exec_id_event_id_key\n    \
             UNIQUE (workflow_exec_id, event_id, cohort)"
                .to_string(),
        ),
        step(
            4,
            "DO $harvest_idx_958$\nDECLARE d text;\nBEGIN\n    \
             FOR d IN SELECT def FROM harvest_events_idx_defs LOOP\n        \
             EXECUTE d;\n    END LOOP;\nEND\n$harvest_idx_958$"
                .to_string(),
        ),
        step(
            4,
            "ALTER SEQUENCE harvest_events_id_seq OWNED BY harvest_events.id".to_string(),
        ),
        // Validate-only: a BEFORE ROW trigger on a partitioned table must not
        // touch the partition key, because routing has already happened when it
        // fires. It also enforces `(workflow_exec_id, event_id)` uniqueness
        // ACROSS partitions, which the constraint above can only do within one.
        step(
            4,
            format!(
                "CREATE TRIGGER {EXEC_FK_TRIGGER} BEFORE INSERT ON harvest_events\n    \
                 FOR EACH ROW EXECUTE FUNCTION harvest_events_require_execution()"
            ),
        ),
        // Issue #1817: `LIKE` copies no triggers. Install the append-only
        // guard on the new parent. Postgres clones it onto each partition.
        step(4, crate::append_only::create_guard_trigger_sql()),
        // Issue #2259: and the entity projection trigger.
        step(4, crate::entity_state::create_projection_trigger_sql()),
        // And the external outbox trigger.
        step(4, crate::external_outbox::create_projection_trigger_sql()),
        step(
            4,
            format!("CREATE TABLE {DEFAULT_PARTITION} PARTITION OF harvest_events DEFAULT"),
        ),
        // ATTACH clones the parent's guard, and fails if the legacy table
        // still has its own copy under the same name.
        step(
            4,
            format!(
                "DROP TRIGGER IF EXISTS {} ON {LEGACY_PARTITION}",
                crate::append_only::GUARD_TRIGGER
            ),
        ),
        step(
            4,
            format!(
                "DROP TRIGGER IF EXISTS {} ON {LEGACY_PARTITION}",
                crate::entity_state::PROJECTION_TRIGGER
            ),
        ),
        step(
            4,
            format!(
                "DROP TRIGGER IF EXISTS {} ON {LEGACY_PARTITION}",
                crate::external_outbox::PROJECTION_TRIGGER
            ),
        ),
        step(
            4,
            format!(
                "ALTER TABLE harvest_events ATTACH PARTITION {LEGACY_PARTITION}\n    \
                 FOR VALUES FROM (MINVALUE) TO ({cutover_lit})"
            ),
        ),
        // The write window, created here, not left to the first retention
        // tick. It is metadata-only. Deferring it would send every append for
        // up to a tick interval into the DEFAULT partition. Its drain then
        // holds ACCESS EXCLUSIVE while it moves them back. That is the append
        // stall this change exists to avoid.
        step(
            4,
            format!(
                "DO $harvest_window_958$\nDECLARE lo timestamptz; hi timestamptz; step int;\n\
                 BEGIN\n    FOR step IN 0..{lookahead} LOOP\n        \
                 lo := harvest_event_cohort(now() + (step * {width}) * interval '1 second');\n        \
                 hi := lo + ({width} * interval '1 second');\n        \
                 EXECUTE format(\n            \
                 'CREATE TABLE IF NOT EXISTS %I PARTITION OF harvest_events \
                 FOR VALUES FROM (%L) TO (%L)',\n            \
                 '{PARTITION_PREFIX}' || to_char(lo AT TIME ZONE 'UTC', 'YYYYMMDDHH24MISS'),\n            \
                 lo, hi);\n    END LOOP;\nEND\n$harvest_window_958$"
            ),
        ),
        step(4, "COMMIT".to_string()),
    ];

    // Issue #1270 item 7: `enable_partitioning` honours
    // `allow_incompatible_publications` for the same guard. This scripted
    // path must too. Otherwise an operator could use the override on a
    // small table (`enable`) but not on a large one (`plan`). That operator
    // has done the supported thing: brought the subscriber onto the
    // partitioned layout with `publish_via_partition_root = true`. `plan`
    // is the only path large deployments are told to use. The tag is
    // unique to this one `DO` block, so matching on it cannot touch any
    // other step.
    //
    // The phase-4 cutover recheck of the same guard needs the identical
    // override. An operator who has already accepted the risk at phase
    // 1 would otherwise still have the plan refuse hours later. That
    // refusal would land at the lock window, over the same publication.
    //
    // Narrowed to `explicit_publications_guard_sql`, not
    // removed. An explicit `FOR TABLE harvest_events` publication is
    // pinned to that relation's OID, so it does not follow the rename
    // phase 4 performs. `allow_incompatible_publications` documents a
    // `FOR ALL TABLES` publication -- which resolves by name, and so
    // covers the new parent automatically -- as the supported
    // configuration. It cannot cover the explicit-membership case, so
    // this guard still has to fire for that case even with the override
    // set.
    if opts.allow_incompatible_publications {
        for s in &mut steps {
            if s.sql.contains("$harvest_pub_958$") {
                s.sql = explicit_publications_guard_sql("harvest_pub_958");
            } else if s.sql.contains("$harvest_pub_cutover_958$") {
                s.sql = explicit_publications_guard_sql("harvest_pub_cutover_958");
            }
        }
    }
    steps
}

/// Render the operator-run conversion script for a **large live**
/// `harvest_events`.
///
/// Every statement comes from [`migration_plan_steps`]. So the script an
/// operator runs and the statements CI executes are the same list. The plan
/// cannot drift into prose that looks like SQL but does nothing.
///
/// Steps 1–3 are online and may take a long time on a large table. Only step 4
/// takes `ACCESS EXCLUSIVE`, and everything it does is metadata-only, so it is
/// a seconds-long window rather than a scan.
#[must_use]
pub fn migration_plan(opts: &EnableOptions, now: Timestamp) -> String {
    let width = opts.cohort_width_secs.max(1);
    let cutover_lit = ts_literal(cohort_start(now, width));
    let mut out = format!(
        r"-- ────────────────────────────────────────────────────────────────
-- harvest_events -> partitioned layout (issue #958), LARGE LIVE TABLE
--
-- `harvest partition enable` runs the same algorithm in ONE transaction,
-- which is right for a fresh or small table and wrong for a
-- ten-million-row one: the index builds and the constraint validation
-- would hold ACCESS EXCLUSIVE for their whole duration, blocking every
-- append. This script moves both out of the lock window.
--
-- Steps 1-3 are ONLINE: they hold no lock that blocks appends, and may
-- take a long time on a large table. Only step 4 takes ACCESS EXCLUSIVE,
-- and everything it does is metadata-only.
--
-- Run the CREATE INDEX CONCURRENTLY statements in step 2 ONE AT A TIME:
-- CONCURRENTLY cannot run inside a transaction block, so a client that
-- wraps a whole file in one transaction will reject them.
--
-- Recheck the cutover ({cutover_lit}) before running step 3. It was
-- computed when this script was generated. A STALE (older) cutover is
-- safe -- every pre-conversion row carries the `-infinity` sentinel, so
-- all of them still fall inside the legacy range -- but it leaves the
-- cohorts between then and now with no partition, so their rows land in
-- the DEFAULT partition until maintenance drains them. To avoid that,
-- regenerate this script (or substitute `SELECT harvest_event_cohort(now());`)
-- immediately before step 3. A cutover in the FUTURE is NOT safe: rows
-- appended after the swap would fall inside a partition meant to be sealed.
--
-- Rollback: until step 4 commits, nothing is committed but two extra
-- indexes and one CHECK constraint, all droppable with no downtime.
-- ────────────────────────────────────────────────────────────────
"
    );
    let mut last_phase = 0u8;
    for st in migration_plan_steps(opts, now) {
        if st.phase != last_phase {
            out.push_str(match st.phase {
                1 => "\n-- Step 1 (online). Bake the chosen cohort width into the cohort function.\n",
                2 => "\n-- Step 2 (online, may take a while). Build the two indexes the parent's\n\
                      -- partition-key-bearing PRIMARY KEY and UNIQUE constraints require.\n\
                      -- Run each on its own: CONCURRENTLY cannot run in a transaction block.\n",
                3 => "\n-- Step 3 (online). Pre-validate the range constraint so ATTACH PARTITION in\n\
                      -- step 4 skips its own full-table verification scan. ADD ... NOT VALID\n\
                      -- takes a brief lock; VALIDATE does the scan under SHARE UPDATE EXCLUSIVE,\n\
                      -- which concurrent readers and writers do not conflict with.\n",
                _ => "\n-- Step 4 (THE WINDOW: ACCESS EXCLUSIVE, metadata-only). One transaction:\n\
                      -- if anything fails, nothing changed.\n",
            });
            last_phase = st.phase;
        }
        out.push_str(&st.sql);
        out.push_str(";\n");
    }
    out.push_str(
        "\n-- Step 5 (online). Let the engine take over: it pre-creates the lookahead\n\
         -- window, drains the DEFAULT partition and sweeps droppable cohorts on every\n\
         -- retention tick. Nothing further is required of the operator, and no cron\n\
         -- job needs to exist.\n--   harvest partition status --shard <dsn>\n",
    );
    out
}
