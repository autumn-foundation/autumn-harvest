//! Names, widths and sweep reasons of the partitioned layout.

/// Default cohort width: one UTC day.
///
/// A typical retention horizon then yields a live partition count in the low
/// tens. That is small enough to keep the non-pruning read path cheap. It is
/// large enough that a retention pass drops whole days, not thousands of
/// slivers.
pub const DEFAULT_COHORT_WIDTH_SECS: i64 = 86_400;

/// How many cohorts beyond the current one the engine keeps pre-created.
///
/// Every live partition costs on the read path. History reads filter on
/// `workflow_exec_id`, not `cohort`, so each one probes every partition. So
/// the window is sized for resilience, not generosity. At the default hourly
/// tick and daily cohorts, maintenance must be down for three days before an
/// append can reach an uncovered cohort. Even then the `DEFAULT` partition
/// catches it, and the append does not fail.
pub const DEFAULT_LOOKAHEAD_COHORTS: u32 = 3;

/// Smallest accepted cohort width: one hour, matching the retention janitor's
/// default tick interval.
///
/// Not an arbitrary floor. Coverage created per tick is
/// `width × (lookahead + 1)`. A width far below the tick interval leaves the
/// write window uncovered for most of every hour. Every append then goes to
/// the `DEFAULT` partition. Its drain holds `ACCESS EXCLUSIVE` while it moves
/// an hour of events. That is the append stall this change exists to avoid.
/// Narrower widths also multiply the partition count, and every non-pruning
/// read probes every partition. They give no reclamation granularity that an
/// operator can use.
pub const MIN_COHORT_WIDTH_SECS: i64 = 3_600;

/// Largest accepted cohort width (365 days).
pub const MAX_COHORT_WIDTH_SECS: i64 = 86_400 * 365;

/// The catch-all partition. Always present, normally empty.
///
/// An append whose cohort has no partition lands here instead of failing with
/// `no partition of relation found`, which would stall a live workflow on a
/// maintenance gap.
pub const DEFAULT_PARTITION: &str = "harvest_events_p_default";

/// The pre-cutover partition holding every row that existed before
/// partitioning was enabled.
pub const LEGACY_PARTITION: &str = "harvest_events_legacy";

/// Name prefix shared by every cohort partition.
pub const PARTITION_PREFIX: &str = "harvest_events_p_";

/// Suffix appended to the legacy table's own indexes and constraints so the
/// new parent can reuse their original names.
pub(super) const LEGACY_RENAME_SUFFIX: &str = "__pre958";

/// A POSIX regex matching `pg_get_constraintdef`'s rendering of harvest's own
/// `{LEGACY_PARTITION}_cohort_ck` (`CHECK (cohort < cutover) NOT VALID`).
///
/// Name, type, table and column alone do not identify
/// harvest's own generated check. An operator's own `CHECK` on `cohort`
/// could reuse the exact reserved name with a different expression --
/// enforcing, say, a floor rather than a ceiling. Matching the rendered
/// definition itself closes that gap. The cutover literal varies per
/// conversion, so only its shape is pinned. `NOT VALID` is optional: it
/// disappears once [`enable_sql`] validates the constraint, in the same
/// transaction that adds it.
///
/// SQL-quoted for direct interpolation into a single-quoted string
/// literal (`''` doubles each literal quote) -- every call site embeds
/// it inside one via `format!`.
///
/// Its only remaining caller, [`unreplayable_constraints`], is gated
/// the same way: an exact-cutover comparison replaced it everywhere a
/// caller already knows the real value. See
/// [`expected_cohort_ck_def_sql`] for that half.
#[cfg(feature = "db")]
pub(super) const LEGACY_COHORT_CK_DEF_RE: &str =
    r"^CHECK \(\(cohort < ''[^'']+''::timestamp with time zone\)\)( NOT VALID)?$";

/// A PL/pgSQL `format(...)` call.
///
/// It renders the exact `CHECK` text `pg_get_constraintdef` gives
/// harvest's own `{LEGACY_PARTITION}_cohort_ck`. `ts_expr` supplies the
/// bound, a `timestamptz` SQL expression. The result omits any
/// `NOT VALID` suffix.
///
/// [`LEGACY_COHORT_CK_DEF_RE`] matches a `CHECK` bounded
/// by any timestamp, not the specific cutover this conversion actually
/// planned or attached. A same-named, same-shaped constraint bounded by
/// an unrelated date would pass that regex. It would then be treated as
/// harvest's own and renamed onto the legacy partition. From there, the
/// operator's own ceiling would stop applying to every partition
/// created from then on. A caller that already knows the real cutover
/// compares against this exact rendering instead of the regex. A caller
/// that does not know it yet keeps using the regex instead. That covers
/// two callers. The Rust-side preflight runs before the real cutover is
/// chosen. Disable's revert checks have no expected future value to
/// compare against either.
pub(super) fn expected_cohort_ck_def_sql(ts_expr: &str) -> String {
    format!("format('CHECK ((cohort < %L::timestamp with time zone))', {ts_expr})")
}

/// The validate-only `BEFORE INSERT` trigger that replaces the FK's
/// insert-time half. It must never modify `NEW`: Postgres rejects a `BEFORE
/// ROW` trigger that changes a partitioned row's destination.
pub(super) const EXEC_FK_TRIGGER: &str = "harvest_events_exec_fk_trg";

/// [`EXEC_FK_TRIGGER`]'s own `pg_trigger.tgtype` bitmask: `TRIGGER_TYPE_ROW`
/// (1) | `TRIGGER_TYPE_BEFORE` (2) | `TRIGGER_TYPE_INSERT` (4), Postgres's
/// encoding of `BEFORE INSERT FOR EACH ROW`.
///
/// Part of the operator-trigger exemption's identity check, alongside
/// the reserved name and function. A trigger matching both of those,
/// but installed as `BEFORE UPDATE`, is still an operator's own, not
/// harvest's.
pub(super) const EXEC_FK_TRIGGER_TGTYPE: i16 = 7;

/// A SQL predicate that is true unless `tg` is harvest's own append-only
/// guard (issue #1817), entity projection trigger (issue #2259) or external
/// outbox trigger. Expects the aliases `tg` (`pg_trigger`), `p` (`pg_proc`)
/// and `c` (`pg_class`).
///
/// Each conversion reinstalls all three, so none is an operator trigger.
/// The exemption checks the identity, as for [`EXEC_FK_TRIGGER`]: name,
/// function, schema, shape, no arguments, and the plain enabled state. The
/// guard has no `WHEN` clause. Each projection trigger must have one. Its
/// text is not compared, because Postgres versions print it differently. A
/// conversion replaces it with the canonical clause.
pub(super) fn not_the_append_only_guard_sql() -> String {
    use crate::append_only::{GUARD_FUNCTION, GUARD_TRIGGER, GUARD_TRIGGER_TGTYPE};
    use crate::entity_state::{PROJECTION_FUNCTION, PROJECTION_TRIGGER, PROJECTION_TRIGGER_TGTYPE};
    use crate::external_outbox::{
        PROJECTION_FUNCTION as OUTBOX_FUNCTION, PROJECTION_TRIGGER as OUTBOX_TRIGGER,
        PROJECTION_TRIGGER_TGTYPE as OUTBOX_TRIGGER_TGTYPE,
    };
    format!(
        "NOT (tg.tgname = '{GUARD_TRIGGER}' \
         AND p.proname = '{GUARD_FUNCTION}' \
         AND p.pronamespace = c.relnamespace \
         AND tg.tgtype = {GUARD_TRIGGER_TGTYPE} \
         AND tg.tgnargs = 0 \
         AND tg.tgqual IS NULL \
         AND tg.tgenabled = 'O') \
         AND NOT (tg.tgname = '{PROJECTION_TRIGGER}' \
         AND p.proname = '{PROJECTION_FUNCTION}' \
         AND p.pronamespace = c.relnamespace \
         AND tg.tgtype = {PROJECTION_TRIGGER_TGTYPE} \
         AND tg.tgnargs = 0 \
         AND tg.tgqual IS NOT NULL \
         AND tg.tgenabled = 'O') \
         AND NOT (tg.tgname = '{OUTBOX_TRIGGER}' \
         AND p.proname = '{OUTBOX_FUNCTION}' \
         AND p.pronamespace = c.relnamespace \
         AND tg.tgtype = {OUTBOX_TRIGGER_TGTYPE} \
         AND tg.tgnargs = 0 \
         AND tg.tgqual IS NOT NULL \
         AND tg.tgenabled = 'O')"
    )
}

/// A SQL predicate that is true unless `con` is harvest's own foreign key
/// (`harvest_events_workflow_exec_id_fkey`). Expects the alias `con`
/// (`pg_constraint`).
///
/// The exemption matches the identity, as for
/// [`not_the_append_only_guard_sql`]: name, type and shape -- `ON DELETE
/// CASCADE`, `ON UPDATE NO ACTION`, `(workflow_exec_id)` referencing
/// `harvest_workflow_executions(id)`.
///
/// Clone-class note (jscpd, min-tokens 50): this fragment used to repeat
/// verbatim in [`unreplayable_constraints`], in [`enable_sql`]'s
/// in-transaction recheck, and in
/// [`unreplayable_constraints_guard_sql`]'s scripted recheck. All three
/// refuse an operator constraint that `CREATE TABLE ... (LIKE ...)`
/// cannot carry forward. Harvest's own foreign key is the one
/// constraint every one of them must still exempt, by this same name
/// and shape (issue #958). Unlike the sibling cohort-`CHECK` exemption,
/// this one never varies by cutover, so one constant serves every
/// caller.
pub(super) const NOT_HARVEST_FK_SQL: &str = "NOT (con.conname = 'harvest_events_workflow_exec_id_fkey' \
     AND con.contype = 'f' \
     AND NOT con.condeferrable \
     AND con.confdeltype = 'c' \
     AND con.confupdtype = 'a' \
     AND con.confrelid = 'harvest_workflow_executions'::regclass \
     AND (SELECT array_agg(a.attname::text ORDER BY k) \
            FROM generate_subscripts(con.conkey, 1) k \
            JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[k] \
         ) = ARRAY['workflow_exec_id'] \
     AND (SELECT array_agg(a.attname::text ORDER BY k) \
            FROM generate_subscripts(con.confkey, 1) k \
            JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = con.confkey[k] \
         ) = ARRAY['id'])";

/// The `COMMENT` `enable` stamps on `idx_harvest_we_created_at`.
///
/// Stamped the moment `enable` actually creates that index. Never stamped
/// when `CREATE INDEX IF NOT EXISTS` finds an operator's own index already
/// at that name.
///
/// A shape check alone cannot tell harvest's index apart from an
/// operator's own index of the identical shape. Building an index on
/// `harvest_workflow_executions (created_at)` independently is an
/// ordinary thing to do. Recording ownership at creation time removes the
/// ambiguity instead of guessing from the result.
pub(super) const WE_CREATED_AT_IDX_OWNERSHIP_TAG: &str =
    "harvest #958: created by partition enable, safe to drop on disable";

/// A boolean SQL expression, evaluating to exactly one row.
///
/// Checks that `idx_harvest_we_created_at` exists and carries
/// [`WE_CREATED_AT_IDX_OWNERSHIP_TAG`]. Also checks it has the shape
/// `enable` creates: a plain (non-unique) single-column btree on
/// `harvest_workflow_executions (created_at)`, with default opclass and no
/// predicate or expression. `false` (not an error) when the index does not
/// exist at all.
///
/// [`disable_partitioning`] uses this. It drops the index only when BOTH
/// signals agree. The tag alone could in principle survive some
/// hypothetical future `ALTER INDEX`. The shape alone cannot distinguish
/// harvest's index from an operator's identically shaped one. Requiring
/// both is the conservative choice: an index missing either signal is
/// left alone.
#[cfg(feature = "db")]
pub(super) fn we_created_at_idx_owned_check_sql() -> String {
    format!(
        "SELECT COALESCE((
       SELECT i.indrelid = 'harvest_workflow_executions'::regclass
              AND NOT i.indisunique AND i.indpred IS NULL AND i.indexprs IS NULL
              AND i.indnkeyatts = 1 AND i.indnatts = 1
              AND i.indkey[0] = (SELECT a.attnum FROM pg_attribute a
                                  WHERE a.attrelid = 'harvest_workflow_executions'::regclass
                                    AND a.attname = 'created_at')
              AND NOT EXISTS (
                  SELECT 1 FROM unnest(i.indclass) AS oc(opclass)
                  JOIN pg_opclass op ON op.oid = oc.opclass
                 WHERE NOT op.opcdefault)
              AND obj_description(c.oid, 'pg_class') = \
                  $harvest_we_idx_tag_958${WE_CREATED_AT_IDX_OWNERSHIP_TAG}$harvest_we_idx_tag_958$
         FROM pg_class c
         JOIN pg_index i ON i.indexrelid = c.oid
         JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = 'idx_harvest_we_created_at' AND n.nspname = current_schema()
     ), false) AS v"
    )
}

/// Name of the transient function [`bounded_rename_fn_sql`] defines,
/// schema-qualified into `pg_temp`.
///
/// A bare, fixed name in the application schema is not
/// guaranteed free. An operator's own schema could already hold a function
/// of this exact name and signature. The plain `CREATE FUNCTION` below
/// would then abort the conversion. For the large-table plan, that abort
/// lands inside phase 4, after phases 2 and 3 already paid for the
/// expensive online preparation. `pg_temp` is each session's private,
/// connection-scoped schema. No persistent object can ever occupy a name
/// there ahead of time, so this can never collide. Nothing is left behind
/// either, even if the session ends before the trailing `DROP FUNCTION`
/// runs.
pub(super) const BOUNDED_RENAME_FN: &str = "pg_temp.harvest_bounded_rename_958";

// ── Sweep "blocked" reasons ────────────────────────────────────────────────
//
// Constants, not inline literals, because `docs/partitioned-events.md` explains
// each one to an operator and `partitioned_events_docs.rs` asserts the doc
// covers every one of them. Inline strings would let a reason be reworded here
// and go stale there with nothing failing.

/// Something in the cohort is still retained.
///
/// Examples are a run in flight, a legal hold (#747), a longer per-type
/// override (#737), or a row not yet past its horizon.
pub const OWNED_REASON: &str = "a live execution still owns rows";

/// The exact ownership scan exceeded its `statement_timeout`.
pub const SCAN_BUDGET_REASON: &str = "ownership scan exceeded its budget";

/// The `ACCESS EXCLUSIVE` lock could not be taken in time, or the re-check
/// under it found an owner that appeared after the gate ran.
pub const RECHECK_REASON: &str = "lock not acquired, or an owner appeared before the drop";

/// A partition with no upper bound cannot be closed, so it is never a candidate.
///
/// Structurally impossible for the layouts this module creates; reported rather
/// than silently skipped so a hand-made partition shows up.
pub const UNBOUNDED_REASON: &str = "unbounded upper bound";

/// The export to the partition archiver, or its read-back, failed (issue
/// #2009). The reported text adds the cause after a colon.
pub const EXPORT_FAILED_REASON: &str = "export failed";

/// The hash under the drop lock does not match the export (issue #2009). A
/// row changed after the export, so the next pass exports again.
pub const CHANGED_REASON: &str = "changed since export";

/// The checksum under the drop lock ran past `exact_scan_timeout` (issue
/// #2009). Raise the timeout or narrow the cohort width.
pub const EXPORT_CHECK_BUDGET_REASON: &str = "export check exceeded its budget";

/// A process exported this shard before, but this sweep has no archiver
/// (issue #2009). It drops nothing, so no partition is lost unexported.
pub const EXPORT_REQUIRED_REASON: &str = "export required, but no archiver is set";

/// Another process holds the export lock of this shard in a conflicting mode
/// (issue #2009). An exporter holds it exclusive. A sweep with no archiver
/// holds it shared.
pub const EXPORT_BUSY_REASON: &str = "another process holds the export lock of this shard";

/// Every reason [`sweep`](super::sweep) can report. Used by the documentation guard.
pub const SWEEP_REASONS: &[&str] = &[
    OWNED_REASON,
    SCAN_BUDGET_REASON,
    RECHECK_REASON,
    UNBOUNDED_REASON,
    EXPORT_FAILED_REASON,
    CHANGED_REASON,
    EXPORT_CHECK_BUDGET_REASON,
    EXPORT_REQUIRED_REASON,
    EXPORT_BUSY_REASON,
];
