//! The guard SQL of the large-live-table migration plan.

use super::constants::EXEC_FK_TRIGGER;
use super::constants::EXEC_FK_TRIGGER_TGTYPE;
use super::constants::LEGACY_PARTITION;
use super::constants::LEGACY_RENAME_SUFFIX;
use super::constants::NOT_HARVEST_FK_SQL;
use super::constants::expected_cohort_ck_def_sql;
use super::constants::not_the_append_only_guard_sql;
use super::preflight::HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL;

/// A boolean SQL expression checking that `c`/`i` name a **correctly
/// shaped** unique index on exactly `columns`, in order. `c`/`i` are
/// aliases for `pg_class` and `pg_index`, already joined and filtered to
/// `indrelid = 'harvest_events'`.
///
/// Used by the phase-4 assertion below to close a narrow but real hole. An
/// operator's own pre-existing, valid index can happen to hold one of the
/// two fixed names (`{LEGACY_PARTITION}_pk_idx`,
/// `{LEGACY_PARTITION}_exec_event_idx`). That makes phase 2's `CREATE ...
/// IF NOT EXISTS` skip building the real one. Checking only the name and
/// `indisvalid` — the assertion's original form — counts that impostor as
/// ready. `ATTACH PARTITION` then builds the real index inside the window
/// this plan advertises as metadata-only.
///
/// Checks uniqueness, and the exact key column list (position included —
/// `(a, b)` is not `(b, a)`). Also checks that there is no partial-index
/// predicate or expression column, and that every key column uses its
/// type's default
/// operator class. `indkey` is an `int2vector`, whose Postgres-defined
/// array lower bound is `0`, so `indkey[0]` is the first key column.
///
/// Also checks `indoption` for each key column. Harvest's
/// own phase-2 indexes sort every key column in plain ascending order. An
/// operator's own index under one of the reserved names can share every
/// key column and position with Harvest's own index. One column merely
/// sorted `DESC` still passed every check above it. `ATTACH PARTITION`
/// requires matching sort direction per column, so that impostor was
/// unattachable too. Phase 4 then built an unplanned replacement over the
/// legacy table under `ACCESS EXCLUSIVE`. `indoption` packs one flag byte
/// per key column at the same position as `indkey`. `0` means ascending
/// with nulls last, the only shape Harvest's own indexes ever take.
///
/// Also checks for `NULLS NOT DISTINCT`. Harvest's own
/// phase-2 indexes are ordinary ones — `NULLS DISTINCT`, the default. An
/// operator's own `UNIQUE NULLS NOT DISTINCT` index under one of these
/// reserved names, with otherwise matching columns, still passed every
/// check above. `ATTACH PARTITION` requires that property to match the
/// parent's index. Phase 4 would then find this impostor unattachable.
/// It would build a replacement over the legacy table instead, under
/// `ACCESS EXCLUSIVE` — exactly the unplanned rebuild this assertion
/// exists to catch in advance.
///
/// Checked through `pg_get_indexdef`, not
/// `pg_index.indnullsnotdistinct` directly. That column does not exist
/// before `PostgreSQL` 15. `docs/partitioned-events.md` still supports 14,
/// and a literal reference to it fails every phase-4 run there with
/// "column does not exist", potentially hours into phases 1–3.
/// `pg_get_indexdef` exists on every supported version. It renders
/// `NULLS NOT DISTINCT` in its output exactly when the feature is
/// present. The same textual check works everywhere, then: it can never
/// appear in the reconstructed definition on a version that has no way
/// to create it.
///
/// Also checks `indcollation` for each key column. An
/// operator's own index under one of the reserved names can match every
/// other check here, including column position and sort order. It can
/// still carry a non-default collation on a text-like column. `ATTACH
/// PARTITION` requires a leaf index to match the parent's collation per
/// column, so that impostor is unattachable too. This assertion would
/// otherwise count phase 2 complete over it. Phase 4 would then build an
/// unplanned replacement under `ACCESS EXCLUSIVE` -- the unbounded
/// rebuild the online plan exists to avoid.
#[must_use]
pub(super) fn index_shape_check_sql(index_name: &str, columns: &[&str]) -> String {
    let col_checks: String = columns
        .iter()
        .enumerate()
        .map(|(pos, col)| {
            format!(
                "i.indkey[{pos}] = (SELECT a.attnum FROM pg_attribute a \
                 WHERE a.attrelid = 'harvest_events'::regclass AND a.attname = '{col}') \
                 AND i.indoption[{pos}] = 0 \
                 AND i.indcollation[{pos}] = (SELECT a.attcollation FROM pg_attribute a \
                 WHERE a.attrelid = 'harvest_events'::regclass AND a.attname = '{col}')"
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let n = columns.len();
    format!(
        "(c.relname = '{index_name}' AND i.indisunique \
         AND pg_get_indexdef(i.indexrelid) NOT ILIKE '%NULLS NOT DISTINCT%' \
         AND i.indpred IS NULL \
         AND i.indexprs IS NULL AND i.indnkeyatts = {n} AND i.indnatts = {n} \
         AND {col_checks} \
         AND NOT EXISTS (\
             SELECT 1 FROM unnest(i.indclass) AS oc(opclass) \
             JOIN pg_opclass op ON op.oid = oc.opclass \
             WHERE NOT op.opcdefault\
         ))"
    )
}

/// A `DO` block refusing over a unique index that cannot survive conversion
/// unchanged. Tagged with `tag`, so it can appear more than once in the same
/// generated script.
///
/// Phase 1's copy of this check runs hours before phase 4's
/// rename, under `migration_plan`'s online path. An operator could add a
/// compatible-looking constraint-backed unique index in that window and
/// pass phase 1 clean. `capture_index_defs` would still drop it silently
/// at phase 4, exactly like [`unique_indexes_missing_cohort`]'s own
/// docstring explains. Recheck it under phase 4's lock too, alongside the
/// view and trigger rechecks.
#[must_use]
pub(super) fn unique_index_guard_sql(tag: &str) -> String {
    format!(
        "DO ${tag}$\nDECLARE bad text;\nBEGIN\n    \
         SELECT string_agg(i.indexrelid::regclass::text, ', ' ORDER BY 1) INTO bad\n      \
         FROM pg_index i\n      \
         JOIN pg_class c ON c.oid = i.indrelid\n      \
         JOIN pg_namespace n ON n.oid = c.relnamespace\n      \
         JOIN pg_attribute ca\n        \
         ON ca.attrelid = c.oid AND ca.attname = 'cohort'\n     \
         WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()\n       \
         AND i.indisunique\n       \
         AND {HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL}\n       \
         AND (\n           \
         EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid)\n           \
         OR NOT EXISTS (\n               \
         SELECT 1 FROM generate_series(0, i.indnkeyatts - 1) k\n                \
         WHERE i.indkey[k] = ca.attnum\n           \
         )\n       \
         );\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: harvest_events carries a unique index that \
         cannot survive conversion unchanged (%). Either it does not include \
         `cohort` -- Postgres requires the partition key in every unique index on a \
         partitioned table, so phase 4 replaying it would fail -- or it is backed by \
         a table constraint other than harvest''s own two, which phase 4 has no way \
         to replay and would otherwise drop silently. Drop the index or constraint if \
         it is obsolete, or recreate it including `cohort` yourself, before running \
         this plan.', bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing when a view depends on `harvest_events`, tagged
/// with `tag` so it can appear more than once in the same generated script.
///
/// Phase 1's copy of this check runs hours before phase 4's
/// rename, under `migration_plan`'s online path. A view created (or
/// repointed) at `harvest_events` in that window would pass phase 1 clean.
/// It would then end up silently stale after phase 4 anyway.
/// [`migration_plan_steps`] runs this same check again as the first thing
/// inside phase 4's lock. The catalog state being validated is then the
/// state actually being converted.
#[must_use]
pub(super) fn dependent_views_guard_sql(tag: &str) -> String {
    format!(
        "DO ${tag}$\nDECLARE bad text;\nBEGIN\n    \
         SELECT string_agg(DISTINCT (v_ns.nspname || '.' || v.relname), ', ') INTO bad\n      \
         FROM pg_depend d\n      \
         JOIN pg_rewrite r ON r.oid = d.objid\n      \
         JOIN pg_class v ON v.oid = r.ev_class\n      \
         JOIN pg_namespace v_ns ON v_ns.oid = v.relnamespace\n      \
         JOIN pg_class t ON t.oid = d.refobjid\n      \
         JOIN pg_namespace t_ns ON t_ns.oid = t.relnamespace\n     \
         WHERE t.relname = 'harvest_events' AND t_ns.nspname = current_schema()\n       \
         AND v.relkind IN ('v', 'm');\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: view(s) depend on harvest_events (%). Postgres \
         tracks a view''s dependency by relation OID, not by name, and phase 4 renames \
         harvest_events out of the way — so the view would keep pointing at the OLD \
         relation, silently returning fewer rows than it should. Drop the view (and \
         recreate it against harvest_events afterward) before running this plan.', bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing when an operator trigger sits on `harvest_events`.
/// Tagged with `tag`, so it can appear more than once in the same
/// generated script.
///
/// Phase 1's copy of this check has the identical gap
/// [`dependent_views_guard_sql`] closes. Phase 4 recheck it too, right
/// alongside the view recheck, under the same lock.
///
/// The exemption for harvest's own trigger checked its
/// FUNCTION alone. An operator trigger invoking that same function under
/// its own name would then also be exempted and stay unnoticed. The
/// check now also requires the reserved trigger's own name, matching
/// [`operator_triggers`]'s fix for the identical gap.
///
/// Name and function still are not the whole identity --
/// see [`operator_triggers`]'s identical follow-up fix. The check now
/// also requires harvest's exact trigger shape: [`EXEC_FK_TRIGGER_TGTYPE`],
/// no arguments, no `WHEN` clause, and `tgenabled = 'O'` -- see
/// [`operator_triggers`]'s identical enabled-state fix too.
#[must_use]
pub(super) fn operator_triggers_guard_sql(tag: &str) -> String {
    let not_the_guard = not_the_append_only_guard_sql();
    format!(
        "DO ${tag}$\nDECLARE bad text;\nBEGIN\n    \
         SELECT string_agg(tg.tgname, ', ' ORDER BY 1) INTO bad\n      \
         FROM pg_trigger tg\n      \
         JOIN pg_class c ON c.oid = tg.tgrelid\n      \
         JOIN pg_namespace n ON n.oid = c.relnamespace\n     \
         JOIN pg_proc p ON p.oid = tg.tgfoid\n     \
         WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()\n       \
         AND NOT tg.tgisinternal\n       \
         AND NOT (tg.tgname = '{EXEC_FK_TRIGGER}'\n                      \
         AND p.proname = 'harvest_events_require_execution'\n                      \
         AND p.pronamespace = c.relnamespace\n                      \
         AND tg.tgtype = {EXEC_FK_TRIGGER_TGTYPE}\n                      \
         AND tg.tgnargs = 0\n                      \
         AND tg.tgqual IS NULL\n                      \
         AND tg.tgenabled = 'O')\n       \
         AND {not_the_guard};\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: trigger(s) on harvest_events not carried by \
         CREATE TABLE ... (LIKE ...) (%). An operator trigger would stay on the \
         renamed legacy table after phase 4, where it stops firing for every new row \
         from cutover onward while still existing. Drop the trigger (and recreate it \
         against harvest_events afterward) before running this plan.', bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing when a `CHECK`, foreign-key or exclusion
/// constraint sits on `harvest_events` or on one of its leaf partitions.
/// Tagged with `tag`, so it can appear more than once in the same
/// generated script.
///
/// Mirrors [`unreplayable_constraints`]'s query exactly. Primary-key and
/// unique constraints are excluded, since every one is backed by an
/// index. [`unique_index_guard_sql`] already covers them. Harvest's own
/// foreign key (`harvest_events_workflow_exec_id_fkey`) and its own
/// `{LEGACY_PARTITION}_cohort_ck` `CHECK` are excluded too. Both are
/// matched by name, type and shape, the same way harvest's own primary
/// key and unique constraint are.
///
/// `enable_partitioning` makes this check in Rust. The
/// scripted path needs its own because it never calls it, same as the
/// view and trigger guards above. Phase 4 rechecks it again under the
/// lock this phase converts under, for the identical hours-long-gap
/// reason those guards do.
///
/// `cutover_lit` is the plan's own attached cutover. Phase 3 bakes the
/// same literal into its `ADD CONSTRAINT ... CHECK (cohort < ...)`. So
/// the cohort-`CHECK` exemption below can require an exact match
/// against it. See [`expected_cohort_ck_def_sql`] for why that closes a
/// gap [`LEGACY_COHORT_CK_DEF_RE`] leaves open.
#[must_use]
pub(super) fn unreplayable_constraints_guard_sql(tag: &str, cutover_lit: &str) -> String {
    let expected_cohort_ck_stmt =
        expected_cohort_ck_def_sql(&format!("{cutover_lit}::timestamptz"));
    format!(
        "DO ${tag}$\nDECLARE bad text; expected_cohort_ck text;\nBEGIN\n    \
         expected_cohort_ck := {expected_cohort_ck_stmt};\n    \
         SELECT string_agg(DISTINCT con.conname, ', ' ORDER BY con.conname) INTO bad\n      \
         FROM pg_constraint con\n      \
         JOIN pg_class t ON t.oid = con.conrelid\n      \
         JOIN pg_namespace n ON n.oid = t.relnamespace\n     \
         WHERE n.nspname = current_schema()\n       \
         AND (\n           \
         t.relname = 'harvest_events'\n           \
         OR t.oid IN (\n               \
         SELECT i.inhrelid\n                 \
         FROM pg_inherits i\n                 \
         JOIN pg_class parent ON parent.oid = i.inhparent\n                 \
         JOIN pg_namespace pn ON pn.oid = parent.relnamespace\n                \
         WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()\n           \
         )\n       \
         )\n       \
         AND con.contype IN ('c', 'f', 'x')\n       \
         AND {NOT_HARVEST_FK_SQL}\n       \
         AND NOT (\n           \
         con.conname IN (\n               \
         '{LEGACY_PARTITION}_cohort_ck',\n               \
         '{LEGACY_PARTITION}_cohort_ck{LEGACY_RENAME_SUFFIX}'\n           \
         )\n           \
         AND con.contype = 'c'\n           \
         AND NOT con.condeferrable\n           \
         AND t.relname IN ('harvest_events', '{LEGACY_PARTITION}')\n           \
         AND (SELECT array_agg(a.attname::text ORDER BY k)\n                  \
         FROM generate_subscripts(con.conkey, 1) k\n                  \
         JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[k]\n               \
         ) = ARRAY['cohort']\n           \
         AND pg_get_constraintdef(con.oid) IN (expected_cohort_ck, expected_cohort_ck || ' NOT VALID')\n       \
         );\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: constraint(s) on harvest_events not carried by \
         CREATE TABLE ... (LIKE ...) (%). An operator CHECK, foreign-key or exclusion \
         constraint would stop applying to every row appended after cutover, while still existing \
         on the relation this leaves behind. Drop the constraint (and recreate it \
         against harvest_events afterward, if it is still needed) before running this \
         plan.', bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing when `harvest_events` carries row security. Tagged
/// with `tag`, so it can appear more than once in the same generated
/// script.
///
/// The phase-4 in-lock recheck block rechecked unique
/// indexes, views and triggers, but not row security. `CREATE TABLE ...
/// (LIKE ...)` copies neither `relrowsecurity`/`relforcerowsecurity` nor
/// any `pg_policy` row. That is the same gap [`refuse_if_row_security`]
/// exists to close before phase 1. An operator enabling RLS or adding
/// a policy in the hours-long gap before this lock would have it
/// silently dropped. That is exactly what would happen to an unchecked
/// dependent view or trigger.
#[must_use]
pub(super) fn row_security_guard_sql(tag: &str) -> String {
    format!(
        "DO ${tag}$\nDECLARE pols text; rls bool;\nBEGIN\n    \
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
         RAISE EXCEPTION 'harvest #958: harvest_events has row level security \
         configured (policies: %), added after phase 1''s check ran. Phase 4 replaces \
         it with a table built by CREATE TABLE ... (LIKE ...), which copies neither \
         the row-security flags nor any policy. Drop the policy (and DISABLE ROW \
         LEVEL SECURITY) if obsolete, or reproduce it on the converted layout by \
         hand, before re-running this plan.', COALESCE(pols, 'none, but row security \
         is enabled');\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing when a publication covers `harvest_events`. Tagged
/// with `tag`, so it can appear more than once in the same generated
/// script.
///
/// The phase-4 in-lock recheck block had no publication
/// check at all, unlike phase 1's. See the comment on that step for why
/// a leaf-publishing publication silently stops a logical-replication
/// standby. A publication created (or repointed with `ALTER PUBLICATION
/// ... ADD TABLE`) in the hours-long gap before this lock would pass
/// phase 1 clean. It would still break the standby after phase 4.
#[must_use]
pub(super) fn publications_guard_sql(tag: &str) -> String {
    format!(
        "DO ${tag}$\nDECLARE bad text;\nBEGIN\n    \
         SELECT string_agg(DISTINCT t.pubname, ', ') INTO bad\n      \
         FROM pg_publication_tables t\n     \
         WHERE t.schemaname = current_schema()\n       \
         AND t.tablename = 'harvest_events';\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: harvest_events is published by %, added after \
         phase 1''s check ran. The partitioned layout is not compatible with a flat \
         logical-replication subscriber. Run the partitioned layout on the subscriber \
         too, or drop the publication, before re-running this plan.', bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}

/// A `DO` block refusing only when a publication EXPLICITLY lists
/// `harvest_events` as a member. Tagged with `tag`, so it can appear more
/// than once in the same generated script.
///
/// Used in place of [`publications_guard_sql`] under
/// [`EnableOptions::allow_incompatible_publications`]. See
/// `explicitly_published_by` for why that override cannot cover this
/// narrower case. An explicit membership is pinned to the relation's OID.
/// Phase 4's rename-and-recreate step leaves the publication attached
/// to `harvest_events_legacy`, not the new parent. A `FOR ALL TABLES` or
/// `FOR TABLES IN SCHEMA` publication resolves by name instead, so it
/// automatically covers the new parent and stays exempt under the
/// override, same as before.
#[must_use]
pub(super) fn explicit_publications_guard_sql(tag: &str) -> String {
    format!(
        "DO ${tag}$\nDECLARE bad text;\nBEGIN\n    \
         SELECT string_agg(DISTINCT p.pubname, ', ') INTO bad\n      \
         FROM pg_publication p\n     \
         JOIN pg_publication_rel pr ON pr.prpubid = p.oid\n     \
         JOIN pg_class c ON c.oid = pr.prrelid\n     \
         JOIN pg_namespace n ON n.oid = c.relnamespace\n     \
         WHERE n.nspname = current_schema()\n       \
         AND c.relname = 'harvest_events';\n    \
         IF bad IS NOT NULL THEN\n        \
         RAISE EXCEPTION 'harvest #958: harvest_events is explicitly listed in %. \
         allow_incompatible_publications does not cover this: explicit membership is \
         pinned to this relation''s OID, so this plan''s rename leaves the publication \
         attached to harvest_events_legacy, and the new partitioned parent publishes \
         nothing. Switch % to a FOR ALL TABLES or FOR TABLES IN SCHEMA publication, or \
         drop this membership, before re-running this plan.', bad, bad;\n    \
         END IF;\nEND\n${tag}$;"
    )
}
