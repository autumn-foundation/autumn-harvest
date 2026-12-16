//! The refusal checks that run before a layout change.

#[cfg(feature = "db")]
use super::catalog::TextRow;
#[cfg(feature = "db")]
use super::catalog::list_partitions;
#[cfg(feature = "db")]
use super::constants::EXEC_FK_TRIGGER;
#[cfg(feature = "db")]
use super::constants::EXEC_FK_TRIGGER_TGTYPE;
#[cfg(feature = "db")]
use super::constants::LEGACY_COHORT_CK_DEF_RE;
#[cfg(feature = "db")]
use super::constants::LEGACY_PARTITION;
#[cfg(feature = "db")]
use super::constants::LEGACY_RENAME_SUFFIX;
#[cfg(feature = "db")]
use super::constants::NOT_HARVEST_FK_SQL;
#[cfg(feature = "db")]
use super::constants::expected_cohort_ck_def_sql;
#[cfg(feature = "db")]
use super::constants::not_the_append_only_guard_sql;
#[cfg(feature = "db")]
use super::create::ts_literal;
#[cfg(feature = "db")]
use super::sql::scalar_bool;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use crate::error::database_error;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;

/// Publications that cover `harvest_events`, all of which the partitioned
/// layout is incompatible with.
///
/// `docs/cross-region-dr.md` tells an operator to run `CREATE PUBLICATION
/// harvest_dr FOR ALL TABLES` on the primary. It also says to apply Harvest's
/// migrations on the standby first: "logical replication does not carry DDL".
/// Converting under that breaks the standby **twice**. Only the first break
/// looks like a configuration problem.
///
/// **The leaf names.** `publish_via_partition_root` defaults to false. So a
/// partitioned table's changes are published under the names of the *leaf*
/// partitions: `harvest_events_p20260901000000`, `harvest_events_legacy`. The
/// standby has only the flat `harvest_events` the migrations created. The
/// partitions come from DDL that is not replicated, so they never exist
/// there. The subscription's apply worker stops on the first event after the
/// conversion.
///
/// **The deletes, which `publish_via_partition_root = true` does not fix.**
/// The partitioned layout drops the `ON DELETE CASCADE` foreign key on
/// purpose, because that cascade *is* the delete storm being eliminated. So
/// deleting an execution no longer deletes its events. The rows go away when
/// their partition is dropped. `DROP TABLE` is DDL, and logical replication
/// does not carry it in any configuration. The subscriber's own cascade
/// cannot cover for that either. Apply runs with replica trigger behaviour,
/// and referential-integrity triggers do not fire under it. So the standby's
/// `harvest_events` keeps every event forever.
/// [`crate::backup_verify::FindingKind::DanglingEventExecution`] is an
/// *Incoherent* finding: "do not start workers". The standby stops being
/// failover-capable, which is the one thing it exists for.
///
/// Nothing about either break is loud. The primary keeps accepting writes.
/// The second break does not even stop the subscription. It quietly makes
/// the copy unrestorable.
///
/// So [`enable_partitioning`](super::enable_partitioning) refuses while any publication covers the table,
/// not only the ones with `pubviaroot = false`. Treating
/// `publish_via_partition_root` as sufficient is precisely the trap. The
/// workable configuration is the partitioned layout on **both** sides with
/// `publish_via_partition_root = true`. There the standby's own maintenance
/// can reclaim once promoted. [`EnableOptions::allow_incompatible_publications`](super::EnableOptions::allow_incompatible_publications)
/// is the operator's statement that they did that. It can also state that the
/// publication does not feed a Harvest standby at all.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure.
#[cfg(feature = "db")]
pub async fn incompatible_publications(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    // `pg_publication_tables` resolves FOR ALL TABLES, FOR TABLES IN SCHEMA and
    // explicit table lists alike. So one query replaces three catalog shapes.
    let rows = diesel::sql_query(
        "SELECT DISTINCT t.pubname AS v
           FROM pg_publication_tables t
          WHERE t.schemaname = current_schema()
            AND t.tablename = 'harvest_events'
          ORDER BY 1",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// Publications that EXPLICITLY list `harvest_events` as a member, rather
/// than covering it via `FOR ALL TABLES` or `FOR TABLES IN SCHEMA`.
///
/// [`EnableOptions::allow_incompatible_publications`](super::EnableOptions::allow_incompatible_publications)
/// documents its supported configuration as a `FOR ALL TABLES` publication,
/// with the standby already running the partitioned layout. That
/// publication resolves membership by name, at apply time, so it
/// automatically covers the new parent the conversion creates. An explicit
/// `FOR TABLE harvest_events` membership does not work the same way.
/// Postgres pins it to the listed relation's OID. The conversion renames
/// that relation to `harvest_events_legacy` and creates a brand new
/// relation named `harvest_events`; the publication stays attached to the
/// old one. The new parent, and every cohort partition created under it
/// afterward, publish nothing, even with
/// `publish_via_partition_root = true`. `allow_incompatible_publications`
/// cannot cover this case, so callers must keep refusing on an explicit
/// membership even when the operator has set that flag.
///
/// # Errors
///
/// [`HarvestError::Database`] on a catalog failure.
#[cfg(feature = "db")]
pub async fn explicitly_published_by(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(
        "SELECT DISTINCT p.pubname AS v
           FROM pg_publication p
           JOIN pg_publication_rel pr ON pr.prpubid = p.oid
           JOIN pg_class c ON c.oid = pr.prrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = current_schema()
            AND c.relname = 'harvest_events'
          ORDER BY 1",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// Row-level security configured on the events table, if any.
///
/// Returns the policy names, plus whether row security is enabled at all. A
/// table can have `ENABLE ROW LEVEL SECURITY` with no policy yet. That denies
/// all rows to non-owners, and a swap must not silently discard it.
///
/// **Why this blocks the conversion.** Both conversion paths replace
/// `harvest_events` with a table built by `CREATE TABLE ... (LIKE ...)`.
/// `LIKE` copies neither `relrowsecurity`/`relforcerowsecurity` nor any
/// `pg_policy` entry. That is measured, not assumed. `copy_acl_sql` then
/// replays the original's owner and grants onto that replacement. So the same
/// roles reach a parent on which row security is simply off. Rows a policy
/// filtered become readable the moment the conversion commits, and nothing
/// about it is loud.
///
/// That is the failure the ACL clearing prevents, arriving by a different
/// route. So this refuses, not warns.
///
/// It refuses, and deliberately does not recreate the configuration. A policy
/// carries a command, a permissive/restrictive mode, a role list and two
/// separate expressions. On a partitioned parent, the policies that matter
/// are on the parent AND on every partition. Replaying that wrongly is itself
/// an exposure. So this reports what it found and leaves the decision with
/// the operator, exactly as the publication guard does.
///
/// On a partitioned shard, `harvest_events` names only the parent. Postgres
/// lets an operator enable row security or attach a policy directly on a LEAF
/// partition instead. That configuration used to pass this check unnoticed.
/// Then `disable_partitioning`'s copy-and-`DROP ... CASCADE` silently dropped
/// the protection along with its leaf. Matching the parent's direct children
/// too closes that gap, as [`dependent_views`] and [`operator_triggers`] do.
///
/// # Errors
///
/// [`HarvestError::Database`] if either catalog query fails.
#[cfg(feature = "db")]
pub async fn row_security_config(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<(bool, Vec<String>)> {
    let enabled = scalar_bool(
        conn,
        "SELECT COALESCE(bool_or(c.relrowsecurity OR c.relforcerowsecurity), false) AS v
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = current_schema()
            AND (
                c.relname = 'harvest_events'
                OR c.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )",
    )
    .await?;
    let policies = diesel::sql_query(
        "SELECT p.polname AS v
           FROM pg_policy p
           JOIN pg_class c ON c.oid = p.polrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = current_schema()
            AND (
                c.relname = 'harvest_events'
                OR c.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
          ORDER BY 1",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok((enabled, policies.into_iter().map(|r| r.v).collect()))
}

/// The refusal both conversion directions share.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_row_security(
    conn: &mut AsyncPgConnection,
    verb: &str,
) -> HarvestResult<()> {
    let (enabled, policies) = row_security_config(conn).await?;
    if !enabled && policies.is_empty() {
        return Ok(());
    }
    let what = if policies.is_empty() {
        "row level security is enabled on it (with no policy, which denies every row to \
         non-owners)"
            .to_string()
    } else {
        format!(
            "it carries row security {} ({})",
            if policies.len() == 1 {
                "policy"
            } else {
                "policies"
            },
            policies.join(", ")
        )
    };
    Err(HarvestError::Config(format!(
        "refusing to {verb} harvest_events: {what}. The conversion replaces the table with \
         one built by CREATE TABLE ... (LIKE ...), which copies neither the row-security \
         flags nor any policy, while the owner and grants ARE replayed onto it — so the \
         same roles would reach a table with row security off, and rows a policy had been \
         filtering would become readable the moment this commits. Recreating the policies \
         automatically is not offered because replaying one wrongly is the same exposure by \
         another route. Drop the policies (and DISABLE ROW LEVEL SECURITY) if they are \
         obsolete, or reproduce them on the converted layout by hand afterwards."
    )))
}

/// The `NOT EXISTS (...)` fragment that exempts harvest's own two
/// constraints from the unique-index refusal below. The direct path, the
/// scripted plan, and their respective in-lock rechecks all share it, so
/// the four copies of that refusal cannot drift apart.
///
/// Naming these two constraints was not enough on its
/// own. An operator's own constraint could reuse one of these two
/// conventional names. Say, a replacement for
/// `harvest_events_workflow_exec_id_event_id_key` defined as `UNIQUE
/// (event_type)`. Name-only matching treated that as harvest-owned. Its
/// real index would then be excluded from replay. The hard-coded `ADD
/// CONSTRAINT` step would recreate HARVEST's shape under that name
/// instead, silently discarding the operator's own uniqueness guarantee.
/// Verifying `contype` and the exact ordered key columns closes that
/// gap. Only a constraint shaped exactly like harvest's own pkey
/// (`(id)`) or unique key (`(workflow_exec_id, event_id)`) is exempt
/// now. An impostor of the same name no longer qualifies.
///
/// `contype` and the key columns are not the whole
/// shape. Harvest's own two constraints are plain, immediate ones — the
/// migration that creates them names neither `DEFERRABLE` nor `INITIALLY
/// DEFERRED`. A `DEFERRABLE` replacement of the same name, type and
/// columns still passed this check. Conversion then silently swapped it
/// for an immediate constraint, breaking any transaction that relied on
/// deferring the uniqueness check. `con.condeferrable` is checked
/// directly now, closing that gap the same way `contype` closed the
/// name-only one.
///
/// Key columns are still not the whole backing-index
/// shape. An operator can build `harvest_events_pkey PRIMARY KEY (id)
/// INCLUDE (workflow_exec_id)` -- key columns, type and deferrability
/// all match harvest's own. The `INCLUDEd` column does not. That index
/// still qualified. `capture_index_defs` then excludes it from replay,
/// same as any other constraint-backed index. Conversion recreates
/// only harvest's plain constraint in its place. That silently
/// discards the `INCLUDEd` column and the index-only-scan behavior it
/// existed for. `i.indnatts = i.indnkeyatts` requires zero `INCLUDEd`
/// columns.
///
/// Harvest's own two constraints also never specify a non-default
/// opclass or a descending key column. A table constraint's `UNIQUE`
/// or `PRIMARY KEY` clause cannot name one directly. Either can only
/// arise via `ADD CONSTRAINT ... USING INDEX` against a hand-built
/// index. The opclass and sort-order checks close that route too.
pub(super) const HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL: &str = "NOT EXISTS (\n                SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid\n                  AND NOT con.condeferrable\n                  AND i.indnatts = i.indnkeyatts\n                  AND NOT EXISTS (\n                          SELECT 1 FROM unnest(i.indclass) AS oc(opclass)\n                            JOIN pg_opclass op ON op.oid = oc.opclass\n                           WHERE NOT op.opcdefault\n                      )\n                  AND NOT EXISTS (\n                          SELECT 1 FROM unnest(i.indoption) AS o(bits) WHERE bits <> 0\n                      )\n                  AND (\n                      (con.conname = 'harvest_events_pkey' AND con.contype = 'p'\n                       AND (SELECT array_agg(a.attname::text ORDER BY k)\n                              FROM generate_series(0, i.indnkeyatts - 1) k\n                              JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]\n                           ) = ARRAY['id'])\n                      OR\n                      (con.conname = 'harvest_events_workflow_exec_id_event_id_key' AND con.contype = 'u'\n                       AND (SELECT array_agg(a.attname::text ORDER BY k)\n                              FROM generate_series(0, i.indnkeyatts - 1) k\n                              JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]\n                           ) = ARRAY['workflow_exec_id', 'event_id'])\n                  )\n            )";

/// User-defined unique indexes on `harvest_events` that cannot survive
/// conversion unchanged: either missing `cohort`, or backed by a
/// constraint the replay step cannot carry forward.
///
/// Excludes only the two constraint-backed indexes the enable script itself
/// owns and replaces: `harvest_events_pkey` and
/// `harvest_events_workflow_exec_id_event_id_key`, both of which add
/// `cohort` explicitly.
///
/// Naming harvest's own two constraints explicitly (rather
/// than exempting every constraint-backed index) closed one gap, but left
/// another. `capture_index_defs` skips every constraint-backed index
/// unconditionally. It does this regardless of whether the index carries
/// `cohort`. An operator's own compatible constraint, say `UNIQUE
/// (external_id, cohort)`, now passes THIS check, since cohort is
/// present. It is still silently dropped by that replay step. No code
/// path recreates any constraint but harvest's own two. Flagging every
/// non-harvest constraint-backed index here, regardless of `cohort`,
/// closes that gap. There is no support for replaying an arbitrary
/// constraint, so any operator constraint refuses the conversion rather
/// than being silently lost.
///
/// **Why an ordinary index without `cohort` blocks the conversion.**
/// Postgres requires the partition key in every unique index on a
/// partitioned table. `capture_index_defs` replays every non-constraint
/// index verbatim onto the new parent. A unique index that predates
/// partitioning and does not carry `cohort` is a perfectly ordinary index
/// on the flat layout. It makes `CREATE UNIQUE INDEX` fail once the parent
/// is partitioned.
///
/// Checked against only the first `indnkeyatts` entries of `indkey` — the
/// true key columns. An `INCLUDE`d column does not participate in
/// uniqueness. `cohort` sitting there does not satisfy the requirement,
/// even though it is present in the wider `indkey` array.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn unique_indexes_missing_cohort(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(format!(
        "SELECT i.indexrelid::regclass::text AS v
           FROM pg_index i
           JOIN pg_class c ON c.oid = i.indrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
           JOIN pg_attribute cohort_attr
             ON cohort_attr.attrelid = c.oid AND cohort_attr.attname = 'cohort'
          WHERE c.relname = 'harvest_events' AND n.nspname = current_schema()
            AND i.indisunique
            AND {HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL}
            AND (
                EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid)
                OR NOT EXISTS (
                    SELECT 1 FROM generate_series(0, i.indnkeyatts - 1) k
                     WHERE i.indkey[k] = cohort_attr.attnum
                )
            )
          ORDER BY 1"
    ))
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal [`enable_partitioning`] and the scripted plan share.
///
/// Detected before anything mutates, exactly like the row-security and
/// publication guards. A mid-conversion `duplicate_object` /
/// `insufficient columns in UNIQUE constraint definition` from Postgres
/// names neither the index nor why it is unsupported.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_unique_index_without_cohort(
    conn: &mut AsyncPgConnection,
    verb: &str,
) -> HarvestResult<()> {
    let bad = unique_indexes_missing_cohort(conn).await?;
    if bad.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to {verb} harvest_events: {} that cannot survive conversion unchanged \
         ({}). Either it does not include `cohort` — Postgres requires the partition key \
         in every unique index on a partitioned table, so replaying it onto the \
         partitioned parent would fail — or it is backed by a table constraint other \
         than harvest's own PRIMARY KEY and (workflow_exec_id, event_id) UNIQUE \
         constraint, which the conversion has no way to replay and would otherwise drop \
         silently. Adding `cohort` to a plain index is not offered automatically: \
         `cohort` is the row's append instant, so a unique index that spans it is weaker \
         than the index is today — exactly the reason the engine's own (workflow_exec_id, \
         event_id) uniqueness moved into the insert trigger rather than a wider \
         constraint. Drop the index or constraint if it is obsolete, or recreate it \
         including `cohort` yourself if that weaker guarantee is acceptable for your use \
         of it.",
        if bad.len() == 1 {
            "it carries a unique index"
        } else {
            "it carries unique indexes"
        },
        bad.join(", ")
    )))
}

/// Operator-added unique indexes on the still-partitioned
/// `harvest_events` parent, or on one of its leaf partitions. Each is
/// either constraint-backed, or a plain index independently created on
/// one leaf.
///
/// None of these survive: `capture_index_defs` cannot replay them onto
/// the flat table [`disable_partitioning`](super::disable_partitioning) rebuilds.
///
/// [`unique_indexes_missing_cohort`] runs only from
/// [`enable_partitioning`](super::enable_partitioning)'s preflight, against the still-flat table.
/// `disable_partitioning` had no equivalent check at all. Take an
/// operator's own compatible constraint-backed unique index --
/// `UNIQUE (external_id, cohort)`, say. It silently disappears the same
/// way on the way back. `capture_index_defs` excludes every
/// constraint-backed index unconditionally, and no replay step recreates
/// any constraint but harvest's own two.
///
/// The "missing `cohort`" half of that sibling check does not apply here.
/// Postgres itself already requires the partition key in every unique
/// index on a partitioned table. Every candidate this query could find
/// already carries it. What still needs excluding is harvest's own two
/// constraints. Both are shaped one column wider here than on the flat
/// layout. The partitioned parent's own primary key and unique
/// constraint always carry `cohort` too.
///
/// Also checked on every leaf partition, not only the
/// parent. Postgres lets an operator add a `UNIQUE` or primary-key
/// constraint directly to one leaf, independent of the parent's own.
/// The same exclusion, at leaf scope, would silently drop it. A leaf's
/// own copy of the PARENT's harvest-owned constraint is different,
/// though. It is `pg_constraint`-propagated, linked back to the parent
/// row through `conparentid` -- a link an independently added leaf
/// constraint never carries.
///
/// The leaf-scope exclusion above required a backing
/// `pg_constraint` row before a leaf index was even a candidate. A
/// plain `CREATE UNIQUE INDEX` an operator adds directly on one leaf
/// carries no such row. No `ADD CONSTRAINT` is involved, so it was
/// never examined at all. `capture_index_defs` reads only the parent's
/// own indexes. Reverting drops every leaf outright. That index would
/// vanish silently. Candidacy no longer requires a constraint.
///
/// What still needs excluding is a leaf index Postgres itself built,
/// not one an operator added independently. Attaching a partition
/// gives its matching local index its own `pg_inherits` row.
/// `inhrelid` names the leaf index; `inhparent` names the parent's.
/// This is the same mechanism `pg_inherits` uses for tables, one level
/// down. It covers a constraint-backed propagated index and a plain
/// propagated one alike. This is proven empirically: both carry that
/// row. An independently-added leaf index carries neither it nor a
/// `pg_constraint` row. A propagated index is already covered by the
/// parent's own capture. Only an unlinked leaf index is this module's
/// to refuse.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn constraint_backed_unique_indexes_on_partitioned_parent(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(format!(
        "SELECT DISTINCT i.indexrelid::regclass::text AS v
           FROM pg_index i
           JOIN pg_class c ON c.oid = i.indrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = current_schema()
            AND (
                c.relname = 'harvest_events'
                OR c.oid IN (
                    SELECT leaf.inhrelid
                      FROM pg_inherits leaf
                      JOIN pg_class parent ON parent.oid = leaf.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
            AND i.indisunique
            AND (
                -- A plain (non-constraint-backed) index on the PARENT
                -- itself is not a candidate at all: `capture_index_defs`
                -- reads and replays every one of those unconditionally,
                -- unique or not, so it already survives a revert. Only a
                -- constraint-backed one on the parent needs excluding
                -- below. A leaf is different: `capture_index_defs` never
                -- reads a leaf's indexes, constraint-backed or plain, so
                -- every unique one there is a candidate.
                c.relname <> 'harvest_events'
                OR EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid)
            )
            AND NOT (
                -- On the parent itself: harvest's own two, by exact name
                -- and shape, backed by a never-DEFERRABLE table constraint.
                --
                -- Review finding: this revert-path predicate is separate
                -- from [`HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL`]. It
                -- checked only name, type and key columns. An operator
                -- can recreate either reserved constraint with an
                -- INCLUDEd column, a non-default opclass, or a
                -- descending column, and still pass. `capture_index_defs`
                -- excludes a constraint-backed index, so
                -- `disable_partitioning` would then recreate only the
                -- plain built-in constraint, discarding the operator's
                -- extra index properties. The checks added below match
                -- the same rigor [`HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL`]
                -- already applies.
                c.relname = 'harvest_events'
                AND EXISTS (
                    SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid
                      AND NOT con.condeferrable
                      AND i.indnatts = i.indnkeyatts
                      AND NOT EXISTS (
                              SELECT 1 FROM unnest(i.indclass) AS oc(opclass)
                                JOIN pg_opclass op ON op.oid = oc.opclass
                               WHERE NOT op.opcdefault
                          )
                      AND NOT EXISTS (
                              SELECT 1 FROM unnest(i.indoption) AS o(bits) WHERE bits <> 0
                          )
                      AND (
                          (con.conname = 'harvest_events_pkey' AND con.contype = 'p'
                           AND (SELECT array_agg(a.attname::text ORDER BY k)
                                  FROM generate_series(0, i.indnkeyatts - 1) k
                                  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
                               ) = ARRAY['id', 'cohort'])
                          OR
                          (con.conname = 'harvest_events_workflow_exec_id_event_id_key' AND con.contype = 'u'
                           AND (SELECT array_agg(a.attname::text ORDER BY k)
                                  FROM generate_series(0, i.indnkeyatts - 1) k
                                  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
                               ) = ARRAY['workflow_exec_id', 'event_id', 'cohort'])
                      )
                )
            )
            AND NOT (
                -- On a leaf: propagated from the parent's own index --
                -- constraint-backed or plain alike -- rather than added
                -- independently on the leaf itself.
                c.relname <> 'harvest_events'
                AND EXISTS (SELECT 1 FROM pg_inherits ii WHERE ii.inhrelid = i.indexrelid)
            )
            AND NOT (
                -- Harvest's own two plain indexes on the legacy partition
                -- itself, by exact name and shape: phase 2 (and
                -- `enable_sql`'s direct-path equivalent) builds these so
                -- `ATTACH PARTITION` can validate the parent's PK and
                -- unique constraint against an existing index instead of
                -- scanning. Neither backs a constraint on the legacy
                -- table -- the constraint they once backed there was
                -- dropped along with the rest of the flat layout -- and
                -- neither is `pg_inherits`-linked, since they were never
                -- attached to a parent-level partitioned index.
                --
                -- Re-running the plan over an already-converted shard
                -- renames every index still occupying its original name
                -- on the legacy partition, this pair included, gaining
                -- the suffix `{LEGACY_RENAME_SUFFIX}`. Both the plain
                -- and the renamed form are exempt here, the same way the
                -- cohort `CHECK` exemption treats its own reserved name.
                --
                -- Review finding: matched by name and key columns alone.
                -- An operator's own index can occupy one of these two
                -- reserved names with the same key columns, yet differ
                -- in a way `ATTACH PARTITION` still cares about: a
                -- predicate, an expression, a non-default opclass, a
                -- descending column, `NULLS NOT DISTINCT`, or an
                -- INCLUDEd column. Exempting it on name and columns
                -- alone would let `disable_partitioning` proceed, and
                -- the operator's index would vanish, unreplayed, when
                -- the reverted flat table's `DROP TABLE ... CASCADE`
                -- removes the legacy partition. The checks below match
                -- the full shape rigor `index_shape_check_sql` and the
                -- phase-2 invalid-index cleanup already apply before
                -- trusting one of these reserved names.
                c.relname = '{LEGACY_PARTITION}'
                AND (
                    (i.indexrelid::regclass::text IN
                         ('{LEGACY_PARTITION}_pk_idx', '{LEGACY_PARTITION}_pk_idx{LEGACY_RENAME_SUFFIX}')
                     AND i.indpred IS NULL AND i.indexprs IS NULL
                     AND i.indnkeyatts = 2 AND i.indnatts = 2
                     AND (SELECT relam FROM pg_class WHERE oid = i.indexrelid)
                         = (SELECT oid FROM pg_am WHERE amname = 'btree')
                     AND pg_get_indexdef(i.indexrelid) NOT ILIKE '%NULLS NOT DISTINCT%'
                     AND NOT EXISTS (
                             SELECT 1 FROM unnest(i.indclass) AS oc(opclass)
                               JOIN pg_opclass op ON op.oid = oc.opclass
                              WHERE NOT op.opcdefault
                         )
                     AND NOT EXISTS (
                             SELECT 1 FROM unnest(i.indoption) AS o(bits) WHERE bits <> 0
                         )
                     AND (SELECT array_agg(a.attname::text ORDER BY k)
                            FROM generate_series(0, i.indnkeyatts - 1) k
                            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
                         ) = ARRAY['id', 'cohort'])
                    OR
                    (i.indexrelid::regclass::text IN
                         ('{LEGACY_PARTITION}_exec_event_idx', '{LEGACY_PARTITION}_exec_event_idx{LEGACY_RENAME_SUFFIX}')
                     AND i.indpred IS NULL AND i.indexprs IS NULL
                     AND i.indnkeyatts = 3 AND i.indnatts = 3
                     AND (SELECT relam FROM pg_class WHERE oid = i.indexrelid)
                         = (SELECT oid FROM pg_am WHERE amname = 'btree')
                     AND pg_get_indexdef(i.indexrelid) NOT ILIKE '%NULLS NOT DISTINCT%'
                     AND NOT EXISTS (
                             SELECT 1 FROM unnest(i.indclass) AS oc(opclass)
                               JOIN pg_opclass op ON op.oid = oc.opclass
                              WHERE NOT op.opcdefault
                         )
                     AND NOT EXISTS (
                             SELECT 1 FROM unnest(i.indoption) AS o(bits) WHERE bits <> 0
                         )
                     AND (SELECT array_agg(a.attname::text ORDER BY k)
                            FROM generate_series(0, i.indnkeyatts - 1) k
                            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
                         ) = ARRAY['workflow_exec_id', 'event_id', 'cohort'])
                )
            )
            AND NOT (
                -- A plain leaf index whose SHAPE already exists on the
                -- parent is the residual of the rename-to-free-a-name
                -- step above. `enable` renames every index still on the
                -- legacy partition, indiscriminately -- not only
                -- harvest's own two -- so it also catches every plain
                -- index an operator had directly on the flat table
                -- before conversion. That index's definition was
                -- captured and replayed onto the new parent under its
                -- ORIGINAL, unsuffixed name before the rename ran, so a
                -- shape-identical index already exists there.
                --
                -- Review finding: matching by stripping
                -- `{LEGACY_RENAME_SUFFIX}` off the renamed name and
                -- looking for that exact name on the parent assumed the
                -- rename was always `original || suffix`.
                -- `bounded_rename_fn_sql` does not promise that: a name
                -- near the 63-byte limit gets truncated first, and a
                -- collision (with another renamed sibling sharing the
                -- truncated prefix) gets a numeric disambiguator spliced
                -- in before the suffix, so the renamed name need not
                -- contain the original at all. Comparing the SHAPE
                -- instead -- `pg_get_indexdef` with the leading
                -- `CREATE [UNIQUE] INDEX <name> ON [ONLY] <table>`
                -- stripped, so only `USING ... (columns) [INCLUDE (...)]
                -- [WHERE ...]` remains -- sidesteps naming entirely.
                -- `ONLY` is Postgres's own marker that a plain index
                -- created directly on a partitioned parent does not
                -- recurse to its partitions, and it is present only on
                -- that parent-side rendering, never on the leaf's own,
                -- so it has to be stripped too or an otherwise-identical
                -- pair never matches. It is also strictly safe on its
                -- own: if a shape-identical index
                -- already survives on the parent, that index alone
                -- already carries forward whatever invariant either one
                -- enforced, so a leaf-only duplicate is never anything
                -- to lose, residual or not.
                --
                -- Review finding: the stripped name and table tokens must
                -- be quote-aware, not a bare run of non-space characters.
                -- A legal quoted identifier can contain whitespace, for
                -- example a column named customer key, quoted.
                -- pg_get_indexdef renders that quote intact. A bare non-space
                -- run stops at the first space inside it, so the prefix
                -- is stripped short and the leftover fragment differs
                -- between the two sides even when the shapes match. The
                -- comparison then reports a false mismatch, and
                -- disable_partitioning refuses a revert that a
                -- plain-named index would pass. The pattern instead
                -- matches a whole quoted identifier, doubled internal
                -- quotes included, or a whole run of non-quote
                -- non-space characters.
                --
                -- Review finding: this branch never checked that the
                -- candidate leaf index itself carries no constraint.
                -- An operator can add a real `UNIQUE` constraint
                -- directly to `{LEGACY_PARTITION}`. Its backing index
                -- can coincidentally share its shape with a plain
                -- index harvest already replayed onto the parent for
                -- an unrelated reason. That coincidence is not the
                -- rename residual this branch exists to recognize.
                -- The candidate is a real constraint the operator
                -- still wants, and exempting it here means
                -- `capture_index_defs` -- which only ever replays
                -- plain indexes -- drops both the index and the
                -- constraint behind it when the legacy partition is
                -- later dropped. `NOT EXISTS (pg_constraint)` limits
                -- this branch to genuinely constraint-free candidates,
                -- the only shape a rename residual can ever have.
                c.relname = '{LEGACY_PARTITION}'
                AND NOT EXISTS (
                    SELECT 1 FROM pg_constraint con2 WHERE con2.conindid = i.indexrelid
                )
                AND EXISTS (
                    SELECT 1
                      FROM pg_index i2
                      JOIN pg_class c2 ON c2.oid = i2.indrelid
                      JOIN pg_namespace n2 ON n2.oid = c2.relnamespace
                     WHERE c2.relname = 'harvest_events'
                       AND n2.nspname = current_schema()
                       AND regexp_replace(
                               pg_get_indexdef(i2.indexrelid),
                               '^CREATE (UNIQUE )?INDEX (?:\"(?:[^\"]|\"\")*\"|[^\\s\"]+) ON (ONLY )?(?:\"(?:[^\"]|\"\")*\"|[^\\s\"]+) ', '\\1'
                           )
                         = regexp_replace(
                               pg_get_indexdef(i.indexrelid),
                               '^CREATE (UNIQUE )?INDEX (?:\"(?:[^\"]|\"\")*\"|[^\\s\"]+) ON (ONLY )?(?:\"(?:[^\"]|\"\")*\"|[^\\s\"]+) ', '\\1'
                           )
                )
            )
          ORDER BY 1"
    ))
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal [`disable_partitioning`] makes, both before its transaction
/// opens and again once it holds the revert lock.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_constraint_backed_unique_index_on_revert(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<()> {
    let bad = constraint_backed_unique_indexes_on_partitioned_parent(conn).await?;
    if bad.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to revert harvest_events: {} that cannot survive conversion unchanged \
         ({}). Each is either backed by a table constraint other than harvest's own \
         PRIMARY KEY and (workflow_exec_id, event_id) UNIQUE constraint, or an \
         independently created index on one leaf partition with no such constraint at \
         all. Either way the conversion has no way to replay it, so it would otherwise be \
         dropped silently along with the leaf it sits on. Drop the index or constraint \
         (and recreate it on the flat table yourself afterward, if it is still needed) to \
         proceed.",
        if bad.len() == 1 {
            "it carries a unique index"
        } else {
            "it carries unique indexes"
        },
        bad.join(", ")
    )))
}

/// Views, including materialized views, that depend on `harvest_events` or
/// on one of its leaf partitions.
///
/// **Why this blocks the conversion.** Postgres records a view's dependency
/// by relation OID, not by name — a materialized view the same way as an
/// ordinary one. Both conversion directions rename `harvest_events` out of
/// the way, then create the replacement under the original name. A
/// dependent view keeps pointing at the RENAMED relation. On the populated
/// path, that relation is thereafter only the pre-cutover partition. The
/// view keeps returning rows. It silently stops returning any row appended
/// after the conversion. On the empty-table path the rename target is
/// dropped outright. The dependency makes that `DROP` fail instead —
/// safer, but still not loud about the cause.
///
/// On a partitioned shard, `harvest_events` names only the
/// parent. A view can depend directly on a LEAF partition instead — Postgres
/// allows querying one by name like any other table. That view used to pass
/// this check unnoticed, then `disable_partitioning`'s `DROP ... CASCADE`
/// took the leaf, and the view with it. Matching the parent's direct
/// children too closes that gap.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn dependent_views(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(
        "SELECT DISTINCT (v_ns.nspname || '.' || v.relname) AS v
           FROM pg_depend d
           JOIN pg_rewrite r ON r.oid = d.objid
           JOIN pg_class v ON v.oid = r.ev_class
           JOIN pg_namespace v_ns ON v_ns.oid = v.relnamespace
           JOIN pg_class t ON t.oid = d.refobjid
           JOIN pg_namespace t_ns ON t_ns.oid = t.relnamespace
          WHERE t_ns.nspname = current_schema()
            AND (
                t.relname = 'harvest_events'
                OR t.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
            AND v.relkind IN ('v', 'm')
          ORDER BY 1",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal both conversion directions share.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_dependent_views(
    conn: &mut AsyncPgConnection,
    verb: &str,
) -> HarvestResult<()> {
    let views = dependent_views(conn).await?;
    if views.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to {verb} harvest_events: {} depend on it ({}). Postgres tracks a view's \
         dependency by relation OID, not by name, and the conversion renames harvest_events \
         out of the way and creates the replacement under the original name — so a dependent \
         view would keep pointing at the OLD relation, silently returning fewer rows than it \
         should from the moment this commits, rather than failing loudly. Recreating the \
         view automatically is not offered: `CREATE OR REPLACE VIEW` cannot change its \
         column list, and this module cannot know whether that is safe for yours. Drop the \
         view first (and recreate it against harvest_events afterward) to proceed.",
        if views.len() == 1 { "a view" } else { "views" },
        views.join(", ")
    )))
}

/// Operator-installed `CHECK`, foreign-key and exclusion constraints on
/// `harvest_events` or on one of its leaf partitions.
///
/// Harvest itself creates exactly one foreign key on `harvest_events` --
/// `harvest_events_workflow_exec_id_fkey`, `(workflow_exec_id)` referencing
/// `harvest_workflow_executions(id)` `ON DELETE CASCADE` -- alongside the
/// primary key and the `workflow_exec_id, event_id` unique constraint. All
/// three are handled and replayed by name elsewhere in this module, and are
/// excluded here by name, type and exact shape.
///
/// Harvest also creates exactly one `CHECK` constraint of its own:
/// `{LEGACY_PARTITION}_cohort_ck` (`CHECK (cohort < cutover)`), added
/// `NOT VALID` then validated so `ATTACH PARTITION` can skip its own
/// full-table scan. It stays behind afterward, on whichever relation
/// carries the pre-cutover rows at the time. That is `harvest_events`
/// itself during the online path's phase 3, [`LEGACY_PARTITION`] from
/// phase 4 onward.
///
/// A re-run of the plan over an already-converted shard renames every
/// constraint the bounded-rename loop finds still occupying its
/// original name. This one is included, and gains the suffix
/// `{LEGACY_RENAME_SUFFIX}`. Unlike the primary key, unique and
/// foreign-key constraints, it is never explicitly dropped afterward
/// under that renamed name. It can persist that way indefinitely. Both
/// the plain and the renamed form
/// are excluded here, by name, type and column.
///
/// Every other constraint this query finds is an operator's own.
///
/// **Why this blocks the conversion.** `CREATE TABLE ... (LIKE ...)`
/// carries none of the three, and both conversion directions build the
/// replacement relation that way. A `CHECK`, foreign-key or exclusion
/// invariant an operator added would silently stop applying to every row
/// appended after cutover, with nothing reporting the loss. Recreating it
/// automatically is not offered. A foreign key's target table, a `CHECK`
/// expression's intended semantics, and an exclusion constraint's operator
/// class and predicate are not this module's to guess.
///
/// An exclusion constraint is index-backed like a unique
/// or primary-key constraint, but `indisunique` is false for one, so
/// [`refuse_if_unique_index_without_cohort`] never sees it. It is exactly
/// as unreplayable as a `CHECK` or foreign key, though: `capture_index_defs`
/// excludes every constraint-backed index unconditionally, this one
/// included.
///
/// Unique and primary-key constraints are deliberately excluded here: every
/// one is backed by an index, so [`refuse_if_unique_index_without_cohort`]
/// already covers them.
///
/// Name alone does not identify harvest's own foreign key.
/// An operator's own foreign key could reuse the reserved name
/// `harvest_events_workflow_exec_id_fkey` on different columns, a different
/// target, or a different `ON DELETE`/`ON UPDATE` action. Name-only
/// matching would exempt it as harvest-owned, and it would then be
/// silently dropped just like an unnamed one. The exemption below also
/// verifies the local column (`workflow_exec_id`) and the referenced
/// table and column (`harvest_workflow_executions(id)`). It verifies
/// `ON DELETE CASCADE` (`confdeltype = 'c'`), the built-in `ON UPDATE NO
/// ACTION` (`confupdtype = 'a'`), and that it is not `DEFERRABLE`, too.
/// That is the same shape-over-name-alone rigor
/// [`HARVEST_OWNED_CONSTRAINT_EXEMPTION_SQL`] already applies to the
/// primary key and unique constraint.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn unreplayable_constraints(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    // The cohort-`CHECK` exemption below used to accept
    // any same-shaped bound on `{LEGACY_PARTITION}` too, not only on
    // `harvest_events`. The enable-side preflight cannot do this: the
    // real cutover is not chosen yet there. This relation is different.
    // It already carries its own attached upper bound once it exists as
    // a partition. [`list_partitions`] already parses that bound
    // robustly (issue
    // #1270 item 15's `DateStyle` fix). Read here so the exemption can
    // require an exact match against it, the same way
    // [`expected_cohort_ck_def_sql`]'s other callers do once they know
    // the real value. `None` when `harvest_events` is not yet
    // partitioned. This relation cannot carry the constraint at all
    // then. The `harvest_events`-named branch below, still shape-only,
    // is the only one that can ever match.
    let legacy_upper = list_partitions(conn)
        .await?
        .into_iter()
        .find(|p| p.name == LEGACY_PARTITION)
        .and_then(|p| p.upper);
    let legacy_cohort_ck_clause = legacy_upper.map_or_else(
        || "false".to_string(),
        |upper| {
            let expected =
                expected_cohort_ck_def_sql(&format!("{}::timestamptz", ts_literal(upper)));
            format!(
                "(t.relname = '{LEGACY_PARTITION}'
                  AND pg_get_constraintdef(con.oid) IN ({expected}, {expected} || ' NOT VALID'))"
            )
        },
    );
    let rows = diesel::sql_query(format!(
        "SELECT DISTINCT con.conname AS v
           FROM pg_constraint con
           JOIN pg_class t ON t.oid = con.conrelid
           JOIN pg_namespace n ON n.oid = t.relnamespace
          WHERE n.nspname = current_schema()
            AND (
                t.relname = 'harvest_events'
                OR t.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
            AND con.contype IN ('c', 'f', 'x')
            AND {NOT_HARVEST_FK_SQL}
            AND NOT (
                con.conname IN (
                    '{LEGACY_PARTITION}_cohort_ck',
                    '{LEGACY_PARTITION}_cohort_ck{LEGACY_RENAME_SUFFIX}'
                )
                AND con.contype = 'c'
                AND NOT con.condeferrable
                AND (SELECT array_agg(a.attname::text ORDER BY k)
                       FROM generate_subscripts(con.conkey, 1) k
                       JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[k]
                    ) = ARRAY['cohort']
                AND (
                    (t.relname = 'harvest_events' AND pg_get_constraintdef(con.oid) ~ '{LEGACY_COHORT_CK_DEF_RE}')
                    OR {legacy_cohort_ck_clause}
                )
            )
          ORDER BY 1"
    ))
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal both conversion directions share.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_unreplayable_constraints(
    conn: &mut AsyncPgConnection,
    verb: &str,
) -> HarvestResult<()> {
    let constraints = unreplayable_constraints(conn).await?;
    if constraints.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to {verb} harvest_events: {} not carried by CREATE TABLE ... (LIKE ...) ({}). \
         An operator CHECK, foreign-key or exclusion constraint would stop applying to every \
         row appended after cutover, while still existing on the relation this leaves behind. \
         Drop the constraint (and recreate it against harvest_events afterward, if it is still \
         needed) to proceed.",
        if constraints.len() == 1 {
            "a constraint is"
        } else {
            "constraints are"
        },
        constraints.join(", ")
    )))
}

/// Operator-installed triggers on `harvest_events` or on one of its leaf
/// partitions.
///
/// **Why this blocks the conversion.** `CREATE TABLE ... (LIKE ...)` does not
/// carry triggers, and both conversion directions build the replacement
/// relation that way. On the populated path an operator trigger (an audit or
/// validation trigger, say) stays on the renamed legacy table. That table
/// receives no new rows after cutover. The trigger then stops firing for
/// every event, while it still exists — nothing reports the loss. On the
/// empty path the trigger is destroyed with the table it was on.
///
/// [`EXEC_FK_TRIGGER`] is excluded by its FUNCTION
/// (`harvest_events_require_execution`), not by name alone. That function
/// is harvest's own, part of the base migration. On an unpartitioned
/// shard, `EXEC_FK_TRIGGER` cannot yet be harvest's, since only a
/// conversion creates it.
///
/// On a partitioned shard, `harvest_events` names only the
/// parent. Postgres lets an operator install a trigger directly on a LEAF
/// partition instead. That trigger used to pass this check unnoticed, then
/// `disable_partitioning`'s `DROP ... CASCADE` destroyed it along with the
/// leaf. Matching the parent's direct children too closes that gap.
///
/// The function check alone has a gap in the OTHER
/// direction from the name-only check it replaced. An operator's own
/// trigger, under its own name, could call the same function -- reusing
/// harvest's validation for a purpose of its own. The exemption now also
/// requires the reserved trigger's own name, so only harvest's actual
/// trigger, matching both, is ever exempted.
///
/// Name and function still are not the whole identity.
/// An operator's trigger could carry both but a different definition.
/// It could run `BEFORE UPDATE` in place of `BEFORE INSERT FOR EACH
/// ROW`. It could carry a `WHEN` clause, or arguments harvest's own
/// trigger never takes. The exemption now also requires
/// [`EXEC_FK_TRIGGER_TGTYPE`], no arguments, and no `WHEN` clause --
/// harvest's trigger's exact, whole shape.
///
/// Shape alone still omits `tgenabled`. Harvest's own
/// trigger is always the plain enabled state (`O`). An operator's
/// trigger matching every other check but marked `DISABLED`, `ENABLE
/// REPLICA`, or `ENABLE ALWAYS` behaves differently after conversion
/// silently changed its enable mode. The exemption now requires that
/// too.
///
/// The append-only guard (issue #1817) is exempt the same way, by its whole
/// identity. See [`not_the_append_only_guard_sql`].
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn operator_triggers(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    let not_the_guard = not_the_append_only_guard_sql();
    let rows = diesel::sql_query(format!(
        "SELECT tg.tgname AS v
           FROM pg_trigger tg
           JOIN pg_class c ON c.oid = tg.tgrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
           JOIN pg_proc p ON p.oid = tg.tgfoid
          WHERE n.nspname = current_schema()
            AND (
                c.relname = 'harvest_events'
                OR c.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
            AND NOT tg.tgisinternal
            AND NOT (tg.tgname = '{EXEC_FK_TRIGGER}'
                     AND p.proname = 'harvest_events_require_execution'
                     AND p.pronamespace = c.relnamespace
                     AND tg.tgtype = {EXEC_FK_TRIGGER_TGTYPE}
                     AND tg.tgnargs = 0
                     AND tg.tgqual IS NULL
                     AND tg.tgenabled = 'O')
            AND {not_the_guard}
          ORDER BY 1"
    ))
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal both conversion directions share.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_operator_triggers(
    conn: &mut AsyncPgConnection,
    verb: &str,
) -> HarvestResult<()> {
    let triggers = operator_triggers(conn).await?;
    if triggers.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to {verb} harvest_events: {} not carried by CREATE TABLE ... (LIKE ...) \
         ({}). An operator trigger stays on the renamed table, where it stops firing for \
         every new row from cutover onward while still existing — silent for an audit or \
         validation trigger, since nothing reports the loss. Drop the trigger first (and \
         recreate it against harvest_events afterward) to proceed.{}",
        if triggers.len() == 1 {
            "a trigger is"
        } else {
            "triggers are"
        },
        triggers.join(", "),
        // Issue #1817, issue #2259: the conversion reinstalls harvest's own
        // triggers, so recreating one by hand afterward fails with "already
        // exists".
        [
            (crate::append_only::GUARD_TRIGGER, "append-only guard"),
            (
                crate::entity_state::PROJECTION_TRIGGER,
                "entity projection trigger"
            ),
            (
                crate::external_outbox::PROJECTION_TRIGGER,
                "external outbox trigger"
            ),
        ]
        .into_iter()
        .filter(|(name, _)| triggers.iter().any(|t| t == name))
        .fold(String::new(), |mut hint, (name, what)| {
            use std::fmt::Write as _;
            let _ = write!(
                hint,
                " {name} is harvest's {what} in a changed state. Re-enable it \
                 (`ALTER TABLE harvest_events ENABLE TRIGGER {name}`) or drop it. The \
                 conversion reinstalls it, so do not recreate it."
            );
            hint
        })
    )))
}

/// Foreign keys on OTHER tables that reference `harvest_events` or one of
/// its leaf partitions.
///
/// **Why this blocks the revert.** Every constraint guard elsewhere in this
/// module filters `pg_constraint.conrelid` -- constraints defined ON
/// `harvest_events` itself. An inbound foreign key is the mirror image: it
/// is defined on some OTHER table, with `confrelid` naming `harvest_events`
/// as what it references. None of those guards see it.
///
/// `disable_partitioning` renames the partitioned parent
/// aside, rebuilds a flat `harvest_events` with `CREATE TABLE ... (LIKE
/// ...)`, then runs `DROP TABLE ... CASCADE` on the renamed original. An
/// inbound foreign key still points at that original relation by OID, so
/// `CASCADE` drops it as a dependent object right along with the table.
/// The rebuilt flat table is a brand new relation. Nothing recreates the
/// foreign key against it. The operator's referential-integrity check is
/// gone, silently, with no replacement. This is exactly the failure mode
/// [`dependent_views`] exists to catch for a view's dependency, but for a
/// constraint instead.
///
/// # Errors
///
/// [`HarvestError::Database`] if the catalog query fails.
#[cfg(feature = "db")]
pub async fn inbound_foreign_keys(conn: &mut AsyncPgConnection) -> HarvestResult<Vec<String>> {
    let rows = diesel::sql_query(
        "SELECT DISTINCT (c_ns.nspname || '.' || con.conname) AS v
           FROM pg_constraint con
           JOIN pg_class c ON c.oid = con.conrelid
           JOIN pg_namespace c_ns ON c_ns.oid = c.relnamespace
           JOIN pg_class t ON t.oid = con.confrelid
           JOIN pg_namespace t_ns ON t_ns.oid = t.relnamespace
          WHERE con.contype = 'f'
            AND t_ns.nspname = current_schema()
            AND (
                t.relname = 'harvest_events'
                OR t.oid IN (
                    SELECT i.inhrelid
                      FROM pg_inherits i
                      JOIN pg_class parent ON parent.oid = i.inhparent
                      JOIN pg_namespace pn ON pn.oid = parent.relnamespace
                     WHERE parent.relname = 'harvest_events' AND pn.nspname = current_schema()
                )
            )
          ORDER BY 1",
    )
    .load::<TextRow>(conn)
    .await
    .map_err(database_error)?;
    Ok(rows.into_iter().map(|r| r.v).collect())
}

/// The refusal `disable_partitioning` raises over an inbound foreign key.
#[cfg(feature = "db")]
pub(super) async fn refuse_if_inbound_foreign_keys(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<()> {
    let fks = inbound_foreign_keys(conn).await?;
    if fks.is_empty() {
        return Ok(());
    }
    Err(HarvestError::Config(format!(
        "refusing to revert harvest_events: {} it from another table ({}). \
         Reverting renames the partitioned parent aside, rebuilds a flat harvest_events \
         table, then drops the renamed original with CASCADE -- which silently removes \
         a foreign key still pointing at that original relation, with no replacement \
         created against the rebuilt table. Drop the foreign key (and recreate it against \
         harvest_events afterward) to proceed.",
        if fks.len() == 1 {
            "a foreign key references"
        } else {
            "foreign keys reference"
        },
        fks.join(", ")
    )))
}
