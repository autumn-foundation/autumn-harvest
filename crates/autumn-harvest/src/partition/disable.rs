//! Conversion of `harvest_events` back to the flat layout.

#[cfg(feature = "db")]
use super::catalog::TextRow;
#[cfg(feature = "db")]
use super::catalog::detect_layout;
#[cfg(feature = "db")]
use super::constants::we_created_at_idx_owned_check_sql;
#[cfg(feature = "db")]
use super::enable::copy_acl_sql;
#[cfg(feature = "db")]
use super::preflight::constraint_backed_unique_indexes_on_partitioned_parent;
#[cfg(feature = "db")]
use super::preflight::dependent_views;
#[cfg(feature = "db")]
use super::preflight::inbound_foreign_keys;
#[cfg(feature = "db")]
use super::preflight::operator_triggers;
#[cfg(feature = "db")]
use super::preflight::refuse_if_constraint_backed_unique_index_on_revert;
#[cfg(feature = "db")]
use super::preflight::refuse_if_dependent_views;
#[cfg(feature = "db")]
use super::preflight::refuse_if_inbound_foreign_keys;
#[cfg(feature = "db")]
use super::preflight::refuse_if_operator_triggers;
#[cfg(feature = "db")]
use super::preflight::refuse_if_row_security;
#[cfg(feature = "db")]
use super::preflight::refuse_if_unreplayable_constraints;
#[cfg(feature = "db")]
use super::preflight::row_security_config;
#[cfg(feature = "db")]
use super::preflight::unreplayable_constraints;
#[cfg(feature = "db")]
use super::sql::bounded_rename_name;
#[cfg(feature = "db")]
use super::sql::capture_index_defs;
#[cfg(feature = "db")]
use super::sql::exec;
#[cfg(feature = "db")]
use super::sql::quote_ident;
#[cfg(feature = "db")]
use super::sql::scalar_bool;
#[cfg(feature = "db")]
use crate::error::HarvestError;
#[cfg(feature = "db")]
use crate::error::HarvestResult;
#[cfg(feature = "db")]
use crate::error::database_error;
#[cfg(feature = "db")]
use diesel_async::AsyncConnection;
#[cfg(feature = "db")]
use diesel_async::AsyncPgConnection;
#[cfg(feature = "db")]
use diesel_async::RunQueryDsl;

/// Revert this shard to the ordinary unpartitioned table.
///
/// Copies every surviving row back into a plain table, restores the foreign key
/// and drops the partitioned parent. This **rewrites the whole table**. It is
/// an operator escape hatch, and the reset the test suite uses to run the
/// same assertions against both layouts. Do not run it on a large live
/// deployment without a window.
///
/// A no-op on an already-unpartitioned shard.
///
/// # Errors
///
/// [`HarvestError::Database`] if any step fails; the whole revert is one
/// transaction, so a failure leaves the partitioned layout intact.
#[cfg(feature = "db")]
// One transaction of sequential DDL; splitting it would scatter a single
// reversal across helpers that only ever run in this order.
#[allow(clippy::too_many_lines)]
pub async fn disable_partitioning(
    conn: &mut AsyncPgConnection,
) -> HarvestResult<Option<DisableReport>> {
    if !detect_layout(conn).await?.is_partitioned() {
        return Ok(None);
    }
    // The reverse swap has the identical property. `disable` rebuilds a flat
    // table with `LIKE` and replays the grants onto it. So a policy added after
    // the conversion would be dropped while access is restored.
    refuse_if_row_security(conn, "revert").await?;
    // Same reason as `enable`'s check: a view depending on the partitioned
    // parent would keep pointing at the renamed relation, not the reclaimed
    // flat table.
    refuse_if_dependent_views(conn, "revert").await?;
    // Same reason again: a trigger `CREATE TABLE ... (LIKE ...)` did not
    // carry stays on the partitioned parent being reclaimed, not the flat
    // table `disable` builds in its place.
    refuse_if_operator_triggers(conn, "revert").await?;
    // Same reason once more. A CHECK, foreign-key or exclusion constraint
    // `CREATE TABLE ... (LIKE ...)` did not carry stays on the partitioned
    // parent being reclaimed. It does not follow to the flat table
    // `disable` builds in its place.
    refuse_if_unreplayable_constraints(conn, "revert").await?;
    // Same reason as `enable_partitioning`'s own check, the reverse
    // direction. An operator's own constraint-backed unique index is
    // shaped one column wider here than on the flat layout. The
    // partitioned parent's own constraints always carry `cohort` too.
    // It is excluded from `capture_index_defs` unconditionally all the
    // same, and nothing else replays it.
    refuse_if_constraint_backed_unique_index_on_revert(conn).await?;
    // Every constraint guard above filters `conrelid` --
    // constraints defined ON harvest_events. An inbound foreign key from
    // another table is the mirror image, invisible to all of them. The
    // `DROP TABLE ... CASCADE` below would silently take it out, along
    // with the renamed original relation it still points at. No
    // replacement is ever created against the rebuilt flat table.
    refuse_if_inbound_foreign_keys(conn).await?;
    let report = Box::pin(
        conn.transaction::<DisableReport, HarvestError, _>(async |conn| {
            // The dependent-view and operator-trigger checks
            // above ran in a separate round-trip, before this transaction
            // even opened. That is well before anything here takes a lock
            // stronger than ACCESS SHARE. A view or trigger created in that
            // gap could commit before the rename further down. So could
            // one created during the row deletes below, which lock only
            // the rows they touch. Either way it would then be destroyed
            // when the reclaimed parent is dropped. `LOCK TABLE` on a
            // partitioned parent recurses onto every partition by
            // default, so this also covers a view or trigger attached
            // directly to a leaf. Recheck both now, under the lock this
            // revert holds for the rest of the transaction.
            exec(conn, "LOCK TABLE harvest_events IN ACCESS EXCLUSIVE MODE").await?;
            let views = dependent_views(conn).await?;
            if !views.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: {} depend on it ({}), created \
                     after the preflight check ran but before this transaction's ACCESS \
                     EXCLUSIVE lock. Drop the view (and recreate it against \
                     harvest_events afterward), then re-run.",
                    if views.len() == 1 { "a view" } else { "views" },
                    views.join(", ")
                )));
            }
            let triggers = operator_triggers(conn).await?;
            if !triggers.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: {} not carried by CREATE TABLE \
                     ... (LIKE ...) ({}), installed after the preflight check ran but \
                     before this transaction's ACCESS EXCLUSIVE lock. Drop the trigger \
                     (and recreate it against harvest_events afterward), then re-run.",
                    if triggers.len() == 1 {
                        "a trigger is"
                    } else {
                        "triggers are"
                    },
                    triggers.join(", ")
                )));
            }
            // The view and trigger rechecks above closed
            // the gap between the pre-lock preflight and this lock, for
            // those two guards. Not for row security, though. The swap
            // keeps the grants and loses `relrowsecurity` and every
            // `pg_policy` row, exactly like the original preflight
            // documents. An operator enabling RLS or adding a policy in
            // that same gap would have it silently dropped by the
            // `LIKE`-built replacement below.
            let (rls_enabled, policies) = row_security_config(conn).await?;
            if rls_enabled || !policies.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: it carries row security ({}), \
                     configured after the preflight check ran but before this \
                     transaction's ACCESS EXCLUSIVE lock. Drop the policy (and \
                     DISABLE ROW LEVEL SECURITY) if obsolete, or reproduce it on the \
                     flat layout by hand afterward, then re-run.",
                    if policies.is_empty() {
                        "row level security is enabled, with no policy".to_string()
                    } else {
                        policies.join(", ")
                    }
                )));
            }
            // The view, trigger and row-security rechecks
            // above closed the identical preflight-to-lock gap for a
            // CHECK, foreign-key or exclusion constraint too. Same reason
            // as `refuse_if_unreplayable_constraints` above, under the
            // same lock this revert holds for the rest of the
            // transaction.
            let constraints = unreplayable_constraints(conn).await?;
            if !constraints.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: {} not carried by CREATE TABLE \
                     ... (LIKE ...) ({}), added after the preflight check ran but before \
                     this transaction's ACCESS EXCLUSIVE lock. Drop the constraint (and \
                     recreate it against harvest_events afterward, if it is still \
                     needed), then re-run.",
                    if constraints.len() == 1 {
                        "a constraint is"
                    } else {
                        "constraints are"
                    },
                    constraints.join(", ")
                )));
            }
            // Same reason again: an operator's own constraint-backed
            // unique index, added in that identical gap, is excluded from
            // `capture_index_defs` below unconditionally either way.
            let bad_unique = constraint_backed_unique_indexes_on_partitioned_parent(conn).await?;
            if !bad_unique.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: {} backed by a table constraint \
                     other than harvest's own PRIMARY KEY and (workflow_exec_id, event_id) \
                     UNIQUE constraint ({}), added after the preflight check ran but before \
                     this transaction's ACCESS EXCLUSIVE lock. Drop the constraint (and \
                     recreate it on the flat table afterward, if it is still needed), then \
                     re-run.",
                    if bad_unique.len() == 1 {
                        "it carries a unique index"
                    } else {
                        "it carries unique indexes"
                    },
                    bad_unique.join(", ")
                )));
            }
            // Same reason again: an inbound foreign key from another
            // table, added in that identical gap, is invisible to every
            // `conrelid`-filtered guard above. It would be silently
            // dropped by the `CASCADE` below.
            let inbound_fks = inbound_foreign_keys(conn).await?;
            if !inbound_fks.is_empty() {
                return Err(HarvestError::Config(format!(
                    "refusing to revert harvest_events: {} it from another table ({}), \
                     added after the preflight check ran but before this transaction's \
                     ACCESS EXCLUSIVE lock. Drop the foreign key (and recreate it against \
                     harvest_events afterward), then re-run.",
                    if inbound_fks.len() == 1 {
                        "a foreign key references"
                    } else {
                        "foreign keys reference"
                    },
                    inbound_fks.join(", ")
                )));
            }

            let index_defs = capture_index_defs(conn).await?;

            // The flat layout restores `UNIQUE (workflow_exec_id, event_id)` and
            // the `ON DELETE CASCADE` foreign key. The partitioned layout
            // deliberately permits rows that violate BOTH. So rebuilding them
            // over the live data fails. The operator escape hatch would then be
            // unavailable on exactly the shards that ran long enough to need it:
            //
            //   * ORPHANS are the design's own garbage. Deleting an execution
            //     leaves its events behind for the sweeper. The sweeper only
            //     collects at whole-partition granularity, so a converted shard
            //     essentially always has some. They violate the FK.
            //   * DUPLICATE (workflow_exec_id, event_id) rows can exist from the
            //     residual window the insert trigger cannot close. Two appends
            //     of the same event_id in flight at once can land in different
            //     cohorts. They violate the unique constraint.
            //
            // Both are removed here, so they cannot blow up the `ALTER TABLE`.
            // Both counts are reported, so an operator need not infer silently
            // discarded rows.
            let orphans = diesel::sql_query(
                "DELETE FROM harvest_events e
              WHERE NOT EXISTS (
                  SELECT 1 FROM harvest_workflow_executions x WHERE x.id = e.workflow_exec_id
              )",
            )
            .execute(conn)
            .await
            .map_err(database_error)?;

            // Keep the LOWEST `id` of each duplicate group. It is the first row
            // written for that `(execution, event_id)`. Every earlier read
            // already ordered it first.
            let duplicates = diesel::sql_query(
                "DELETE FROM harvest_events e
              WHERE EXISTS (
                  SELECT 1 FROM harvest_events k
                   WHERE k.workflow_exec_id = e.workflow_exec_id
                     AND k.event_id = e.event_id
                     AND k.id < e.id
              )",
            )
            .execute(conn)
            .await
            .map_err(database_error)?;
            exec(conn, "ALTER SEQUENCE harvest_events_id_seq OWNED BY NONE").await?;
            exec(
                conn,
                "ALTER TABLE harvest_events RENAME TO harvest_events_partitioned",
            )
            .await?;
            // Rename the parent's constraints/indexes so the flat table can reclaim
            // their names, exactly as the enable path does in reverse.
            //
            // The target is never a bare `{r.v}__old`: see
            // `bounded_rename_fn_sql` for why that silently fails to free a
            // name already at Postgres's 63-byte identifier limit.
            for (list_sql, rename_tmpl, table_scope) in [
                (
                    "SELECT conname AS v FROM pg_constraint \
                 WHERE conrelid = 'harvest_events_partitioned'::regclass",
                    "ALTER TABLE harvest_events_partitioned RENAME CONSTRAINT {q} TO {t}",
                    Some("harvest_events_partitioned"),
                ),
                (
                    "SELECT indexname AS v FROM pg_indexes \
                 WHERE schemaname = current_schema() \
                   AND tablename = 'harvest_events_partitioned'",
                    "ALTER INDEX {q} RENAME TO {t}",
                    None,
                ),
            ] {
                let rows = diesel::sql_query(list_sql)
                    .load::<TextRow>(conn)
                    .await
                    .map_err(database_error)?;
                for r in rows {
                    let target = bounded_rename_name(conn, table_scope, &r.v, "__old").await?;
                    exec(
                        conn,
                        // Both sides quoted: a mixed-case or special-character
                        // name (a user-added index on harvest_events) would
                        // otherwise be case-folded or produce invalid syntax.
                        &rename_tmpl
                            .replace("{q}", &quote_ident(&r.v))
                            .replace("{t}", &quote_ident(&target)),
                    )
                    .await?;
                }
            }
            exec(
                conn,
                "CREATE TABLE harvest_events \
             (LIKE harvest_events_partitioned INCLUDING DEFAULTS INCLUDING COMMENTS)",
            )
            .await?;
            // `LIKE` copies no ACLs and no owner. Without this, the escape
            // hatch locks a separately-granted runtime role out of
            // `harvest_events`, as the conversion does. See `copy_acl_sql`.
            exec(
                conn,
                &copy_acl_sql("harvest_events_partitioned", "harvest_events"),
            )
            .await?;
            // `INCLUDING DEFAULTS` copies the PARTITIONED parent's cohort
            // default, `harvest_event_cohort(clock_timestamp())`, onto the flat
            // table, where it does not belong. Left alone, every append after a
            // revert stamps a live cohort into a column the unpartitioned
            // layout treats as inert. A later `enable` then fails: every row
            // written in the current cohort violates its legacy
            // `CHECK (cohort < cutover)`. Reverting would become a one-way door,
            // on the one path the documentation offers an operator for that.
            exec(
                conn,
                "ALTER TABLE harvest_events \
                 ALTER COLUMN cohort SET DEFAULT '-infinity'::timestamptz",
            )
            .await?;
            exec(
                conn,
                "INSERT INTO harvest_events SELECT * FROM harvest_events_partitioned",
            )
            .await?;
            // Reset the partition key to the inert sentinel the unpartitioned
            // layout is defined to carry.
            //
            // Without this, reverting is a ONE-WAY DOOR. The copied rows keep
            // the real cohorts they were written with. A later `enable`
            // computes `cutover = harvest_event_cohort(now())`. It attaches the
            // legacy table with `CHECK (cohort < cutover)`. Every row written
            // in the current cohort violates that, so the conversion fails
            // outright. An operator who rolled back could never roll forward
            // again, on the one path the documentation offers for that.
            //
            // Free here: `disable` already rewrites the whole table.
            exec(
                conn,
                "UPDATE harvest_events SET cohort = '-infinity'::timestamptz \
                 WHERE cohort <> '-infinity'::timestamptz",
            )
            .await?;
            // Issue #1817: `LIKE` copies no triggers, so reinstall the
            // append-only guard on the flat table. Keep it after the `cohort`
            // reset above: the guard rejects a `cohort` change.
            exec(conn, &crate::append_only::create_guard_trigger_sql()).await?;
            // Issue #2259: the entity projection trigger. The rows are
            // already copied, so it fires for no old row.
            exec(conn, &crate::entity_state::create_projection_trigger_sql()).await?;
            // The external outbox trigger. The rows are already copied, and
            // the pending table keeps their ids.
            exec(
                conn,
                &crate::external_outbox::create_projection_trigger_sql(),
            )
            .await?;
            exec(
                conn,
                "ALTER TABLE harvest_events ADD CONSTRAINT harvest_events_pkey PRIMARY KEY (id)",
            )
            .await?;
            exec(
                conn,
                "ALTER TABLE harvest_events \
             ADD CONSTRAINT harvest_events_workflow_exec_id_event_id_key \
             UNIQUE (workflow_exec_id, event_id)",
            )
            .await?;
            exec(
                conn,
                "ALTER TABLE harvest_events ADD CONSTRAINT harvest_events_workflow_exec_id_fkey \
             FOREIGN KEY (workflow_exec_id) REFERENCES harvest_workflow_executions(id) \
             ON DELETE CASCADE",
            )
            .await?;
            for def in &index_defs {
                exec(conn, def).await?;
            }
            exec(
                conn,
                "ALTER SEQUENCE harvest_events_id_seq OWNED BY harvest_events.id",
            )
            .await?;
            exec(conn, "DROP TABLE harvest_events_partitioned CASCADE").await?;
            // Issue #1270 item 13: `harvest partition enable` (and `plan`)
            // creates this index as part of opting in. The migration itself
            // is inert and never builds it, precisely so a deployment that
            // never opts in never pays for it. `disable` is the reverse of
            // `enable`, so it is the path that removes it again,
            // symmetrically. The FK restored above makes the partitioned
            // drop gate's index moot on the flat layout anyway.
            //
            // `enable`'s `CREATE INDEX IF NOT EXISTS` leaves
            // an operator's own pre-existing index of this exact name
            // untouched, so it never becomes harvest's to remove. Dropping
            // by name alone would delete that unrelated index. A shape
            // check alone is not enough either — an operator's own index
            // can happen to have the identical shape. Drop it only when
            // `enable` tagged it AND its shape still matches.
            if scalar_bool(conn, &we_created_at_idx_owned_check_sql()).await? {
                exec(conn, "DROP INDEX idx_harvest_we_created_at").await?;
            }
            Ok(DisableReport {
                orphans_removed: orphans,
                duplicates_removed: duplicates,
            })
        }),
    )
    .await?;
    Ok(Some(report))
}

/// What [`disable_partitioning`] had to discard to rebuild the flat layout's
/// constraints.
///
/// Both counts are normally the first two numbers an operator wants after a
/// revert. Both are rows that existed a moment ago and no longer do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct DisableReport {
    /// Event rows whose owning execution no longer existed. The partitioned
    /// layout's designed garbage; the flat layout's foreign key forbids them.
    pub orphans_removed: usize,
    /// Duplicate `(workflow_exec_id, event_id)` rows beyond the first. Zero on
    /// any shard that never hit the residual append race.
    pub duplicates_removed: usize,
}
