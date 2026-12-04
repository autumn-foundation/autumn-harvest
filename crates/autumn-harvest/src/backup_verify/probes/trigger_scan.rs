//! The scan of one shard for completion-trigger fires it recorded as delivered.

use diesel::sql_types::{Integer, Nullable, Text, Timestamptz};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use uuid::Uuid;

use super::MAX_FINDING_SAMPLES;

/// One row of the completion-trigger fire scan, before its target name
/// is resolved to a final value.
///
/// `fire_target_workflow_name` is the name the fires row itself
/// recorded at relay time (issue #1401 migration).
/// `trigger_target_workflow_name` is the CURRENT name on the trigger
/// definition, a fallback for a fire predating that migration. See
/// [`collect_trigger_fires`].
#[derive(diesel::QueryableByName)]
struct TriggerFireRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    source_exec_id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    trigger_id: Uuid,
    #[diesel(sql_type = Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    fired_at: Timestamp,
    #[diesel(sql_type = Nullable<Integer>)]
    target_shard: Option<i32>,
    #[diesel(sql_type = Nullable<Text>)]
    fire_target_workflow_name: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    trigger_target_workflow_name: Option<String>,
}

/// Cap on pages read scanning completion-trigger fires -- mirrors
/// [`MAX_REFERENCE_SCAN_PAGES`](crate::backup_verify::MAX_REFERENCE_SCAN_PAGES). A runaway guard, not a tuning knob.
pub(super) const MAX_TRIGGER_FIRE_SCAN_PAGES: usize = 1_000;

/// One page of [`scan_completion_trigger_fires`], keyset-paginated on
/// the fires table's own primary key `(source_exec_id, trigger_id)`.
async fn fetch_trigger_fire_page(
    conn: &mut AsyncPgConnection,
    page: i64,
    cursor: Option<(Uuid, Uuid)>,
) -> Result<Vec<TriggerFireRow>, String> {
    let after = match cursor {
        Some(_) => "AND (f.source_exec_id, f.trigger_id) > ($1, $2) ",
        None => "",
    };
    let sql = format!(
        "SELECT f.source_exec_id, f.trigger_id, f.fired_at, \
                 f.target_shard, \
                 f.target_workflow_name AS fire_target_workflow_name, \
                 t.target_workflow_name AS trigger_target_workflow_name \
             FROM harvest_completion_trigger_fires f \
             LEFT JOIN harvest_completion_triggers t ON t.id = f.trigger_id \
             WHERE f.outcome IS NULL \
               AND NOT EXISTS ( \
                 SELECT 1 FROM harvest_completion_trigger_outbox o \
                 WHERE o.source_exec_id = f.source_exec_id \
                   AND o.trigger_id = f.trigger_id \
               ) \
             {after}\
             ORDER BY f.source_exec_id, f.trigger_id \
             LIMIT {page}"
    );
    let query = diesel::sql_query(sql);
    match cursor {
        Some((exec, trig)) => {
            query
                .bind::<diesel::sql_types::Uuid, _>(exec)
                .bind::<diesel::sql_types::Uuid, _>(trig)
                .load(conn)
                .await
        }
        None => query.load(conn).await,
    }
    .map_err(|e| format!("completion-trigger fire scan failed: {e}"))
}

/// Scan this shard for completion-trigger fires it recorded as delivered
/// (issue #1401).
///
/// `outcome IS NULL` alone is NOT proof of delivery. It is set the
/// moment the trigger fires, in the same transaction that inserts the
/// cross-shard outbox row. This is before any relay attempt. A fire
/// still waiting on the outbox scanner, or parked behind a
/// `QuotaExceeded` backoff, has `outcome IS NULL` too. Adjudicating it
/// as delivered would report an ordinary backlog as a lost relay.
///
/// The actual "confirmed delivered" signal is `outcome IS NULL` AND no
/// `harvest_completion_trigger_outbox` row remains for this
/// `(source_exec_id, trigger_id)`. `relay_gate_checked_start` deletes
/// that row only after the target-shard start committed, or an
/// any-state existence check found the target already there. A
/// same-shard fire never had an outbox row at all -- it is filtered out
/// later by [`crate::backup_verify::route_trigger_fires`], not here. A row with a
/// RESOLVED outcome (`condition_unmet`/`admission_blocked`) started
/// nothing on any shard, so it is excluded outright.
///
/// **Residual gap for fires rejected before this fix shipped** (issue
/// #1401). `enforce_completion_triggers_outbox_with_codecs` now sets
/// `outcome = 'payload_too_large'` in the same transaction as the
/// outbox delete. A fire it permanently rejects is excluded above like
/// any other RESOLVED outcome. A fire an OLDER build rejected the same
/// way has `outcome IS NULL` and no outbox row instead, since that
/// write did not exist yet. This is the identical shape this scan
/// reads as a candidate for adjudication. Nothing durable records
/// which case applies. So this scan cannot tell a pre-fix rejection
/// from a genuinely lost relay after the fact. This is the same
/// category of unfixable-after-the-fact gap as the pre-migration
/// `target_shard`/`target_workflow_name` reconstruction documented on
/// [`route_trigger_fires`](crate::backup_verify::trigger_routing::route_trigger_fires). It is scoped to fires rejected before this
/// deploy, not to fires written before the migration.
///
/// Each row stands alone. Unlike the event scan, no group spans more
/// than one row, so plain keyset pagination on the primary key
/// `(source_exec_id, trigger_id)` cannot split anything.
async fn scan_completion_trigger_fires(
    conn: &mut AsyncPgConnection,
    limit: i64,
) -> Result<(Vec<TriggerFireRow>, Option<String>), String> {
    let page = limit.max(1);
    let mut rows: Vec<TriggerFireRow> = Vec::new();
    let mut cursor: Option<(Uuid, Uuid)> = None;

    for _ in 0..MAX_TRIGGER_FIRE_SCAN_PAGES {
        let loaded = fetch_trigger_fire_page(conn, page, cursor).await?;
        let exhausted = i64::try_from(loaded.len()).unwrap_or(i64::MAX) < page;
        if let Some(last) = loaded.last() {
            cursor = Some((last.source_exec_id, last.trigger_id));
        }
        rows.extend(loaded);
        if exhausted {
            return Ok((rows, None));
        }
    }

    // The budget ran out with the last page full (issue #1401). A
    // qualifying-row count that is an exact multiple
    // of `page` looks the same as genuine truncation. `len < page`
    // never fires when every page, including the true last one, comes
    // back full.
    //
    // A same-sized confirming PAGE just moves that boundary one page
    // later (issue #1401). Any fixed-size fetch
    // has a count where a full result is genuinely the end. An
    // EXISTENCE probe does not: fetch at most one row past the cursor.
    // Empty proves nothing remains, for any qualifying-row count. One
    // row proves the opposite, just as certainly.
    //
    // That one confirmation row is deliberately NOT added to `rows`
    // (issue #1401). Appending it, then unconditionally
    // reporting truncation, made the truncation message lie exactly
    // when the qualifying count was one row over budget. That row was
    // in fact adjudicated, yet "the remainder was NOT adjudicated"
    // still printed. Leaving it out keeps `rows.len()` and the
    // message consistent in every case, at the cost of discarding one
    // already-fetched row when truncation is genuine.
    let confirmation = fetch_trigger_fire_page(conn, 1, cursor).await?;
    if confirmation.is_empty() {
        return Ok((rows, None));
    }

    let truncation = format!(
        "completion-trigger fire scan hit its page ceiling after {} rows \
             ({MAX_TRIGGER_FIRE_SCAN_PAGES} pages of probe_limit={page}); the \
             remainder was NOT adjudicated (raise --probe-limit)",
        rows.len()
    );
    Ok((rows, Some(truncation)))
}

/// What one shard's completion-trigger fire scan produced.
pub(super) struct CollectedTriggerFires {
    pub(super) fires: Vec<crate::backup_verify::ResolvedFire>,
    pub(super) truncation: Option<String>,
    /// Fail-closed note when a fire names a trigger definition that no
    /// longer exists, so its target could not be derived.
    pub(super) undecodable: Option<String>,
}

/// Scan and resolve this shard's completion-trigger fires.
///
/// Split out of `verify_shard` to keep the scan and the per-row
/// resolution separately readable, mirroring `collect_refs`.
///
/// Prefers `fire_target_workflow_name` (recorded at relay time, issue
/// #1401 migration) over `trigger_target_workflow_name` (the trigger
/// definition's CURRENT name, a fallback for a pre-migration fire).
/// Only a pre-migration fire whose trigger definition has since been
/// deleted has neither.
pub(super) async fn collect_trigger_fires(
    conn: &mut AsyncPgConnection,
    limit: i64,
) -> Result<CollectedTriggerFires, String> {
    let (rows, truncation) = scan_completion_trigger_fires(conn, limit).await?;
    let mut fires = Vec::with_capacity(rows.len());
    // Bounded like `undecodable_samples` in `fold_reference_events`: a
    // static trigger removed while fires still reference it can affect
    // every row the scan admits, up to `limit`. The count stays exact;
    // only the joined sample text is capped.
    let mut missing_trigger_samples = Vec::new();
    let mut missing_trigger_count: u64 = 0;
    for row in rows {
        if let Some(target_workflow_name) = row
            .fire_target_workflow_name
            .or(row.trigger_target_workflow_name)
        {
            fires.push(crate::backup_verify::ResolvedFire {
                source_exec_id: row.source_exec_id,
                trigger_id: row.trigger_id,
                fired_at: row.fired_at,
                target_workflow_name,
                target_shard: row.target_shard,
            });
        } else {
            if missing_trigger_samples.len() < MAX_FINDING_SAMPLES {
                missing_trigger_samples.push(format!("{}/{}", row.source_exec_id, row.trigger_id));
            }
            missing_trigger_count += 1;
        }
    }
    let undecodable = (missing_trigger_count > 0).then(|| {
        format!(
            "{missing_trigger_count} completion-trigger fire(s) name a trigger \
                 definition that no longer exists, so their target could not be \
                 derived: {}",
            missing_trigger_samples.join(", ")
        )
    });
    Ok(CollectedTriggerFires {
        fires,
        truncation,
        undecodable,
    })
}
