//! Phase 2: replay verification.

use diesel::sql_types::{BigInt, Integer, Nullable, Text, Timestamptz, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;

use serde_json::Value;

use crate::error::{HarvestError, HarvestResult, database_error};
use crate::payload_codec::PayloadCodecs;
use crate::types::ExecutionId;

use super::stage::read_json;
use crate::shard_rebalance::{history_fingerprint, raw_history_fingerprint};

// ── Phase 2: replay verification ─────────────────────────────────────────

/// Replay-verify the staged copy against the source, **before** any cutover.
///
/// Two independent checks, both of which must pass:
///
/// 1. **Verbatim rows.** The raw stored `harvest_events` tuples
///    (`event_id`, `event_type`, `event_data`, `timestamp`) must be
///    byte-identical. This is what proves the append-only log was copied and
///    not re-derived, and it is only satisfiable if nothing was appended,
///    reordered or rewritten. It needs no codec: `event_data` is compared
///    as stored, ciphertext and all.
/// 2. **Identical replay.** Both histories must decode under the configured
///    codecs and produce the same [`history_fingerprint`] — the same decoded
///    events *and* the same next-command state.
///
/// `codecs` not registering a payload's codec or key at all (issue
/// #1317) degrades to check 1 alone, rather than refusing to migrate
/// every encrypted deployment. The `harvest` CLI's shard commands have
/// no way to obtain an application's own encryption keys; only the
/// deployment that embeds Harvest does. The returned fingerprint is
/// then prefixed `raw:`. It hashes the byte-identical raw rows check 1
/// already verified, instead of the decoded events check 2 could not
/// produce. Any OTHER decode failure (a genuinely malformed payload,
/// say) still fails verification: only [`HarvestError::UnknownCodecKey`]
/// and [`HarvestError::UnknownPayloadCodec`] trigger this.
///
/// Resolve check 2 (identical replay) into the agreed fingerprint, given
/// each side's codec-decoded history. Split out of [`verify_target_copy`]
/// to keep that function under clippy's line-count lint.
///
/// `codecs` not registering a payload's codec or key at all (issue
/// #1317) degrades to the raw fingerprint of `source_raw`. See
/// [`verify_target_copy`]'s own doc comment for the full rationale.
/// The OTHER side must be `Ok` or itself an allowed unknown-codec
/// error. A genuine failure there -- a database error, a malformed
/// payload -- still propagates. Matching it with a wildcard would
/// report successful raw verification over a history read that
/// actually failed.
fn resolve_migration_fingerprint(
    exec_id: ExecutionId,
    source_result: HarvestResult<crate::store::EventHistory>,
    target_result: HarvestResult<crate::store::EventHistory>,
    source_raw: &Value,
) -> HarvestResult<String> {
    match (source_result, target_result) {
        (Ok(source_history), Ok(target_history)) => {
            let source_fingerprint = history_fingerprint(&source_history.events);
            let target_fingerprint = history_fingerprint(&target_history.events);
            if source_fingerprint != target_fingerprint {
                return Err(HarvestError::NonDeterministic {
                    reason: format!(
                        "shard migration of {exec_id} failed replay verification: the \
                         copied history replays to a different next-command state \
                         (source {source_fingerprint}, target {target_fingerprint})"
                    ),
                    details: Box::new(crate::error::NonDeterministicDetails {
                        event_index: None,
                        expected: Some(source_fingerprint),
                        actual: Some(target_fingerprint),
                        workflow_type: None,
                        build_id: None,
                    }),
                });
            }
            Ok(source_fingerprint)
        }
        (
            Ok(_)
            | Err(HarvestError::UnknownCodecKey { .. } | HarvestError::UnknownPayloadCodec { .. }),
            Err(HarvestError::UnknownCodecKey { .. } | HarvestError::UnknownPayloadCodec { .. }),
        )
        | (
            Err(HarvestError::UnknownCodecKey { .. } | HarvestError::UnknownPayloadCodec { .. }),
            Ok(_),
        ) => Ok(format!("raw:{}", raw_history_fingerprint(source_raw))),
        (Err(e), _) | (_, Err(e)) => Err(e),
    }
}

/// Returns the agreed fingerprint. A failure aborts the migration with the
/// source untouched.
///
/// # Errors
///
/// [`HarvestError::Database`] on query failure, or
/// [`HarvestError::NonDeterministic`] when the copy does not verify.
pub async fn verify_target_copy(
    source: &mut AsyncPgConnection,
    target: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    codecs: &PayloadCodecs,
) -> HarvestResult<String> {
    const RAW_SQL: &str = "\
        SELECT COALESCE(jsonb_agg(jsonb_build_array( \
                   ev.event_id, ev.event_type, ev.event_data, ev.timestamp) \
               ORDER BY ev.event_id), '[]'::jsonb) AS payload \
        FROM harvest_events ev WHERE ev.workflow_exec_id = $1";

    let source_raw = read_json(source, RAW_SQL, exec_id).await?;
    let target_raw = read_json(target, RAW_SQL, exec_id).await?;
    if source_raw != target_raw {
        return Err(HarvestError::NonDeterministic {
            reason: format!(
                "shard migration of {exec_id} did not copy history verbatim: the \
                 target's stored event rows differ from the source's"
            ),
            details: Box::new(crate::error::NonDeterministicDetails {
                event_index: None,
                expected: None,
                actual: None,
                workflow_type: None,
                build_id: None,
            }),
        });
    }

    let source_result = crate::store::load_history_with_codecs(source, exec_id, codecs).await;
    let target_result = crate::store::load_history_with_codecs(target, exec_id, codecs).await;
    let fingerprint =
        resolve_migration_fingerprint(exec_id, source_result, target_result, &source_raw)?;

    // Stamp the high-water mark of THE HISTORY THIS CALL ACTUALLY VERIFIED.
    // It comes from `source_raw`, the very rows the byte-identity check
    // above compared. It is not re-queried here.
    //
    // A re-query would reopen the hole the mark exists to close, one step
    // earlier. The source can wake, run a decision cycle, append and
    // re-park between the fingerprint reads and this UPDATE. A fresh mark
    // would then record a history that was never copied. The cutover would
    // find both quiescence and the mark unchanged, and seal. That cycle is
    // lost silently: exactly the failure the guard exists for, with a
    // shorter window.
    //
    // Binding what was read makes the mark and the verified copy the same
    // artifact by construction. If the source moved on in the meantime,
    // the mark no longer matches the live history. The cutover then
    // declines, which is the fail-closed direction.
    let (verified_count, verified_max) = history_high_water_mark(&source_raw);

    // The same fail-closed shape for legal holds (issue #1317). Re-read
    // NOW, right before the stamp. A hold placed or released between
    // `stage_copy`'s snapshot and this read is the window the cutover
    // guard cannot close on its own. This read shrinks it to nothing.
    let legal_hold_set_at = read_legal_hold_set_at(source, exec_id).await?;

    // The window this read alone cannot close: a hold placed or released
    // between `stage_copy`'s snapshot and THIS read is invisible here.
    // The staged target still carries whatever `stage_copy` saw.
    // Comparing the live source value against the STAGED target's own
    // copy of the same column catches exactly that drift. They must
    // still agree, or the staged copy is stale. Verification must then
    // fail rather than authorize a cutover onto it.
    let staged_legal_hold_set_at = read_legal_hold_set_at(target, exec_id).await?;
    if staged_legal_hold_set_at != legal_hold_set_at {
        return Err(HarvestError::NonDeterministic {
            reason: format!(
                "shard migration of {exec_id} cannot verify: the source's legal-hold \
                 state changed after staging (staged {staged_legal_hold_set_at:?}, now \
                 {legal_hold_set_at:?}); abort and restage to pick up the current hold"
            ),
            details: Box::new(crate::error::NonDeterministicDetails {
                event_index: None,
                expected: None,
                actual: None,
                workflow_type: None,
                build_id: None,
            }),
        });
    }

    diesel::sql_query(
        "UPDATE harvest_shard_migrations m \
            SET phase = 'VERIFIED', verified_fingerprint = $2, updated_at = NOW(), \
                verified_event_count = $3, verified_max_event_id = $4, \
                verified_legal_hold_set_at = $5, legal_hold_verified = TRUE \
          WHERE m.execution_id = $1 AND m.phase = 'COPIED'",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .bind::<Text, _>(&fingerprint)
    .bind::<BigInt, _>(verified_count)
    .bind::<Integer, _>(verified_max)
    .bind::<Nullable<Timestamptz>, _>(legal_hold_set_at.to_diesel())
    .execute(source)
    .await
    .map_err(database_error)?;

    Ok(fingerprint)
}

/// The current `legal_hold_set_at` for `exec_id` on whatever shard `conn`
/// is connected to.
async fn read_legal_hold_set_at(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<Option<Timestamp>> {
    let row: LegalHoldRow = diesel::sql_query(
        "SELECT legal_hold_set_at AS value FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<SqlUuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .map_err(database_error)?;
    Ok(row.value)
}

#[derive(diesel::QueryableByName)]
struct LegalHoldRow {
    #[diesel(sql_type = Nullable<Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    value: Option<Timestamp>,
}

/// `(event count, highest event_id)` of the verified history, read out of
/// the raw tuple array that verification itself compared.
///
/// `RAW_SQL` returns `[[event_id, event_type, event_data, timestamp], ...]`
/// ordered by `event_id`, so the count is the array length and the maximum
/// is the first field of the last element. An empty history marks as
/// `(0, -1)`, matching the `COALESCE(..., -1)` the cutover compares against
/// so a run migrated before its first event still cuts over.
fn history_high_water_mark(source_raw: &Value) -> (i64, i32) {
    let Some(rows) = source_raw.as_array() else {
        return (0, -1);
    };
    let count = i64::try_from(rows.len()).unwrap_or(i64::MAX);
    // `as_slice()` on both: the diesel prelude in scope brings
    // `LimitDsl::first`. It shadows the inherent method of `Vec` and sends
    // inference off into query-builder traits.
    let max = rows
        .as_slice()
        .last()
        .and_then(|row| row.as_array())
        .and_then(|fields| fields.as_slice().first())
        .and_then(serde_json::Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .unwrap_or(-1);
    (count, max)
}
