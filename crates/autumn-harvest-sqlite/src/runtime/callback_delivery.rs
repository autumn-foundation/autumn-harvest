//! The completion-callback delivery pump of a runtime.
//!
//! It is the twin of the Postgres scanner in
//! `autumn_harvest::completion_callback`. One pass has three steps:
//!
//! 1. [`SqliteRuntime::claim_completion_deliveries`] claims the due rows in
//!    one writer turn. It reads each payload again and checks each target
//!    against the live SSRF policy. A refused target dead-letters at once.
//! 2. [`DeliveryClaim::deliver`] decodes, signs and posts each body at the
//!    same time. It sends no query, so it runs off the writer.
//! 3. [`SqliteRuntime::apply_completion_deliveries`] classifies each attempt
//!    with the shared rule and writes the outcomes in one writer turn. Each
//!    write is guarded on the attempt of the claim.
//!
//! An embedded app calls [`SqliteRuntime::fire_due_completion_deliveries`]
//! on its own cadence. The `SQLite` plugin splits the steps: it claims and
//! applies on the driver task, and it posts on a task of its own. So a slow
//! target never holds the writer.

use std::sync::Arc;

use autumn_harvest::completion_callback::{
    CallbackRuntimeConfig, DeliveryAttempt, DeliveryRedriveOutcome, DeliveryView, OutcomeAction,
    classify_outcome, delivery_headers, delivery_stream_seed, validate_target_url,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::ExecutionId;

use super::SqliteRuntime;
use crate::completion_callback::{self as stored, BackoffRow, ClaimedDelivery};
use crate::error::SqliteResult;

/// The most rows that one claim takes, as one Postgres shard does.
///
/// A pass that resolves a full batch can leave more rows due, so a caller
/// claims again at once.
pub const COMPLETION_DELIVERY_BATCH: usize = 100;

/// The `last_error` of an attempt whose stored body does not decode. It is
/// the Postgres text.
const UNDECODABLE: &str = "the stored body could not be decoded";

/// A batch of claimed deliveries, ready to send.
///
/// Each row is `INFLIGHT` until [`SqliteRuntime::apply_completion_deliveries`]
/// applies its outcome, or until its lease runs out.
pub struct DeliveryClaim {
    config: Arc<CallbackRuntimeConfig>,
    codecs: PayloadCodecs,
    rows: Vec<ClaimedDelivery>,
    resolved: usize,
    claimed_at: Timestamp,
}

/// What one send of a claimed row gave.
enum Sent {
    /// The deliverer answered, or the body did not decode.
    Attempt(DeliveryAttempt),
    /// The body did not serialize. The row dead-letters, as on Postgres.
    Unserializable(String),
}

/// A body ready to post, with its signed headers.
type Signed = (Vec<u8>, Vec<(&'static str, String)>);

/// A sent batch, ready to apply.
pub struct DeliveryReport {
    claim: DeliveryClaim,
    sent: Vec<Sent>,
}

impl DeliveryClaim {
    /// The rows that this claim sends.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether this claim sends no row.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Decode, sign and post each claimed body, all at the same time.
    ///
    /// It sends no query, so it runs off the writer.
    ///
    /// A batch then costs the time of its slowest post, not the sum of all
    /// of them. A body that does not decode is not sent: its attempt fails,
    /// as on Postgres.
    pub async fn deliver(self) -> DeliveryReport {
        let prepared: Vec<Result<Signed, Sent>> =
            self.rows.iter().map(|row| self.prepare(row)).collect();
        let deliverer = &self.config.deliverer;
        let sends = self
            .rows
            .iter()
            .zip(&prepared)
            .map(|(row, prepared)| async move {
                match prepared {
                    Ok((body, headers)) => {
                        Sent::Attempt(deliverer.deliver(&row.target_url, body, headers).await)
                    }
                    Err(Sent::Attempt(attempt)) => Sent::Attempt(attempt.clone()),
                    Err(Sent::Unserializable(error)) => Sent::Unserializable(error.clone()),
                }
            });
        let sent = futures::future::join_all(sends).await;
        DeliveryReport { claim: self, sent }
    }

    /// The body and the headers of `row`, or the outcome of a body that
    /// cannot go out.
    fn prepare(&self, row: &ClaimedDelivery) -> Result<Signed, Sent> {
        let payload = self.codecs.decode_column(&row.payload).map_err(|error| {
            tracing::warn!(
                delivery_id = %row.id,
                error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                "completion-callback body could not be decoded; the attempt fails"
            );
            Sent::Attempt(DeliveryAttempt::transport_error(UNDECODABLE.to_string()))
        })?;
        let body = serde_json::to_vec(&payload).map_err(|error| {
            tracing::error!(
                delivery_id = %row.id,
                %error,
                "failed to serialize completion-callback payload for delivery; dead-lettering"
            );
            Sent::Unserializable(format!("payload serialization failed: {error}"))
        })?;
        let headers = delivery_headers(&self.config.secret, &body, row.id, self.claimed_at);
        Ok((body, headers))
    }
}

impl SqliteRuntime {
    /// Claim the due deliveries of this file: the first writer turn.
    ///
    /// It takes at most one batch of due rows, as one Postgres shard does.
    /// It reads each payload again, so a body that an erasure scrubbed after
    /// the terminal never goes out. A target that the live SSRF policy now
    /// refuses dead-letters at once, and nothing is sent to it.
    ///
    /// Returns `None` with no completion-callback config, or when nothing
    /// is due.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn claim_completion_deliveries(&self) -> SqliteResult<Option<DeliveryClaim>> {
        let Some(config) = self.callback_config.clone() else {
            return Ok(None);
        };
        let now = (self.now_fn)();
        let claimed =
            stored::claim_due(&self.conn, now.as_millisecond(), COMPLETION_DELIVERY_BATCH)?;
        if claimed.is_empty() {
            return Ok(None);
        }
        let ids: Vec<_> = claimed.iter().map(|row| row.id).collect();
        let mut fresh = stored::reread_payloads(&self.conn, &ids)?;
        let mut rows = Vec::with_capacity(claimed.len());
        let mut resolved = 0;
        for mut row in claimed {
            if let Err(rejection) = validate_target_url(&row.target_url, &config.ssrf_policy) {
                // The log keeps the origin of the target only. A URL can
                // carry a credential in its path or query.
                tracing::warn!(
                    delivery_id = %row.id,
                    target_url = %autumn_harvest::audit_export::redact_webhook_url(&row.target_url),
                    rejection = ?rejection,
                    "completion-callback target URL no longer allowed by the live SSRF policy; dead-lettering"
                );
                let error = format!("target URL rejected by current SSRF policy: {rejection}");
                stored::dead_letter(
                    &self.conn,
                    &row,
                    None,
                    Some(&error),
                    now.as_microsecond(),
                    &self.payload_codecs,
                )?;
                resolved += 1;
                continue;
            }
            if let Some(payload) = fresh.remove(&row.id) {
                row.payload = payload;
            }
            rows.push(row);
        }
        Ok(Some(DeliveryClaim {
            config,
            codecs: self.payload_codecs.clone(),
            rows,
            resolved,
            claimed_at: now,
        }))
    }

    /// Apply the outcomes of a sent batch: the second writer turn.
    ///
    /// The shared rule classifies each attempt. The backoff counts from the
    /// apply, after the slowest post of the batch ended. A delay counted
    /// from the claim would come due at once after a slow post.
    ///
    /// Each write matches the attempt of the claim. A claim whose lease ran
    /// out and was taken again changes nothing. Returns the count of rows
    /// that the pass resolved, the refused targets of the claim included.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn apply_completion_deliveries(&self, report: DeliveryReport) -> SqliteResult<usize> {
        let DeliveryReport { claim, sent } = report;
        let now = (self.now_fn)();
        let now_us = now.as_microsecond();
        let mut delivered: Vec<(uuid::Uuid, i32, u16)> = Vec::new();
        let mut backoff: Vec<BackoffRow> = Vec::new();
        let mut failed: Vec<(&ClaimedDelivery, Option<u16>, Option<String>)> = Vec::new();
        for (row, sent) in claim.rows.iter().zip(sent) {
            let attempt = match sent {
                Sent::Attempt(attempt) => attempt,
                Sent::Unserializable(error) => {
                    failed.push((row, None, Some(error)));
                    continue;
                }
            };
            let policy = retry_policy(row, &claim.config);
            let action = classify_outcome(
                &attempt,
                u32::try_from(row.attempt).unwrap_or(u32::MAX),
                u32::try_from(row.max_attempts).unwrap_or(u32::MAX),
                &policy,
                delivery_stream_seed(row.id),
                now,
            );
            match action {
                OutcomeAction::Delivered { status } => {
                    delivered.push((row.id, row.attempt, status));
                }
                OutcomeAction::Backoff {
                    next_attempt_at,
                    last_status,
                    last_error,
                } => backoff.push((
                    row.id,
                    row.attempt,
                    next_attempt_at.as_millisecond(),
                    last_status,
                    last_error,
                )),
                OutcomeAction::DeadLetter {
                    last_status,
                    last_error,
                } => failed.push((row, last_status, last_error)),
            }
        }
        stored::apply_batch(&self.conn, &delivered, &backoff, now_us)?;
        for (row, last_status, last_error) in failed {
            stored::dead_letter(
                &self.conn,
                row,
                last_status,
                last_error.as_deref(),
                now_us,
                &self.payload_codecs,
            )?;
        }
        Ok(claim.resolved + claim.rows.len())
    }

    /// Claim, send and apply one batch of due deliveries, as one Postgres
    /// scanner tick does for one shard.
    ///
    /// An embedded app calls it on its own cadence. It holds the runtime
    /// while the posts run. The `SQLite` plugin calls the steps itself, so
    /// its driver keeps driving while a target is slow.
    ///
    /// Returns the count of rows that the pass resolved. With no
    /// completion-callback config it sends no query and returns 0.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. A failed post is never an error: it is
    /// an attempt, and the shared rule classifies it.
    pub async fn fire_due_completion_deliveries(&mut self) -> SqliteResult<usize> {
        let Some(claim) = self.claim_completion_deliveries()? else {
            return Ok(0);
        };
        let report = claim.deliver().await;
        self.apply_completion_deliveries(report)
    }

    /// When the next delivery of this file is due, in epoch milliseconds.
    ///
    /// A claimed row is due again when its lease ends. Returns `None` with
    /// no completion-callback config, or with no open delivery. A due time
    /// in the past means that a delivery is due now.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn completion_delivery_due_at(&self) -> SqliteResult<Option<i64>> {
        if self.callback_config.is_none() {
            return Ok(None);
        }
        stored::next_due_at(&self.conn)
    }

    /// The delivery rows of `exec`, in `callback_index` order, as the
    /// Postgres `list_deliveries_for_execution` reads them. An unknown run
    /// has no rows.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn completion_deliveries(&self, exec: ExecutionId) -> SqliteResult<Vec<DeliveryView>> {
        stored::list_for_execution(&self.conn, exec)
    }

    /// Redrive the `FAILED` delivery `delivery_id` of `exec`, as the
    /// Postgres `redrive_delivery` does. The next attempt is due now.
    ///
    /// The row and its `CALLBACK` dead letter change in one transaction. A
    /// row of another run is [`DeliveryRedriveOutcome::NotFound`], as an
    /// unknown row is. The pump takes a redriven row on its next pass.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. Nothing changes then.
    pub fn redrive_completion_delivery(
        &mut self,
        exec: ExecutionId,
        delivery_id: uuid::Uuid,
    ) -> SqliteResult<DeliveryRedriveOutcome> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let outcome = stored::redrive(
            &tx,
            exec,
            delivery_id,
            now.as_millisecond(),
            now.as_microsecond(),
        )?;
        tx.commit()?;
        Ok(outcome)
    }
}

impl crate::visibility::SqliteReader {
    /// The delivery rows of `exec`, as
    /// [`SqliteRuntime::completion_deliveries`] reads them.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or a corrupt stored value.
    pub fn completion_deliveries(&self, exec: ExecutionId) -> SqliteResult<Vec<DeliveryView>> {
        stored::list_for_execution(&self.conn, exec)
    }
}

/// The retry policy that the terminal froze on `row`. A policy that does
/// not parse falls back to the policy of the config, as on Postgres.
fn retry_policy(row: &ClaimedDelivery, config: &CallbackRuntimeConfig) -> RetryPolicy {
    serde_json::from_value(row.retry_policy.clone()).unwrap_or_else(|error| {
        tracing::error!(
            delivery_id = %row.id,
            %error,
            "failed to deserialize frozen retry policy for delivery; using builder default"
        );
        config.retry_policy.clone()
    })
}
