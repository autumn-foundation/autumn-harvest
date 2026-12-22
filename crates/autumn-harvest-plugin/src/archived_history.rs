//! The archived-history read that both backends serve.
//!
//! `GET /workflows/{id}/archived-history` and its Vantage page read the
//! export document that retention archived for a run. The Postgres handlers
//! and the SQLite handlers call [`fetch_archived`]. Each backend then audits
//! a decoded read in its own store.
//!
//! The read checks two things before it serves a document:
//!
//! - The document names the requested run. An archiver that answers with
//!   the archive of another run gets a `503`, and the caller sees no event.
//! - A tenant-bound read serves only an archive of its own tenant. Any other
//!   archive is a `404`, the same answer as for a missing archive.
//!
//! A `404` for an archive of another tenant carries an
//! [`ArchiveTenantRefusal`] in its response extensions. The tenant binding
//! layer reads it and writes one `authz.deny` row. The body does not change.

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::history_export::HistoryExportDocument;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::retention::HistoryArchiver;
use autumn_harvest::types::ExecutionId;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::response::{IntoResponse, Response};

/// The answer of a read that finds no archive for `exec_id`.
fn not_found(exec_id: ExecutionId) -> AutumnError {
    AutumnError::not_found_msg(not_found_text(exec_id))
}

/// The text of the `404`. A refusal and a missing archive share it.
fn not_found_text(exec_id: ExecutionId) -> String {
    format!("archived history for workflow execution {exec_id}")
}

/// The archive of `exec_id` belongs to another tenant than the read.
///
/// Its text is the text of a missing archive, so the answer names no tenant.
#[derive(Debug)]
struct OtherTenantArchive {
    exec_id: ExecutionId,
    owner: Option<String>,
}

impl std::fmt::Display for OtherTenantArchive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&not_found_text(self.exec_id))
    }
}

impl std::error::Error for OtherTenantArchive {}

/// The mark of a `404` that refuses the archive of another tenant.
///
/// The tenant binding layer takes it from the response and writes one
/// `authz.deny` row. It never reaches the caller.
#[derive(Clone, Debug)]
pub struct ArchiveTenantRefusal {
    /// The tenant that the archive records.
    pub owner: Option<String>,
}

/// The answer of the archived-history API route on both backends.
///
/// A refusal of another tenant gets an [`ArchiveTenantRefusal`] in its
/// response extensions.
pub fn answer(read: Result<HistoryExportDocument, AutumnError>) -> Response {
    match read {
        Ok(doc) => Json(doc).into_response(),
        Err(error) => {
            let refusal =
                error
                    .downcast_ref::<OtherTenantArchive>()
                    .map(|refused| ArchiveTenantRefusal {
                        owner: refused.owner.clone(),
                    });
            let mut response = error.into_response();
            if let Some(refusal) = refusal {
                response.extensions_mut().insert(refusal);
            }
            response
        }
    }
}

/// Read the archive of `exec_id` from `archiver` under `timeout`.
///
/// `tenant` is the tenant that scopes the read, or `None` for a caller with
/// no tenant scope. Payload fields decode only when `decoder` is `Some`. A
/// decode states the new size in the document. The outcome counts the
/// decode, so the caller can audit it.
///
/// # Errors
///
/// - 503 when no archiver is set, the archiver cannot read back, the store
///   fails, the read times out, or the archiver answers with another run.
/// - 404 when the archive has no document for the run, or the document
///   belongs to another tenant than `tenant`.
pub async fn fetch_archived(
    archiver: Option<Arc<dyn HistoryArchiver>>,
    timeout: Duration,
    exec_id: ExecutionId,
    tenant: Option<&str>,
    decoder: Option<&PayloadCodecs>,
) -> Result<(HistoryExportDocument, LossyDecodeOutcome), AutumnError> {
    let Some(archiver) = archiver else {
        return Err(AutumnError::service_unavailable_msg(
            "no history archiver is configured",
        ));
    };
    let fetched = tokio::time::timeout(timeout, archiver.fetch(&exec_id))
        .await
        .map_err(|_| {
            AutumnError::service_unavailable_msg(format!(
                "archived history read timed out after {}s",
                timeout.as_secs()
            ))
        })?;
    let mut doc = match fetched {
        Ok(Some(doc)) => doc,
        Ok(None) => return Err(not_found(exec_id)),
        Err(err) => return Err(AutumnError::service_unavailable_msg(err.to_string())),
    };
    // A store key that maps to the wrong object, or a faulty archiver, must
    // not serve the history of another run under this id.
    if doc.execution_id != exec_id {
        tracing::warn!(
            execution_id = %exec_id,
            archived_execution_id = %doc.execution_id,
            "harvest: the history archiver answered with the archive of another run"
        );
        return Err(AutumnError::service_unavailable_msg(format!(
            "the history archiver answered with the archive of another run for {exec_id}"
        )));
    }
    // The answer names no tenant, so a caller learns nothing of the archive.
    if let Some(tenant) = tenant
        && doc.tenant.as_deref() != Some(tenant)
    {
        return Err(AutumnError::not_found(OtherTenantArchive {
            exec_id,
            owner: doc.tenant,
        }));
    }
    let mut outcome = LossyDecodeOutcome::default();
    if let Some(codecs) = decoder {
        for event in &mut doc.events {
            outcome = outcome.merged(codecs.decode_value_lossy(event));
        }
        // The decode changes the byte count. State the size of what the
        // caller gets, as `export_history_decoded` does.
        if let Err(err) = doc.remeasure() {
            tracing::warn!(execution_id = %exec_id, error = %err, "archived history size not recomputed");
        }
    }
    Ok((doc, outcome))
}
