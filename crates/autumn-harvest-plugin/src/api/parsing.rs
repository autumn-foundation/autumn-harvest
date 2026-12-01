//! Shared parsers of request fields, and the start failure audit.

use super::db_access::acquire_conn;
use super::errors::map_error;
use super::state::HarvestApiState;
use autumn_harvest::audit::{self, OP_WORKFLOW_START, STATUS_FAILED, TARGET_WORKFLOW};
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::shard::ShardPlacement;
use autumn_harvest::types::{
    ExecutionId, ShardId, WorkflowIdConflictPolicy, WorkflowIdReusePolicy,
};
use autumn_web::error::AutumnError;
use serde_json::Value;
use std::time::Duration;

pub fn parse_reuse_policy(raw: Option<&str>) -> Result<WorkflowIdReusePolicy, AutumnError> {
    match raw {
        None | Some("" | "allow_duplicate") => Ok(WorkflowIdReusePolicy::AllowDuplicate),
        Some("reject_duplicate") => Ok(WorkflowIdReusePolicy::RejectDuplicate),
        Some("allow_duplicate_failed_only") => Ok(WorkflowIdReusePolicy::AllowDuplicateFailedOnly),
        Some("terminate_if_running") => Ok(WorkflowIdReusePolicy::TerminateIfRunning),
        Some(other) => Err(AutumnError::bad_request_msg(format!(
            "unknown reuse_policy '{other}'; expected one of: allow_duplicate, reject_duplicate, \
             allow_duplicate_failed_only, terminate_if_running"
        ))),
    }
}

/// Parse the active-prior conflict policy (issue #685). Mirrors
/// [`parse_reuse_policy`]. Omitted / empty / `unspecified` → `Unspecified`
/// (each reuse policy's native active behavior, byte-for-byte identical to
/// today). An unknown value returns `400 Bad Request` with the offending value
/// echoed, never a silent fallback.
pub(super) fn parse_conflict_policy(
    raw: Option<&str>,
) -> Result<WorkflowIdConflictPolicy, AutumnError> {
    match raw {
        None | Some("" | "unspecified") => Ok(WorkflowIdConflictPolicy::Unspecified),
        Some("fail") => Ok(WorkflowIdConflictPolicy::Fail),
        Some("use_existing") => Ok(WorkflowIdConflictPolicy::UseExisting),
        Some("terminate_existing") => Ok(WorkflowIdConflictPolicy::TerminateExisting),
        Some(other) => Err(AutumnError::bad_request_msg(format!(
            "unknown conflict_policy '{other}'; expected one of: unspecified, fail, use_existing, \
             terminate_existing"
        ))),
    }
}

/// Request-scoped identity for a failed workflow-start audit row.
///
/// Bundled rather than passed positionally because every call site supplies the
/// same six values verbatim and only `error_summary` varies.
pub(super) struct StartFailureAudit<'a> {
    pub(super) actor: &'a str,
    pub(super) workflow_name: &'a str,
    pub(super) route: &'static str,
    pub(super) request_id: Option<&'a str>,
    pub(super) source: &'a str,
    /// The shard the caller *requested*, when they requested one (issue #697).
    ///
    /// Recorded so an operator can answer "who repeatedly tried to pin
    /// EU-tagged work at the US shard and was refused?" from the audit log
    /// alone. The success path already records the resolved shard. A hardcoded
    /// `None` here would make rejections forensically silent.
    pub(super) requested_shard_id: Option<i32>,
}

/// Write a best-effort `FAILED` audit row for a rejected workflow start.
///
/// Mirrors the inline audit blocks the reuse-policy / conflict-policy `400`
/// paths already use. It is extracted so the issue-#697 placement rejections
/// record the same trail without a third copy of the boilerplate.
pub(super) async fn audit_start_failure(
    api_state: &HarvestApiState,
    ctx: &StartFailureAudit<'_>,
    error_summary: &str,
) {
    if let Ok(pool) = api_state.storage_pool()
        && let Ok(mut conn) = acquire_conn(pool.default_pool()).await
    {
        let ar = NewAuditRecord {
            actor: ctx.actor,
            operation: OP_WORKFLOW_START,
            target_type: TARGET_WORKFLOW,
            target_id: Some(ctx.workflow_name),
            route_or_command: ctx.route,
            request_id: ctx.request_id,
            idempotency_key: None,
            status: STATUS_FAILED,
            error_summary: Some(error_summary),
            shard_id: ctx.requested_shard_id,
            source: ctx.source,
        };
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }
}

/// Cap on a caller-supplied `residency_key`.
///
/// A residency key names a declared jurisdiction/tenant bucket, so a legitimate
/// one is short. The cap keeps an unbounded caller-supplied string out of the
/// `400` body. `input` has a payload cap; this field otherwise had none.
const MAX_RESIDENCY_KEY_LEN: usize = 128;

/// Parse the optional explicit shard placement (issue #697).
///
/// `shard_id` and `residency_key` are mutually exclusive placement sources;
/// supplying both is ambiguous and rejected rather than silently preferring
/// one. Omitting both yields [`ShardPlacement::Auto`] — today's rendezvous
/// routing, byte-for-byte.
///
/// This validates only the *shape* of the request. Whether the requested shard
/// actually exists (and is writable), or the residency key is declared, is the
/// router's call — see [`ShardPlacement`] and
/// `ShardRouter::resolve_placement`. Both layers return `400`-class errors, so
/// an out-of-range or unparseable value can never fall through to a silent
/// re-hash onto the default shard.
pub(super) fn parse_shard_placement(
    shard_id: Option<i32>,
    residency_key: Option<&str>,
) -> Result<ShardPlacement, AutumnError> {
    match (shard_id, residency_key) {
        (Some(_), Some(_)) => Err(AutumnError::bad_request_msg(
            "shard_id and residency_key are mutually exclusive; supply at most one placement",
        )),
        (Some(raw), None) => {
            if raw < 0 {
                return Err(AutumnError::bad_request_msg(format!(
                    "shard_id must be a non-negative shard number, got {raw}"
                )));
            }
            if ShardId::new(raw).is_unencoded() {
                return Err(AutumnError::bad_request_msg(format!(
                    "shard_id {raw} is the reserved routing sentinel, not a placeable shard"
                )));
            }
            // Above `0xFFFE` the value cannot round-trip through an
            // `ExecutionId`, because the encoder masks to 16 bits. The row would
            // be written to one database while every id-based lookup routed to
            // the truncated shard. The router rejects it too. Catching it at the
            // request boundary gives the caller the precise reason.
            if !autumn_harvest::shard::is_encodable_shard(ShardId::new(raw)) {
                return Err(AutumnError::bad_request_msg(format!(
                    "shard_id must be at most {}, got {raw}",
                    autumn_harvest::shard::MAX_ENCODABLE_SHARD
                )));
            }
            Ok(ShardPlacement::Shard(ShardId::new(raw)))
        }
        (None, Some(key)) => {
            if key.trim().is_empty() {
                return Err(AutumnError::bad_request_msg(
                    "residency_key must not be blank",
                ));
            }
            if key.trim().len() > MAX_RESIDENCY_KEY_LEN {
                return Err(AutumnError::bad_request_msg(format!(
                    "residency_key must be at most {MAX_RESIDENCY_KEY_LEN} characters"
                )));
            }
            Ok(ShardPlacement::residency_key(key.trim()))
        }
        (None, None) => Ok(ShardPlacement::Auto),
    }
}

pub fn parse_workflow_result_wait_query(
    pairs: &[(String, String)],
    max_wait: Duration,
) -> Result<Duration, AutumnError> {
    let mut wait = Duration::ZERO;
    for (key, value) in pairs {
        match key.as_str() {
            "wait" => wait = parse_workflow_result_wait_duration(value)?,
            other => {
                return Err(AutumnError::bad_request_msg(format!(
                    "unknown workflow result query parameter '{other}'"
                )));
            }
        }
    }
    Ok(wait.min(max_wait))
}

fn parse_workflow_result_wait_duration(raw: &str) -> Result<Duration, AutumnError> {
    let value = raw.trim();
    if value.is_empty() {
        return Err(AutumnError::bad_request_msg(
            "invalid wait duration ''; expected milliseconds, seconds, minutes, or hours",
        ));
    }

    if let Some(ms) = value.strip_suffix("ms") {
        return parse_duration_amount(ms, "wait", Duration::from_millis);
    }
    if let Some(seconds) = value.strip_suffix('s') {
        return parse_duration_amount(seconds, "wait", Duration::from_secs);
    }
    if let Some(minutes) = value.strip_suffix('m') {
        return parse_duration_amount(minutes, "wait", |amount| {
            Duration::from_secs(amount.saturating_mul(60))
        });
    }
    if let Some(hours) = value.strip_suffix('h') {
        return parse_duration_amount(hours, "wait", |amount| {
            Duration::from_secs(amount.saturating_mul(60 * 60))
        });
    }

    parse_duration_amount(value, "wait", Duration::from_secs)
}

pub(super) fn parse_duration_amount(
    raw: &str,
    label: &str,
    build: impl FnOnce(u64) -> Duration,
) -> Result<Duration, AutumnError> {
    let amount = raw.trim().parse::<u64>().map_err(|_| {
        AutumnError::bad_request_msg(format!(
            "invalid {label} duration '{raw}'; expected milliseconds, seconds, minutes, or hours"
        ))
    })?;
    Ok(build(amount))
}

pub fn parse_execution_id(raw: &str) -> Result<ExecutionId, AutumnError> {
    raw.parse::<ExecutionId>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid execution id '{raw}'")))
}

/// Maximum length (in `char`s) of an operator-supplied `reason` accepted at
/// the API boundary before truncation.
pub const OPERATOR_REASON_MAX_CHARS: usize = 500;

/// Truncate an operator-supplied `reason` at the API boundary.
///
/// The core then never persists an arbitrarily long string. The reason is
/// written durably into event messages, `details.reason`, task-row envelopes
/// and audit rows. Char-based (`.chars().take(..)`), so multi-byte UTF-8 input
/// can never be split mid-codepoint. Shared by the erase-payloads (#495) and
/// activity fail-now (#765) handlers.
pub fn truncate_operator_reason(reason: &str) -> String {
    reason.chars().take(OPERATOR_REASON_MAX_CHARS).collect()
}

pub(super) fn parse_uuid(raw: &str, label: &str) -> Result<uuid::Uuid, AutumnError> {
    raw.parse::<uuid::Uuid>()
        .map_err(|_| AutumnError::bad_request_msg(format!("invalid {label} '{raw}'")))
}

pub(super) fn check_signal_payload_cap(payload: &Value, cap: u64) -> Result<(), AutumnError> {
    let observed_bytes = serde_json::to_string(payload).map_or(0, |s| s.len() as u64);
    if cap > 0 && observed_bytes > cap {
        return Err(map_error(autumn_harvest::HarvestError::PayloadTooLarge {
            kind: autumn_harvest::error::PayloadKind::SignalPayload,
            observed_bytes,
            cap_bytes: cap,
            workflow_type: String::new(),
            activity_name: None,
        }));
    }
    Ok(())
}

#[cfg(test)]
mod operator_reason_tests {
    use super::{OPERATOR_REASON_MAX_CHARS, truncate_operator_reason};

    #[test]
    fn short_reason_passes_through_untouched() {
        assert_eq!(truncate_operator_reason("INC-42"), "INC-42");
    }

    #[test]
    fn long_reason_is_capped_at_500_chars() {
        let long = "x".repeat(2000);
        let truncated = truncate_operator_reason(&long);
        assert_eq!(truncated.chars().count(), OPERATOR_REASON_MAX_CHARS);
    }

    #[test]
    fn multibyte_reason_truncates_on_char_boundary() {
        // 600 snowmen: 3 bytes each — a byte-based cut at 500 would split a
        // codepoint; the char-based cut keeps exactly 500 whole chars.
        let long = "\u{2603}".repeat(600);
        let truncated = truncate_operator_reason(&long);
        assert_eq!(truncated.chars().count(), OPERATOR_REASON_MAX_CHARS);
        assert!(truncated.chars().all(|c| c == '\u{2603}'));
    }

    /// Issue #619: truncating a reason validated *before* normalization can
    /// produce a whitespace-only value. The core then rejects it on every
    /// shard: an opaque 500 with the queue still dispatching, where the route
    /// promises an audited 400.
    ///
    /// `parse_pause_request` closes this by trimming at the point of validation.
    /// This pins the composition it relies on: once trimmed, no non-empty prefix
    /// can be whitespace-only, because the first character is not whitespace.
    #[test]
    fn trimming_before_truncation_can_never_yield_a_whitespace_only_reason() {
        for raw in [
            // The reported case: leading whitespace longer than the whole cap.
            &format!("{}Stripe outage", " ".repeat(600)) as &str,
            // Exactly at the cap boundary, either side.
            &format!("{}x", " ".repeat(OPERATOR_REASON_MAX_CHARS)),
            &format!("{}x", " ".repeat(OPERATOR_REASON_MAX_CHARS - 1)),
            // Mixed Unicode whitespace, and trailing padding.
            "\u{2003}\u{00a0}\t\n  INC-42  \n",
            "INC-42",
        ] {
            // Precondition the route enforces before normalizing.
            assert!(
                !raw.trim().is_empty(),
                "fixture must pass validation: {raw:?}"
            );

            let stored = truncate_operator_reason(raw.trim());

            assert!(
                !stored.trim().is_empty(),
                "trim-then-truncate must stay non-empty, or the core rejects it \
                 and the audited 400 becomes a 500; raw={raw:?} stored={stored:?}"
            );
            assert!(stored.chars().count() <= OPERATOR_REASON_MAX_CHARS);
        }

        // And the bug is real without the trim: this is what the pre-fix
        // ordering produced for the reported input.
        let reported = format!("{}Stripe outage", " ".repeat(600));
        assert!(
            truncate_operator_reason(&reported).trim().is_empty(),
            "the pre-fix ordering must be demonstrably broken, or this guard is vacuous"
        );
    }

    /// The operator's actual words must survive the cap, not be evicted by
    /// padding that carries no information.
    #[test]
    fn trimming_keeps_the_operator_words_inside_the_budget() {
        let raw = format!("{}Stripe outage", " ".repeat(490));
        assert_eq!(truncate_operator_reason(raw.trim()), "Stripe outage");
    }
}
