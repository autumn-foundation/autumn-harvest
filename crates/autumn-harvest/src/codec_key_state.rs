//! The rules of the durable codec key state, shared by each backend.
//!
//! A key row moves through three states:
//!
//! ```text
//!            activate K                activate another key
//! (no row) ─────────────► active ──────────────────────────► retiring
//!                           ▲                                   │
//!                           │ activate K again                  │ retire K
//!                           └───────────────────────────────────┤
//!                                                               ▼
//!                                                            retired
//! ```
//!
//! An activation of `K` writes each file or shard in one transaction:
//!
//! 1. Each other `active` row becomes `retiring`, with `retiring_since` now.
//! 2. When step 1 changed no row, the outgoing key of the process gets a
//!    `retiring` row. A row that is already there stays as it is.
//! 3. The row of `K` becomes `active`. Its `retiring_since` and its
//!    `retired_at` clear.
//!
//! So a shard never shows zero or two `active` rows. A retirement marks the
//! row `retired` after its census.
//!
//! Each backend stores, claims and reads the rows. This module holds the
//! decisions on what it reads, so the two backends cannot drift:
//!
//! - [`validate_activation_request`] and [`validate_retirement_request`]
//!   refuse a request before any read.
//! - [`staleness_verdict`] decides the structural fence of a retirement
//!   from the key state of each shard.
//! - [`census_remainder`] turns the census of one shard into its blocker.
//! - [`is_live_worker`] decides whether one worker row is live, so it can
//!   block an activation.
//! - [`worker_blocking_reason`] decides whether one live worker blocks an
//!   activation.

use std::time::Duration;

use jiff::Timestamp;
use serde_json::Value;

use crate::error::{
    CodecKeyActivationBlocker, CodecKeyShardRemainder, HarvestError, HarvestResult,
};
use crate::payload_codec::{
    CODEC_ENVELOPE_CAPABILITY_LABEL, CODEC_ENVELOPE_VERSION_KEYED, CODEC_REGISTERED_KEY_IDS_LABEL,
    PayloadCodecs,
};

/// The state of the one key that new writes use.
pub const KEY_STATE_ACTIVE: &str = "active";

/// The state of a key that a newer activation replaced.
pub const KEY_STATE_RETIRING: &str = "retiring";

/// The state of a key that a retirement removed.
pub const KEY_STATE_RETIRED: &str = "retired";

/// The reason of a shard that the caller left out of its list.
pub const OMITTED_SHARD_REASON: &str =
    "this process has a pool for this shard but it was omitted from the supplied shard list";

/// Escape hatch for the structural write fence of a retirement (issue
/// #1244; formerly the *only* fence, issue #948).
///
/// # Why the census alone cannot establish the fence
///
/// [`PayloadCodecs`] is a **per-process** registry: `set_active_key` on one
/// worker is invisible to every other worker. The census counts rows that
/// are *committed and visible* on the shards this process can reach, at one
/// instant. Neither of the two ways a new old-key row can still appear is
/// observable to it:
///
/// 1. **Another live writer.** A worker that has not yet observed the new
///    active key keeps encoding under the old one. It writes another
///    old-key row a millisecond after the census reads zero.
/// 2. **An in-flight append.** A transaction that already encoded its
///    payload under the old key, but has not committed, is invisible to the
///    census and becomes visible immediately afterwards.
///
/// The default path (`NotConfirmed`) narrows hazard 1 structurally. It
/// requires the durable key state row of every expected shard to have named
/// this key `"retiring"` for at least `staleness_window`. An activation
/// stamps that row the instant a newer key becomes active.
///
/// Every other process refreshes its own view of the active key. Roughly
/// every scanner-tick interval, see `refresh_active_codec_key`, **provided
/// that process's scanner loop is actually ticking on schedule.**
///
/// That proviso is not free. The timeout checker bounds its own pool
/// acquisition to one `interval`, so pool contention alone cannot stretch a
/// tick unboundedly. It does **not** bound the enforcement pass itself: a
/// single slow or wedged query inside that pass can still delay the refresh
/// beyond `interval`.
///
/// `staleness_window` is an operational margin, set generously past the
/// deployment's nominal `interval` for exactly this reason. It is not a
/// proof immune to a stuck scanner. A scanner loop that has stopped
/// ticking entirely is `crate::scanner_health`'s job to surface, separately
/// from this gate.
///
/// The retirement narrows hazard 2 with an immediate recensus before it
/// finalizes (its `recheck_delay`). It cannot close hazard 2 completely
/// without tracking individual transaction lifetimes. That is a known,
/// documented limitation, not a silent gap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FleetWriteFence {
    /// Skip the durable staleness-window wait and go straight to the
    /// census. For single-process embedders and tests where "another live
    /// writer" cannot exist by construction — the operator is attesting to
    /// exactly that. The census (and its recheck) still has to come back
    /// zero on top of this.
    ConfirmedByOperator,
    /// Use the structural gate: every expected shard's durable key state
    /// must show `key_id` `"retiring"` for at least `staleness_window`
    /// before the census even runs.
    NotConfirmed,
}

/// Refuse an activation that no read can make safe.
///
/// # Errors
///
/// [`HarvestError::Config`] when `key_id` is not registered, or when the
/// caller supplied no shard to inspect.
pub fn validate_activation_request(
    no_shards: bool,
    codecs: &PayloadCodecs,
    key_id: &str,
) -> HarvestResult<()> {
    if codecs.codec_for_key(key_id).is_none() {
        return Err(HarvestError::Config(format!(
            "cannot activate unregistered codec key id {key_id:?}; register it with \
             PayloadCodecs::register_key first"
        )));
    }
    if no_shards {
        return Err(HarvestError::Config(
            "cannot activate a codec key: no shards were supplied to inspect for live workers"
                .to_string(),
        ));
    }
    Ok(())
}

/// The four preconditions of a retirement that need no read.
///
/// Each check refuses one way to report a vacuous success:
///
/// - retiring the active key;
/// - retiring a key an in-flight sweep batch is still writing onto;
/// - proving zero over no shards at all;
/// - proving zero for a key this process never registered.
///
/// The pin check here is a fast-fail only. It saves the census when the
/// answer is already known. [`PayloadCodecs::retire_key_local`] repeats the
/// same check under its write lock, atomically with removing the key. That
/// repeated check is what closes issue #1251's race.
///
/// # Errors
///
/// [`HarvestError::Config`] naming the first check that fails.
pub fn validate_retirement_request(
    no_shards: bool,
    codecs: &PayloadCodecs,
    key_id: &str,
) -> HarvestResult<()> {
    if codecs.active_key_id() == key_id {
        return Err(HarvestError::Config(format!(
            "codec key id {key_id:?} is the active key and cannot be retired; \
             activate a different key first"
        )));
    }
    if codecs.is_pinned_by_sweep(key_id) {
        return Err(HarvestError::Config(format!(
            "codec key id {key_id:?} is pinned by an in-flight re-encryption sweep batch \
             and cannot be retired yet; retry once the batch completes"
        )));
    }
    if no_shards {
        return Err(HarvestError::Config(format!(
            "cannot retire codec key id {key_id:?}: no shards were supplied to inspect, so \
             zero remaining rows cannot be established"
        )));
    }
    if codecs.codec_for_key(key_id).is_none() {
        return Err(HarvestError::Config(format!(
            "codec key id {key_id:?} is not registered; retiring it would report success \
             without having proved anything about the rows that reference it"
        )));
    }
    Ok(())
}

/// The durable key state of one key on one shard.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyStateRead {
    /// `active`, `retiring` or `retired`.
    pub state: String,
    /// When a newer activation demoted the key. `None` unless `retiring`.
    pub retiring_since: Option<Timestamp>,
    /// The seconds since `retiring_since`, on the clock of the store.
    ///
    /// Postgres computes it on the database clock of each shard. A host
    /// clock that runs ahead of a shard would otherwise pass the gate
    /// before the live workers of that shard had their window.
    pub elapsed_secs: Option<f64>,
}

/// What a retirement learned about the key state of one shard.
#[derive(Debug, Clone, PartialEq)]
pub enum ShardKeyState {
    /// The shard could not be reached. The text says why.
    Unreachable(String),
    /// The read of the key state failed. The text says why.
    ReadFailed(String),
    /// The row of the key, or `None` when the shard has no row for it.
    Read(Option<KeyStateRead>),
}

/// Decide the structural fence of a retirement from each shard.
///
/// Every shard must show `key_id` as `retiring`. The shard with the least
/// elapsed time sets the pace, and its time must reach `staleness_window`.
/// A `retiring` row with no elapsed time counts as zero elapsed, never as
/// stale enough.
///
/// # Errors
///
/// [`HarvestError::CodecKeyRetirementBlocked`] naming each shard that is not
/// `retiring`, that could not be read, or, when all are `retiring`, the time
/// left on the window.
pub fn staleness_verdict(
    key_id: &str,
    observations: &[(i32, ShardKeyState)],
    staleness_window: Duration,
) -> HarvestResult<()> {
    let mut remaining: Vec<CodecKeyShardRemainder> = Vec::new();
    // The binding constraint is the LEAST-elapsed shard. Its own
    // `retiring_since` is kept only for the error message below.
    let mut least_elapsed: Option<(f64, Timestamp)> = None;
    for (shard_id, observation) in observations {
        let shard_id = *shard_id;
        let blocker = |reachable: bool, reason: String| CodecKeyShardRemainder {
            shard_id,
            rows: 0,
            reachable,
            reason: Some(reason),
        };
        match observation {
            ShardKeyState::Unreachable(reason) => remaining.push(blocker(false, reason.clone())),
            ShardKeyState::ReadFailed(e) => {
                remaining.push(blocker(false, format!("key state read failed: {e}")));
            }
            ShardKeyState::Read(Some(row)) if row.state == KEY_STATE_RETIRING => {
                let since = row.retiring_since.unwrap_or_else(Timestamp::now);
                let elapsed_secs = row.elapsed_secs.unwrap_or(0.0);
                if least_elapsed.is_none_or(|(min_secs, _)| elapsed_secs < min_secs) {
                    least_elapsed = Some((elapsed_secs, since));
                }
            }
            ShardKeyState::Read(Some(row)) => remaining.push(blocker(
                true,
                format!(
                    "durable key state on this shard is {:?}, not \"retiring\"; call \
                     activate_codec_key with a different key first",
                    row.state
                ),
            )),
            ShardKeyState::Read(None) => remaining.push(blocker(
                true,
                "no durable key state on this shard yet; call activate_codec_key with a \
                 different key first so this key transitions to \"retiring\""
                    .to_string(),
            )),
        }
    }
    if !remaining.is_empty() {
        return Err(HarvestError::CodecKeyRetirementBlocked {
            key_id: key_id.to_string(),
            remaining,
        });
    }
    // An empty `remaining` with no shard at all proves nothing. The request
    // checks refuse an empty shard list before any read.
    let Some((elapsed_secs, since)) = least_elapsed else {
        return Err(HarvestError::Config(format!(
            "cannot retire codec key id {key_id:?}: no shard key state was read"
        )));
    };
    let window_secs = staleness_window.as_secs_f64();
    if elapsed_secs < window_secs {
        // A staleness window in seconds never approaches `i64::MAX`.
        #[allow(clippy::cast_possible_truncation)]
        let remaining_secs = (window_secs - elapsed_secs).round().max(0.0) as i64;
        return Err(HarvestError::CodecKeyRetirementBlocked {
            key_id: key_id.to_string(),
            remaining: observations
                .iter()
                .map(|(shard_id, _)| CodecKeyShardRemainder {
                    shard_id: *shard_id,
                    rows: 0,
                    reachable: true,
                    reason: Some(format!(
                        "retirement staleness window not yet elapsed: {remaining_secs}s \
                         remaining (least-aged shard retiring since {since})"
                    )),
                })
                .collect(),
        });
    }
    Ok(())
}

/// The census blocker of one shard, or `None` when the shard holds no row
/// under `key_id`.
///
/// `census` is the count of each key id on the shard, or why the census
/// failed. A failed census blocks as an unreachable shard, never as zero.
#[must_use]
pub fn census_remainder(
    shard_id: i32,
    census: Result<std::collections::BTreeMap<String, i64>, String>,
    key_id: &str,
) -> Option<CodecKeyShardRemainder> {
    match census {
        Ok(counts) => {
            let rows = counts.get(key_id).copied().unwrap_or(0);
            (rows > 0).then_some(CodecKeyShardRemainder {
                shard_id,
                rows,
                reachable: true,
                reason: None,
            })
        }
        Err(e) => Some(CodecKeyShardRemainder {
            shard_id,
            rows: 0,
            reachable: false,
            reason: Some(format!("census failed: {e}")),
        }),
    }
}

/// The blocker of a shard that the caller left out of its list.
#[must_use]
pub fn omitted_retirement_shard(shard_id: i32) -> CodecKeyShardRemainder {
    CodecKeyShardRemainder {
        shard_id,
        rows: 0,
        reachable: false,
        reason: Some(OMITTED_SHARD_REASON.to_string()),
    }
}

/// The activation blocker of a shard that could not be read.
#[must_use]
pub const fn unreachable_activation_shard(
    shard_id: i32,
    reason: String,
) -> CodecKeyActivationBlocker {
    CodecKeyActivationBlocker {
        shard_id,
        worker_id: None,
        host: None,
        reachable: false,
        reason: Some(reason),
    }
}

/// One live worker, as an activation check reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerCapability {
    /// The id of the worker.
    pub worker_id: String,
    /// The host of the worker.
    pub host: String,
    /// The labels of the worker, as JSON. An operator writes most of them,
    /// so the check never trusts them to parse.
    pub labels: Value,
}

/// The status of a worker row whose process has stopped. A stopped worker
/// never blocks an activation. The `db` feature names it `WorkerStatus::Stopped`.
pub const STOPPED_WORKER_STATUS: &str = "Stopped";

/// Whether a worker row is live for the check of an activation.
///
/// A row is live when its status is not `Stopped` and its heartbeat is at
/// most `worker_stale_secs` older than `now`. A heartbeat after `now` is
/// live. The Postgres capability query applies the same rule in its
/// `WHERE` clause, with the database clock as `now`.
///
/// Pass [`worker_stale_secs`](crate::shard_rules::worker_stale_secs) of the
/// heartbeat interval of the deployment, as Postgres does.
#[must_use]
pub fn is_live_worker(
    status: &str,
    last_heartbeat_at: Timestamp,
    now: Timestamp,
    worker_stale_secs: i64,
) -> bool {
    if status == STOPPED_WORKER_STATUS {
        return false;
    }
    let age_micros = now
        .as_microsecond()
        .saturating_sub(last_heartbeat_at.as_microsecond());
    age_micros <= worker_stale_secs.saturating_mul(1_000_000)
}

/// The envelope version that `labels` advertises. A missing or malformed
/// label reads as version `1`, the fail-closed default.
fn advertised_envelope_version(labels: &Value) -> i64 {
    let parsed = match labels.get(CODEC_ENVELOPE_CAPABILITY_LABEL) {
        Some(Value::Number(n)) => n.as_u64().and_then(|n| i64::try_from(n).ok()),
        Some(Value::String(s)) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse::<i64>().ok()
        }
        _ => None,
    };
    parsed.unwrap_or(1)
}

/// Whether `labels` names `key_id` as a registered key. An array matches a
/// string element, an object matches a key, and a string matches itself,
/// as the Postgres `?` operator does.
fn advertises_key(labels: &Value, key_id: &str) -> bool {
    match labels.get(CODEC_REGISTERED_KEY_IDS_LABEL) {
        Some(Value::Array(ids)) => ids.iter().any(|id| id.as_str() == Some(key_id)),
        Some(Value::Object(map)) => map.contains_key(key_id),
        Some(Value::String(id)) => id == key_id,
        _ => false,
    }
}

/// Why one live worker blocks the activation of `key_id`, or `None` when it
/// can read and write under it.
///
/// A worker blocks on either of two independent conditions:
///
/// 1. It does not advertise support for the keyed (version-2) envelope, so
///    it cannot parse a `kid`-bearing payload.
/// 2. Its binary supports version 2, but its own codecs do not have `key_id`
///    registered. It cannot decode a payload that another worker encodes
///    under the key.
///
/// A staggered rollout can deploy the new binary before the key material
/// reaches each worker. So condition 2 does not follow from condition 1.
#[must_use]
pub fn worker_blocking_reason(labels: &Value, key_id: &str) -> Option<String> {
    if advertised_envelope_version(labels) < CODEC_ENVELOPE_VERSION_KEYED {
        return Some("cannot read envelope version 2".to_string());
    }
    if !advertises_key(labels, key_id) {
        return Some(format!(
            "codec key {key_id} is not registered on this worker"
        ));
    }
    None
}

/// The activation blockers among the live workers of one shard.
#[must_use]
pub fn activation_blockers(
    shard_id: i32,
    workers: Vec<WorkerCapability>,
    key_id: &str,
) -> Vec<CodecKeyActivationBlocker> {
    workers
        .into_iter()
        .filter_map(|worker| {
            worker_blocking_reason(&worker.labels, key_id).map(|reason| CodecKeyActivationBlocker {
                shard_id,
                worker_id: Some(worker.worker_id),
                host: Some(worker.host),
                reachable: true,
                reason: Some(reason),
            })
        })
        .collect()
}

/// Make `durable`, the active key of a shard, the active key of `codecs`.
/// Returns `true` when the call changed the local active key.
///
/// A key that this process never registered stays out: new writes here use
/// the previous key until the key arrives. A failed local flip is logged,
/// because a flip to an unregistered key is expected during a rotation. It
/// must not look like a read failure.
#[must_use]
pub fn adopt_active_key(codecs: &PayloadCodecs, durable: Option<&str>) -> bool {
    let Some(key_id) = durable else {
        return false;
    };
    if key_id == codecs.active_key_id() {
        return false;
    }
    if codecs.codec_for_key(key_id).is_none() {
        tracing::warn!(
            key_id,
            "codec key state refresh: fleet-wide active key is not registered on this \
             process; new writes here still use the previous key until it is"
        );
        return false;
    }
    match codecs.set_active_key(key_id) {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(error = %e, key_id, "codec key state refresh: local flip failed");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_live_worker_is_not_stopped_and_beats_inside_the_window() {
        let now = Timestamp::from_second(1_000_000).unwrap();
        let ago = |secs: i64| {
            now.checked_sub(jiff::SignedDuration::from_secs(secs))
                .unwrap()
        };
        assert!(
            is_live_worker("Active", ago(60), now, 60),
            "the edge is live"
        );
        assert!(is_live_worker("Draining", ago(5), now, 60));
        assert!(
            !is_live_worker("Active", ago(61), now, 60),
            "past the window"
        );
        assert!(!is_live_worker("Stopped", ago(0), now, 60), "a stopped row");
        let ahead = now
            .checked_add(jiff::SignedDuration::from_secs(30))
            .unwrap();
        assert!(
            is_live_worker("Active", ahead, now, 60),
            "a heartbeat ahead"
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn the_stopped_status_is_the_one_of_the_worker_table() {
        assert_eq!(
            STOPPED_WORKER_STATUS,
            crate::workers::WorkerStatus::Stopped.as_str()
        );
    }

    #[test]
    fn a_worker_with_no_label_cannot_read_the_keyed_envelope() {
        assert_eq!(
            worker_blocking_reason(&json!({}), "k2").as_deref(),
            Some("cannot read envelope version 2")
        );
        assert_eq!(
            worker_blocking_reason(&json!({"codec_envelope_version": "x"}), "k2").as_deref(),
            Some("cannot read envelope version 2")
        );
        assert_eq!(
            worker_blocking_reason(&json!({"codec_envelope_version": 2.0}), "k2").as_deref(),
            Some("cannot read envelope version 2")
        );
    }

    #[test]
    fn a_worker_must_name_the_target_key() {
        let partial = json!({"codec_envelope_version": 2, "codec_registered_key_ids": ["k1"]});
        assert_eq!(
            worker_blocking_reason(&partial, "k2").as_deref(),
            Some("codec key k2 is not registered on this worker")
        );
        let full = json!({"codec_envelope_version": "2", "codec_registered_key_ids": ["k2"]});
        assert_eq!(worker_blocking_reason(&full, "k2"), None);
        let as_object = json!({"codec_envelope_version": 3, "codec_registered_key_ids": {"k2": 1}});
        assert_eq!(worker_blocking_reason(&as_object, "k2"), None);
        let as_string = json!({"codec_envelope_version": 2, "codec_registered_key_ids": "k2"});
        assert_eq!(worker_blocking_reason(&as_string, "k2"), None);
    }

    #[test]
    fn the_least_aged_shard_sets_the_pace() {
        let row = |elapsed: f64| {
            ShardKeyState::Read(Some(KeyStateRead {
                state: KEY_STATE_RETIRING.to_string(),
                retiring_since: Some(Timestamp::UNIX_EPOCH),
                elapsed_secs: Some(elapsed),
            }))
        };
        let window = Duration::from_secs(10);
        assert!(staleness_verdict("k1", &[(0, row(20.0)), (1, row(15.0))], window).is_ok());
        let err = staleness_verdict("k1", &[(0, row(20.0)), (1, row(5.0))], window)
            .expect_err("shard 1 is too fresh");
        let HarvestError::CodecKeyRetirementBlocked { remaining, .. } = err else {
            panic!("expected a retirement block");
        };
        assert_eq!(remaining.len(), 2);
        assert!(
            remaining
                .iter()
                .all(|r| r.reason.as_deref().is_some_and(|r| r.contains("staleness")))
        );
    }

    #[test]
    fn a_shard_that_is_not_retiring_blocks() {
        let err = staleness_verdict(
            "k1",
            &[
                (0, ShardKeyState::Read(None)),
                (1, ShardKeyState::Unreachable("gone".to_string())),
            ],
            Duration::ZERO,
        )
        .expect_err("neither shard is retiring");
        let HarvestError::CodecKeyRetirementBlocked { remaining, .. } = err else {
            panic!("expected a retirement block");
        };
        assert!(remaining[0].reachable);
        assert!(!remaining[1].reachable);
    }
}
