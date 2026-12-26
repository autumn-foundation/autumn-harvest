//! Debounced workflow starts — collapse trigger bursts into one run (issue #499).
//!
//! # Overview
//!
//! Webhook deliveries and user actions arrive in bursts. A provider retries an
//! event 5×. A user mashes "save". An upstream fan-out emits a dozen row-change
//! notifications. Today every trigger starts a run. `DebouncePolicy` lets an
//! embedder declare a *key expression* and a *window*:
//!
//! ```rust
//! use autumn_harvest::debounce::DebouncePolicy;
//! use std::time::Duration;
//!
//! let policy = DebouncePolicy {
//!     key_expr: "input.user_id",
//!     window: Duration::from_secs(30),
//!     max_wait: Some(Duration::from_secs(300)),
//! };
//! assert_eq!(policy.window, Duration::from_secs(30));
//! ```
//!
//! # Semantics
//!
//! **Trailing-edge**: each qualifying start request for the same resolved key
//! (re)sets the fire deadline to `now + window`. The run begins only after
//! `window` elapses with no further qualifying request.
//!
//! **Burst collapse**: given K start requests for the same key all arriving
//! inside the window, exactly **one** workflow execution is started.
//!
//! **Last-input-wins**: the started run uses the most recent qualifying
//! request's input. Embedders must not assume the first input is used.
//!
//! **Max-wait cap**: a configurable upper bound (`max_wait`) prevents an
//! endlessly-bursting key from starving the run forever. Default is the
//! [`WorkerConfig::default_debounce_max_wait`] value (1 hour unless
//! overridden).
//!
//! # Scoping
//!
//! Debounce coordination is **shard-local** — consistent with the per-key
//! concurrency scope established by issue #247. Cross-shard global debounce
//! coordination is out of scope; embedders wanting a global cap should route
//! all executions for a given key to a single shard.
//!
//! # Replay safety
//!
//! Debounce is a **pre-start admission gate** that runs *before*
//! `WorkflowStarted` is appended. It introduces **no new `WorkflowEvent`
//! variant** and has zero effect on replay determinism of started runs.
//!
//! [`WorkerConfig::default_debounce_max_wait`]: crate::builder::WorkerConfig::default_debounce_max_wait

#[cfg(feature = "db")]
use jiff_diesel::ToDiesel;
use std::time::Duration;

#[cfg(feature = "db")]
use crate::cached_stmt::CachePreparedDsl as _;
use jiff::Timestamp;

/// Declarative debounce configuration attached to a [`crate::info::WorkflowInfo`].
///
/// Declared via `#[workflow(debounce(key = "input.user_id", window = "30s"))]`
/// or the [`WorkflowInfo::with_debounce`](crate::info::WorkflowInfo::with_debounce)
/// fluent builder method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebouncePolicy {
    /// JSON field path (dot-notation) resolved against the workflow input to
    /// produce the debounce group key. The `"input."` prefix is stripped if
    /// present so `"input.user_id"` and `"user_id"` are equivalent.
    ///
    /// Nested paths like `"event.tenant_id"` walk into nested JSON objects.
    pub key_expr: &'static str,
    /// Trailing-edge window. Each qualifying start (re)sets the fire deadline
    /// to `now + window`. The run begins only after this much quiet time.
    pub window: Duration,
    /// Optional absolute cap on total deferral. When `Some(d)`, a continuously-
    /// bursting key fires no later than `first_seen + d` regardless of ongoing
    /// requests. When `None`, the [`crate::builder::WorkerConfig::default_debounce_max_wait`]
    /// value (1 hour by default) is used.
    pub max_wait: Option<Duration>,
}

/// Resolve the debounce key for a given input, using the same dot-notation
/// path resolution as per-key concurrency (issue #247).
///
/// Delegates to [`crate::concurrency::resolve_concurrency_key`] so both
/// features share the same key resolver without duplication.
///
/// Returns `None` when the path is missing or resolves to JSON `null`; in
/// that case the start falls through to the normal (non-debounced) path.
#[must_use]
pub fn resolve_debounce_key(expr: &str, input: &serde_json::Value) -> Option<String> {
    crate::concurrency::resolve_concurrency_key(expr, input)
}

/// Compute the trailing-edge fire deadline for one debounce upsert.
///
/// Returns `min(now + window, first_seen + max_wait)`:
/// - `now + window` is the trailing-edge extension.
/// - `first_seen + max_wait` is the hard cap that prevents endless deferral.
///
/// This function is pure and unit-testable without a database.
#[must_use]
pub fn compute_fire_deadline(
    now: Timestamp,
    window: Duration,
    first_seen: Timestamp,
    max_wait: Duration,
) -> Timestamp {
    // Clamp absurd/overflowing durations to a large-but-finite value and use
    // checked addition so an extreme `window`/`max_wait` can never panic.
    let window_dur =
        crate::time::from_std_bounded(window).unwrap_or_else(|| crate::time::days(365 * 100));
    let max_wait_dur =
        crate::time::from_std_bounded(max_wait).unwrap_or_else(|| crate::time::days(365 * 100));

    // A sum past the jiff range but inside the `chrono` range saturates. So a
    // far window or cap stays far, as it did with `chrono`.
    let trailing_edge = crate::time::checked_add_chrono_range(now, window_dur).unwrap_or(now);
    let cap = crate::time::checked_add_chrono_range(first_seen, max_wait_dur).unwrap_or(first_seen);

    trailing_edge.min(cap)
}

/// Returns the first fire deadline and the cap of a new debounce row.
///
/// The cap is `now + max_wait`. The first deadline is `now + window`, but
/// never after the cap. This function is pure and unit-testable.
#[must_use]
pub fn admission_deadlines(
    now: Timestamp,
    window: Duration,
    max_wait: Duration,
) -> (Timestamp, Timestamp) {
    // Clamp absurd/overflowing durations to a large-but-finite value and use
    // checked addition so an extreme `window`/`max_wait` can never panic.
    let window_dur =
        crate::time::from_std_bounded(window).unwrap_or_else(|| crate::time::days(365 * 100));
    let max_wait_dur =
        crate::time::from_std_bounded(max_wait).unwrap_or_else(|| crate::time::days(365 * 100));
    // A sum past the jiff range but inside the `chrono` range saturates. So a
    // far cap does not fire the debounce at once.
    let max_fire_at = crate::time::checked_add_chrono_range(now, max_wait_dur).unwrap_or(now);
    let initial_fire_at = crate::time::checked_add_chrono_range(now, window_dur)
        .unwrap_or(now)
        .min(max_fire_at);
    (initial_fire_at, max_fire_at)
}

// ---------------------------------------------------------------------------
// DB-gated types and functions
// ---------------------------------------------------------------------------

/// Serialised start options stored alongside the last qualifying input.
///
/// Persisted as opaque JSONB in `harvest_debounce.start_options` so the
/// schema stays stable even as `StartWorkflowParams` grows. The stored
/// `context_headers` and `memo` keys hold an envelope when column encoding is
/// on (issue #2043). [`encode_stored_start_options`] and
/// [`decode_stored_start_options`] convert between the two forms.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct DebounceStartOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reuse_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_timeout_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_attrs: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sla_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_headers: Option<std::collections::HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_limit: Option<u32>,
    /// Effective per-key overflow strategy (issue #811), captured at admission so a
    /// debounced / throttled / batched start does NOT silently drop a declared
    /// `on_conflict = "cancel_running"` policy. Absent (`None`) means the default
    /// [`crate::concurrency::ConcurrencyOnConflict::Defer`], so a pre-#811 carrier
    /// row deserialises to today's behaviour.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_on_conflict: Option<crate::concurrency::ConcurrencyOnConflict>,
    /// Effective owner/runbook/severity resolved from `WorkflowInfo` at admission.
    ///
    /// A debounced run then carries the same operator metadata as a normal start.
    /// The fire path has no access to the plugin registry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runbook_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    /// Effective server-side execution-timeout ceiling (seconds), captured at
    /// admission so a debounced start cannot bypass the cap the normal path
    /// enforces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_execution_timeout_ceiling_secs: Option<i64>,
    /// Effective chain-scoped lifetime cap DURATION (seconds), captured at
    /// admission from the workflow-type `chain_execution_timeout` (issue #617).
    ///
    /// A debounced, throttled or batched start then keeps the declared chain cap.
    /// Mirrors `execution_timeout_secs` exactly. `None` = no workflow-declared
    /// chain cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_execution_timeout_secs: Option<i64>,
    /// Effective fleet-wide chain-cap ceiling / default (seconds), captured at
    /// admission (issue #617). Mirrors `max_execution_timeout_ceiling_secs`.
    /// `None` = no fleet-wide chain cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_workflow_chain_timeout_ceiling_secs: Option<i64>,
    /// Effective workflow-input byte cap, captured at admission so a debounced
    /// start cannot bypass the size limit the normal path enforces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_workflow_input_bytes: Option<u64>,
    /// W3C trace context captured at admission time, restored at fire time so
    /// debounced runs carry parent trace linkage (ADR-0001 §3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_context: Option<crate::telemetry::TraceContextCarrier>,
    /// Effective workflow-level retry policy, captured at admission so a
    /// debounced run respects the same retry config as a normal start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_retry_policy: Option<serde_json::Value>,
    /// Server-side ceiling on workflow retry attempts, captured at admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// Completion-callback targets validated at admission time, so a
    /// debounced/batched start honors the caller's registered targets
    /// instead of silently discarding them (issue #605 code review).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_callbacks: Option<serde_json::Value>,
    /// Schedule id that triggered this deferred start (issue #607 throttle +
    /// #488 carryover). Only ever set by the scheduler/backfill/manual-trigger
    /// throttle paths; debounce/batch always leave it `None`, so the carryover
    /// lineage of a throttled scheduled fire survives the deferral. A manual
    /// trigger sets `scheduled_for: None` alongside it (matching its own
    /// immediate-start path), so it is attributed to the schedule without
    /// participating in carryover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<uuid::Uuid>,
    /// Logical schedule slot this deferred start fires for (issue #488).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_for: Option<Timestamp>,
    /// Dispatch origin (issue #534): `scheduled`/`backfill`/`manual_trigger`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// Workflow-start provenance captured at admission and restored at fire
    /// (issue #740).
    ///
    /// A debounced, throttled or batched run records its true source (e.g.
    /// `webhook`, `api`, `batch`), not a hardcoded per-carrier default. On a
    /// pre-#740 serialized row it is `None`, and the fire path uses a per-carrier
    /// default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_source: Option<String>,
    /// Provenance correlation ref captured at admission (issue #740).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_source_ref: Option<String>,
    /// Operator attribution captured at admission (issue #740).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_by: Option<String>,
}

/// Parameters for [`admit_debounced_start`].
#[cfg(feature = "db")]
pub struct AdmitDebounceParams<'a> {
    pub workflow_name: &'a str,
    pub debounce_key: &'a str,
    pub workflow_id: &'a str,
    pub queue_name: &'a str,
    pub last_input: serde_json::Value,
    pub start_options: DebounceStartOptions,
    /// Pre-computed window for this admission (from the effective policy).
    pub window: Duration,
    /// Pre-computed `max_wait` cap (policy value or builder default).
    pub max_wait: Duration,
    pub shard_id: i32,
}

/// Result of a successful debounce admission.
#[cfg(feature = "db")]
#[derive(Debug)]
pub struct DebounceAdmitOutcome {
    /// The resolved debounce key used for the upsert.
    pub debounce_key: String,
    /// The stable `workflow_id` the eventual run will be created with. This is
    /// the **first** request's id for the key (kept across retriggers), which
    /// the caller should echo instead of its own generated id. See
    /// [`admit_debounced_start_with_codecs`]'s doc comment for the legacy-empty-id healing
    /// exception (issue #1430).
    pub workflow_id: String,
    /// Current fire deadline after this admission.
    pub fire_at: Timestamp,
    /// Total qualifying requests seen for this key since the record was created.
    pub pending_count: i32,
    /// `true` when this admission created a brand-new pending record.
    pub is_new_record: bool,
}

/// A pending debounce record surfaced by the management API.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingDebounceRecord {
    pub id: uuid::Uuid,
    pub workflow_name: String,
    pub debounce_key: String,
    pub workflow_id: String,
    pub queue_name: String,
    pub effective_fire_at: Timestamp,
    pub max_fire_at: Timestamp,
    pub pending_count: i32,
    pub shard_id: i32,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// [`admit_debounced_start_with_codecs`], with the identity registry.
///
/// The row then stores the input in clear. An envelope-shaped input gets an
/// identity escape. Engine code calls the `_with_codecs` variant. This call
/// records no metric. [`admit_debounced_start_recorded`] counts the
/// admission.
///
/// # Errors
///
/// As [`admit_debounced_start_with_codecs`].
#[cfg(feature = "db")]
pub async fn admit_debounced_start(
    conn: &mut diesel_async::AsyncPgConnection,
    params: AdmitDebounceParams<'_>,
    gate_active: bool,
) -> crate::error::HarvestResult<Option<DebounceAdmitOutcome>> {
    admit_debounced_start_with_codecs(
        conn,
        params,
        gate_active,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// Upsert a pending debounce record for the given key.
///
/// On the **first qualifying request** for a key, inserts a new row with
/// `effective_fire_at = min(now + window, now + max_wait)` and
/// `max_fire_at = now + max_wait`.
///
/// On **subsequent requests**, updates `effective_fire_at = min(now + window,
/// existing max_fire_at)`, increments `pending_count`, refreshes `queue_name`,
/// and overwrites `last_input` and `start_options` with the most recent
/// request's values (**last-input-wins**). The `workflow_id` is **kept from the
/// first request**. So the stable id in every `202` response is the id the run
/// gets. The stored id is returned, and the caller echoes it, not its own
/// generated id, which may be discarded.
///
/// **Legacy healing (issue #1430):** a row admitted before the #1353 empty-id
/// check shipped can hold a stored empty `workflow_id`. Such a row can never
/// start. A conflicting upsert heals it: the stored id becomes this request's
/// id instead of staying empty. Only an empty stored id is ever healed. A
/// valid first-request id is still kept, as documented above.
///
/// Returns the current state of the record after the upsert. This call
/// records no metric. [`admit_debounced_start_recorded`] counts the
/// admission.
///
/// # Errors
/// Returns `HarvestError` if the database upsert fails.
///
/// `gate_active` carries the caller's admission-gate decision for this request's
/// scope. The upsert and the gate decision run in **one transaction**. When the
/// gate is active, the transaction rolls back, the row is never committed, and
/// the call returns `Ok(None)`. This is the authoritative gate enforcement.
///
/// A post-commit delete after the upsert is visible is racy. A concurrent
/// request for the same key could see the row, update it, and be accepted. The
/// cleanup would then delete the shared row and drop that accepted retrigger.
///
/// The rollback also keeps a pre-existing pending row: a gated *update* leaves
/// the prior committed row intact. It also blocks a burst update that would move
/// a gate-relevant field (e.g. `queue_name`) into the gated scope. The call
/// returns `Ok(Some(outcome))` when admitted.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
pub async fn admit_debounced_start_with_codecs(
    conn: &mut diesel_async::AsyncPgConnection,
    params: AdmitDebounceParams<'_>,
    gate_active: bool,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<Option<DebounceAdmitOutcome>> {
    // Sentinel error used to roll the transaction back when the gate is active
    // (an Ok return would commit). Distinguished from a real DB error below.
    enum AdmitTxnErr {
        Gated,
        Db(diesel::result::Error),
    }
    impl From<diesel::result::Error> for AdmitTxnErr {
        fn from(e: diesel::result::Error) -> Self {
            Self::Db(e)
        }
    }

    #[derive(diesel::QueryableByName)]
    struct UpsertRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        debounce_key: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_id: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        effective_fire_at: Timestamp,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        pending_count: i32,
        #[diesel(sql_type = diesel::sql_types::Bool)]
        is_new_record: bool,
    }

    use diesel_async::{AsyncConnection, RunQueryDsl};

    if params.debounce_key.len() > DEBOUNCE_KEY_MAX_BYTES {
        return Err(crate::error::HarvestError::Config(format!(
            "debounce key length {} bytes exceeds maximum {} bytes; \
             use a shorter key_expr or hash the value before using it as a key",
            params.debounce_key.len(),
            DEBOUNCE_KEY_MAX_BYTES
        )));
    }

    // Reject an empty id before persisting a row (issue #1353). A stored
    // deferred start with no id could only be discarded on fire, not started.
    if params.workflow_id.is_empty() {
        return Err(crate::error::HarvestError::EmptyWorkflowId);
    }

    let (initial_fire_at, max_fire_at) =
        admission_deadlines(Timestamp::now(), params.window, params.max_wait);

    let new_id = uuid::Uuid::new_v4();
    let start_options_json = serde_json::to_value(&params.start_options)
        .unwrap_or_else(|_| serde_json::Value::Object(serde_json::Map::new()));
    // The row stores the headers and the memo in the column form. A gated
    // admission rolls back, so it drops them and needs no encode (issue #2043).
    let start_options_json = if gate_active {
        without_payload_start_options(start_options_json)
    } else {
        encode_stored_start_options(codecs, start_options_json)?
    };

    // Upsert: insert on first request, update deadline + last-input on collision.
    // effective_fire_at is LEAST(now + window, existing max_fire_at) so the cap
    // is honoured across the entire burst.
    let sql = "
        INSERT INTO harvest_debounce
            (id, workflow_name, debounce_key, workflow_id, queue_name,
             last_input, start_options, effective_fire_at, max_fire_at,
             pending_count, shard_id, created_at, updated_at)
        VALUES
            ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, NOW(), NOW())
        ON CONFLICT (workflow_name, debounce_key) DO UPDATE SET
            -- workflow_id keeps the first request's id. That is the id the
            -- run is created with, and every 202 echoes it. One exception
            -- (issue #1430): a row admitted before #1353's empty-id check
            -- shipped can hold a stored empty id. Heal it to this request's
            -- valid id instead of keeping the poisoned empty string.
            -- Otherwise this request's merged payload rides a row the fire
            -- path can only drop as unfireable (see the EmptyWorkflowId arm
            -- in fire_claimed_debounce_row).
            workflow_id = CASE
                WHEN harvest_debounce.workflow_id = '' THEN EXCLUDED.workflow_id
                ELSE harvest_debounce.workflow_id
            END,
            queue_name        = EXCLUDED.queue_name,
            last_input        = EXCLUDED.last_input,
            -- issue #921 review (Codex P2): start_options is last-input-wins
            -- for every field (matching this function's documented semantics)
            -- EXCEPT completion_callbacks, which is merged (array-concatenated)
            -- across every admission in the burst instead of overwritten. A
            -- caller whose request registered a callback must still be
            -- notified when the collapsed execution eventually completes,
            -- even if a later burst member carried no callbacks (or a
            -- different one) and would otherwise clobber the earlier
            -- registration. Duplicate `{url, filter}` entries are harmless:
            -- `resolve_all_targets` already dedups by (url, filter) at
            -- workflow-start time, so this union does not need to dedup here.
            start_options = jsonb_set(
                EXCLUDED.start_options,
                '{completion_callbacks}',
                COALESCE(harvest_debounce.start_options->'completion_callbacks', '[]'::jsonb)
                    || COALESCE(EXCLUDED.start_options->'completion_callbacks', '[]'::jsonb)
            ),
            effective_fire_at = LEAST($8, harvest_debounce.max_fire_at),
            pending_count     = harvest_debounce.pending_count + 1,
            updated_at        = NOW()
        RETURNING
            debounce_key,
            workflow_id,
            effective_fire_at,
            pending_count,
            -- xmax = 0 means the row was just inserted (not updated)
            (xmax = 0) AS is_new_record
    ";

    // The row stores the input in the column form (issue #2043). The fire
    // path decodes it before the start. A gated admission rolls back, so its
    // row never holds an input. It binds `null`. That needs no encode, so a
    // failing codec cannot turn the gate result into an error. It also keeps
    // the plain input out of the write-ahead log.
    let last_input = if gate_active {
        serde_json::Value::Null
    } else {
        codecs.encode_column(&params.last_input)?
    };
    let workflow_name = params.workflow_name;
    let debounce_key = params.debounce_key;
    let workflow_id = params.workflow_id;
    let queue_name = params.queue_name;
    let shard_id = params.shard_id;

    let txn = Box::pin(
        conn.transaction::<DebounceAdmitOutcome, AdmitTxnErr, _>(async |conn| {
            let row: UpsertRow = diesel::sql_query(sql)
                .bind::<diesel::sql_types::Uuid, _>(new_id)
                .bind::<diesel::sql_types::Text, _>(workflow_name)
                .bind::<diesel::sql_types::Text, _>(debounce_key)
                .bind::<diesel::sql_types::Text, _>(workflow_id)
                .bind::<diesel::sql_types::Text, _>(queue_name)
                .bind::<diesel::sql_types::Jsonb, _>(last_input)
                .bind::<diesel::sql_types::Jsonb, _>(start_options_json)
                .bind::<diesel::sql_types::Timestamptz, _>(initial_fire_at.to_diesel())
                .bind::<diesel::sql_types::Timestamptz, _>(max_fire_at.to_diesel())
                .bind::<diesel::sql_types::Integer, _>(shard_id)
                .get_result(conn)
                .await?;

            // Roll back: a gated admission must not leave a committed row. The
            // upsert holds a row lock until this transaction ends. So a
            // concurrent admission for the same key waits behind it and never
            // sees the rolled-back row.
            if gate_active {
                return Err(AdmitTxnErr::Gated);
            }

            Ok(DebounceAdmitOutcome {
                debounce_key: row.debounce_key,
                workflow_id: row.workflow_id,
                fire_at: row.effective_fire_at,
                pending_count: row.pending_count,
                is_new_record: row.is_new_record,
            })
        }),
    )
    .await;

    match txn {
        Ok(outcome) => Ok(Some(outcome)),
        Err(AdmitTxnErr::Gated) => Ok(None),
        Err(AdmitTxnErr::Db(e)) => Err(crate::error::database_error(e)),
    }
}

/// [`admit_debounced_start_with_codecs`], and record the admission on
/// `metrics`.
///
/// A committed admission records `harvest.workflow.debounced` once, after
/// its commit. A gated admission rolls back and records nothing. An error
/// records nothing too. So the start route and an embedder that admits
/// through this call count the same way. The `SQLite` runtime counts at the
/// same step, in its `admit_start`.
///
/// # Errors
///
/// As [`admit_debounced_start_with_codecs`].
#[cfg(feature = "db")]
pub async fn admit_debounced_start_recorded(
    conn: &mut diesel_async::AsyncPgConnection,
    params: AdmitDebounceParams<'_>,
    gate_active: bool,
    codecs: &crate::payload_codec::PayloadCodecs,
    metrics: &dyn crate::telemetry::MetricsRecorder,
) -> crate::error::HarvestResult<Option<DebounceAdmitOutcome>> {
    let workflow_name = params.workflow_name;
    let outcome = admit_debounced_start_with_codecs(conn, params, gate_active, codecs).await?;
    if outcome.is_some() {
        metrics.record_workflow_debounced(workflow_name);
    }
    Ok(outcome)
}

/// Maximum number of debounce rows fired per scanner tick.
///
/// It keeps one shard from being overwhelmed when many keys come due at once.
pub const DEBOUNCE_FIRE_BATCH_SIZE: i64 = 100;

/// Maximum allowed byte length for a debounce key.
///
/// Admission rejects a longer key with [`crate::error::HarvestError::Config`].
/// Otherwise it would persist and then fail with a Postgres constraint
/// violation (VARCHAR index limit). Hash or truncate long natural keys first.
pub const DEBOUNCE_KEY_MAX_BYTES: usize = 2048;

/// Internal row type returned by the debounce fire query.
#[cfg(feature = "db")]
#[derive(diesel::QueryableByName)]
struct FireDueRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_name: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    debounce_key: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    workflow_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    queue_name: String,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    last_input: serde_json::Value,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    start_options: serde_json::Value,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    shard_id: i32,
    /// Needed to compute [`redefer_target`] if this row's fire is blocked by
    /// a quota (issue #1227, Finding 3). It is fetched here, under the same
    /// `FOR UPDATE` claim, rather than in a second round trip.
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    max_fire_at: Timestamp,
}

#[cfg(feature = "db")]
impl crate::quota_lock_order::QuotaLockRow for FireDueRow {
    fn workflow_name(&self) -> &str {
        &self.workflow_name
    }
    fn quota_input(&self) -> &serde_json::Value {
        &self.last_input
    }
}

/// How far a row that does not decode moves its fire time (issue #2043).
///
/// A long backoff keeps the warning rate low. The row still keeps its
/// `max_fire_at` bound.
#[cfg(feature = "db")]
const UNDECODABLE_REDEFER_BACKOFF: Duration = Duration::from_secs(30);

/// Decode the stored input of each claimed row (issue #2043).
///
/// The row stores `last_input` in the column form. The quota ordering and the
/// start both need the plain input. A row that does not decode moves its fire
/// time back and logs a warning with no payload text. It fires after an
/// operator restores the key. The row thus cannot sit at the head of the claim
/// window, and it cannot abort the claim of its neighbours.
///
/// # Errors
///
/// Database failures while the row moves back.
#[cfg(feature = "db")]
async fn decode_due_rows(
    conn: &mut diesel_async::AsyncPgConnection,
    rows: Vec<FireDueRow>,
    codecs: &crate::payload_codec::PayloadCodecs,
    now: Timestamp,
) -> crate::error::HarvestResult<Vec<FireDueRow>> {
    let mut decodable = Vec::with_capacity(rows.len());
    for mut row in rows {
        match codecs.decode_column(&row.last_input).and_then(|plain| {
            let options = decode_stored_start_options(codecs, row.start_options.clone())?;
            Ok((plain, options))
        }) {
            Ok((plain, options)) => {
                row.last_input = plain;
                row.start_options = options;
                decodable.push(row);
            }
            Err(error) => {
                tracing::warn!(
                    debounce_id = %row.id,
                    error_kind = crate::codec_rotation::sweep_error_kind(&error),
                    "debounce input or headers could not be decoded; the row moves back"
                );
                let target =
                    redefer_target(now, row.max_fire_at, now + UNDECODABLE_REDEFER_BACKOFF);
                redefer_debounce_row(conn, row.id, target).await?;
            }
        }
    }
    Ok(decodable)
}

/// Replace the plain payload keys of stored start options with the column form
/// (issue #2043). The headers can carry a tenant and the memo can carry user
/// data, so a buffered start keeps both as ciphertext until it fires.
///
/// # Errors
///
/// [`crate::error::HarvestError`] when a value does not encode.
#[cfg(feature = "db")]
pub(crate) fn encode_stored_start_options(
    codecs: &crate::payload_codec::PayloadCodecs,
    options: serde_json::Value,
) -> crate::error::HarvestResult<serde_json::Value> {
    crate::payload_codec::map_start_option_payloads(options, |cell| codecs.encode_column(cell))
}

/// Undo [`encode_stored_start_options`]. A cell in clear passes through
/// unchanged, so a row from before the change still reads.
///
/// # Errors
///
/// [`crate::error::HarvestError`] when a cell does not decode. The function
/// never returns a partial result.
#[cfg(feature = "db")]
pub(crate) fn decode_stored_start_options(
    codecs: &crate::payload_codec::PayloadCodecs,
    options: serde_json::Value,
) -> crate::error::HarvestResult<serde_json::Value> {
    crate::payload_codec::map_start_option_payloads(options, |cell| codecs.decode_column(cell))
}

/// Remove the payload keys from start options that a rolled-back write binds,
/// or that a reader needs only for the configuration.
#[cfg(feature = "db")]
pub(crate) fn without_payload_start_options(mut options: serde_json::Value) -> serde_json::Value {
    if let Some(map) = options.as_object_mut() {
        for key in crate::payload_codec::START_OPTION_PAYLOAD_KEYS {
            map.remove(key);
        }
    }
    options
}

/// Fire all pending debounce records whose `effective_fire_at` has elapsed.
///
/// The claim (`SELECT ... FOR UPDATE SKIP LOCKED`), the
/// `start_or_load_workflow_execution_collect` call, and the row `DELETE` all run
/// inside **one** transaction, so the row lock is held from claim through delete.
/// This is essential. In autocommit mode, a `FOR UPDATE` lock is released the
/// instant the `SELECT` completes. A concurrent worker could then fire the same
/// key twice. A concurrent `admit_debounced_start` could overwrite the row,
/// extending the deadline or updating `last_input`. The scanner would then fire a
/// stale snapshot and delete the updated row. That breaks the trailing-edge and
/// last-input-wins guarantees. With the lock held, a concurrent upsert blocks
/// until this transaction commits. The row is then gone, and the new trigger
/// starts a fresh debounce cycle.
///
/// Deferred completion-trigger starts (from
/// `start_or_load_workflow_execution_collect`) are spawned **after** the outer
/// transaction commits. So a rollback on a later row never leaves orphaned
/// completion-trigger workflows for a start that did not become durable.
///
/// # Note: scanner gate limitation
///
/// The scanner fires via the core start path (`start_or_load_workflow_execution_collect`)
/// and has no access to plugin-level admission gates set after debounce admission.
/// Gates are evaluated at HTTP admission time; any gate changes between admission
/// and fire are not checked. This is a documented limitation of shard-local debounce
/// (consistent with #247).
///
/// Called from [`crate::timeout::enforce_timeouts_once`] on the existing
/// `spawn_timeout_checker` poll interval — no new background task is spawned.
/// Returns the number of executions started.
///
/// # Errors
/// Returns `HarvestError` if the database query or any execution start fails.
#[cfg(feature = "db")]
type FiredDebounce = (
    String,
    String,
    Vec<crate::completion_trigger::DeferredTriggerStart>,
    Vec<(crate::types::ExecutionId, String)>,
    Vec<crate::execution::StartCancelledRun>,
);

/// Scan and fire due debounce rows on a single shard connection. Returns the
/// fired records (`workflow_name`, `queue_name`, deferred trigger-starts, deferred checks) for the
/// caller to spawn + record metrics after all shards are processed.
#[cfg(feature = "db")]
async fn fire_due_on_conn(
    conn: &mut diesel_async::AsyncPgConnection,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<Vec<FiredDebounce>> {
    use diesel_async::{AsyncConnection, RunQueryDsl};

    // Tolerate a missing `harvest_debounce` table (mixed-schema test fixtures
    // that exercise unrelated timeout behaviour, or a deployment that has not run
    // the migration yet). `to_regclass` returns NULL instead of erroring, so a
    // cheap catalog lookup lets the rest of the timeout sweep proceed rather
    // than aborting the whole pass. In production the table always exists.
    #[derive(diesel::QueryableByName)]
    struct TableExists {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        present: bool,
    }
    let exists: TableExists =
        diesel::sql_query("SELECT to_regclass('harvest_debounce') IS NOT NULL AS present")
            .cache_prepared()
            .get_result(conn)
            .await
            .map_err(crate::error::database_error)?;
    if !exists.present {
        return Ok(Vec::new());
    }

    // Claim + fire + delete the whole due batch in one transaction so the
    // `FOR UPDATE SKIP LOCKED` locks are held until each row is deleted.
    // Deferred trigger-starts are collected and spawned *after* the transaction
    // commits so a rollback cannot leave orphaned completion-trigger workflows.
    //
    // Issue #1822: a deadlock or serialization abort runs the batch again.
    // The rollback releases every claimed row, so the next run claims afresh.
    let fired: Vec<FiredDebounce> = Box::pin(crate::tx_retry::run_with_conflict_retry(
        conn,
        crate::tx_retry::SITE_SCANNER,
        metrics.unwrap_or(&crate::telemetry::NoOpMetrics),
        crate::tx_retry::TxRetryPolicy::DEFAULT,
        async |conn| {
            Box::pin(
                conn.transaction::<Vec<FiredDebounce>, crate::error::HarvestError, _>(
                    async |conn| {
                        let now = Timestamp::now();
                        let due_sql = "
                SELECT id, workflow_name, debounce_key, workflow_id, queue_name,
                       last_input, start_options, shard_id, max_fire_at
                FROM harvest_debounce
                WHERE effective_fire_at <= $1
                ORDER BY effective_fire_at ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            ";

                        let due_rows: Vec<FireDueRow> = diesel::sql_query(due_sql)
                            .bind::<diesel::sql_types::Timestamptz, _>(now.to_diesel())
                            .bind::<diesel::sql_types::BigInt, _>(DEBOUNCE_FIRE_BATCH_SIZE)
                            .cache_prepared()
                            .load(conn)
                            .await
                            .map_err(crate::error::database_error)?;

                        let due_rows = decode_due_rows(conn, due_rows, codecs, now).await?;
                        let due_rows =
                            crate::quota_lock_order::order_due_rows_for_deadlock_free_firing(
                                conn, due_rows,
                            )
                            .await?;

                        let mut results = Vec::with_capacity(due_rows.len());
                        for row in due_rows {
                            if let Some(item) = fire_claimed_debounce_row(conn, row, codecs).await?
                            {
                                results.push(item);
                            }
                        }
                        Ok(results)
                    },
                ),
            )
            .await
        },
    ))
    .await?;

    Ok(fired)
}

/// Fire all due debounced starts across every assigned shard.
///
/// Spawns deferred trigger-starts and records the `debounce_fired` metric after
/// each shard's claim transaction commits, and returns the number of executions
/// started.
///
/// **Sharding:** `harvest_debounce` rows are stored on the *debounce-key* shard
/// (`start_workflow` routes them there), so a single-connection scan would never
/// fire rows on non-default shards. This iterates `shard_assignments` against
/// `sharded_pool` (mirroring the per-shard model the outbox scanners use). When
/// no sharded pool is configured (single-shard deployments), it scans the passed
/// default `conn`, which is the only shard.
///
/// Called from [`crate::timeout::enforce_timeouts_once`] on the existing
/// `spawn_timeout_checker` poll interval — no new background task is spawned.
///
/// # Errors
/// Returns `HarvestError` if a database query or any execution start fails.
#[cfg(feature = "db")]
pub async fn fire_due_debounced_starts(
    conn: &mut diesel_async::AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> crate::error::HarvestResult<usize> {
    fire_due_debounced_starts_with_codecs(
        conn,
        sharded_pool,
        shard_assignments,
        metrics,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`fire_due_debounced_starts`], encoding a flushed `WorkflowStarted.input`
/// through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`fire_due_debounced_starts`].
#[cfg(feature = "db")]
pub async fn fire_due_debounced_starts_with_codecs(
    conn: &mut diesel_async::AsyncPgConnection,
    sharded_pool: &Option<crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    fire_due_debounced_starts_on_conn_shard(
        conn,
        None,
        sharded_pool.as_ref(),
        shard_assignments,
        metrics,
        codecs,
    )
    .await
}

/// [`fire_due_debounced_starts_with_codecs`] for a caller that knows `conn`'s
/// shard. See [`crate::shard::connect_or_reuse`].
#[cfg(feature = "db")]
pub(crate) async fn fire_due_debounced_starts_on_conn_shard(
    conn: &mut diesel_async::AsyncPgConnection,
    conn_shard: Option<crate::types::ShardId>,
    sharded_pool: Option<&crate::shard::ShardedDbPool>,
    shard_assignments: &[crate::types::ShardId],
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<usize> {
    // Spawn a shard's fired follow-ups and record metrics, returning the count.
    // This runs per shard, right after that shard's claim transaction commits.
    // So an error on a *later* shard never drops an earlier shard's committed
    // completion-trigger/parent-close follow-ups (issue #499).
    async fn spawn_fired(
        fired: Vec<FiredDebounce>,
        metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
        conn: &mut diesel_async::AsyncPgConnection,
    ) -> usize {
        let count = fired.len();
        for (workflow_name, queue_name, deferred_starts, deferred_checks, cancel_metrics) in fired {
            for start in deferred_starts {
                start.spawn();
            }
            for check in deferred_checks {
                let _ = crate::execution::check_and_report_unfinished_handlers(
                    conn,
                    check.0,
                    &check.1,
                    Some(metrics),
                )
                .await;
            }
            crate::execution::emit_start_cancel_metrics(metrics, &cancel_metrics);
            // Issue #618, F1: the debounce scanner relays a start that the gate
            // already admitted at HTTP time. The deferred fire counts as an
            // exempt bypass, so an operator sees that it never slips a gate
            // silently. See `admission_gate::producer_contract`.
            crate::telemetry::emit_debounce_fired(metrics, &workflow_name, &queue_name);
        }
        count
    }

    let mut fired_count = 0usize;

    match sharded_pool {
        // Multi-shard: scan each assigned shard's own harvest_debounce table.
        Some(sp) if !shard_assignments.is_empty() => {
            for shard in shard_assignments {
                let Some(mut shard_conn) = crate::shard::connect_or_reuse(
                    conn,
                    conn_shard,
                    sp,
                    *shard,
                    "debounce",
                    crate::shard::ShardConnectError::LogAndSkip,
                )
                .await?
                else {
                    continue;
                };
                // Spawn this shard's results before moving on. On this shard's own
                // error the transaction rolled back. Nothing committed remains to
                // drain, so propagating is safe.
                let fired = fire_due_on_conn(&mut shard_conn, Some(metrics), codecs).await?;
                fired_count += spawn_fired(fired, metrics, &mut shard_conn).await;
            }
        }
        // Single-shard / no sharded pool: the passed connection is the only shard.
        _ => {
            let fired = fire_due_on_conn(conn, Some(metrics), codecs).await?;
            fired_count += spawn_fired(fired, metrics, conn).await;
        }
    }

    Ok(fired_count)
}

/// Delete a single pending debounce row by id.
#[cfg(feature = "db")]
async fn delete_debounce_row(
    conn: &mut diesel_async::AsyncPgConnection,
    row_id: uuid::Uuid,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;
    diesel::sql_query("DELETE FROM harvest_debounce WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(row_id)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Re-defer backoff for a row blocked by an exhausted per-tenant quota
/// (issue #946) at fire time. Mirrors `throttle.rs`'s identically-named,
/// identically-valued constant — kept as a separate `const` per file purely
/// for log/intent clarity; nothing depends on the two staying numerically
/// equal.
#[cfg(feature = "db")]
const QUOTA_REDEFER_BACKOFF: Duration = Duration::from_secs(5);

/// Compute the new `effective_fire_at` for a debounce row blocked by an
/// exhausted per-tenant quota at fire time (issue #946, hardened by #1227
/// Finding 3).
///
/// Clamps `proposed` to the row's own `max_fire_at`, preserving the
/// pre-existing `max_wait` contract, **unless `max_fire_at` has already
/// passed**. Once the deadline itself is in the past, `LEAST(proposed,
/// max_fire_at)` would always evaluate to that past `max_fire_at`. That
/// writes an already-expired `effective_fire_at` back to the row. The row
/// then re-qualifies as due on the very next scanner tick. That defeats the
/// backoff entirely for exactly the case where it matters most: a row stuck
/// past its deadline on a persistently exhausted quota. Past that point the
/// row instead gets the bounded backoff **unclamped**. The quota block has
/// already blown the `max_wait` cap, so there is no deadline left to honor.
/// The alternative is to drop the row. That would silently discard a
/// debounced start the caller is still waiting on.
///
/// Deliberately NOT gated behind `#[cfg(feature = "db")]` like its caller
/// (`redefer_debounce_row`). This function is pure `DateTime` arithmetic with
/// no database dependency. The ungated unit tests below need to call it
/// regardless of which features are enabled. Its only PRODUCTION caller is
/// still `db`-gated, though. So a downstream crate's non-test build with `db`
/// off would flag it as dead code (as `autumn-harvest-sqlite` does). Hence the
/// standard `#[cfg_attr(not(feature = "db"), allow(dead_code))]`, used
/// throughout this crate for exactly that shape.
#[cfg_attr(not(feature = "db"), allow(dead_code))]
fn redefer_target(now: Timestamp, max_fire_at: Timestamp, proposed: Timestamp) -> Timestamp {
    if max_fire_at < now {
        proposed
    } else {
        proposed.min(max_fire_at)
    }
}

/// Push a quota-blocked debounce row's `effective_fire_at` forward to
/// `new_effective_fire_at` — the caller has already applied
/// [`redefer_target`]'s `max_fire_at` clamp. Runs inside the caller's fire
/// transaction so the row-level `FOR UPDATE` lock is held through the
/// update. Mirrors [`delete_debounce_row`]'s parameterized `sql_query` style.
#[cfg(feature = "db")]
async fn redefer_debounce_row(
    conn: &mut diesel_async::AsyncPgConnection,
    row_id: uuid::Uuid,
    new_effective_fire_at: Timestamp,
) -> crate::error::HarvestResult<()> {
    use diesel_async::RunQueryDsl;
    diesel::sql_query("UPDATE harvest_debounce SET effective_fire_at = $2 WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(row_id)
        .bind::<diesel::sql_types::Timestamptz, _>(new_effective_fire_at.to_diesel())
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(())
}

/// Fire one already-claimed (row-locked) debounce row: start the execution and
/// delete the record. Must run inside the caller's transaction so the row lock
/// taken by the claim `SELECT ... FOR UPDATE` is held through the delete.
///
/// Returns `Some((workflow_name, queue_name, deferred_starts))` when a run
/// started. The caller then spawns deferred trigger-starts and records the
/// metric after the outer transaction commits.
///
/// Returns `None` when the start was a no-op, e.g. `AlreadyExists` under a
/// reject/duplicate reuse policy. The row is deleted, so the scanner does not
/// retry the doomed start forever.
#[cfg(feature = "db")]
#[allow(clippy::too_many_lines)]
async fn fire_claimed_debounce_row(
    conn: &mut diesel_async::AsyncPgConnection,
    row: FireDueRow,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> crate::error::HarvestResult<Option<FiredDebounce>> {
    let opts: DebounceStartOptions = serde_json::from_value(row.start_options).unwrap_or_default();

    let shard = crate::types::ShardId::new(row.shard_id);
    let exec_id = crate::types::ExecutionId::new_for_shard(shard);

    let DeferredAdmissionFields {
        reuse_policy,
        execution_timeout,
        sla,
        max_execution_timeout_ceiling,
        chain_execution_timeout,
        max_workflow_chain_timeout_ceiling,
        priority,
    } = decode_deferred_admission_fields(&opts);

    let workflow_name = row.workflow_name;
    let workflow_id = row.workflow_id;
    let queue_name = row.queue_name;
    let debounce_key = row.debounce_key;
    let row_id = row.id;
    let max_fire_at = row.max_fire_at;
    let owner = opts.owner;
    let runbook_url = opts.runbook_url;
    let severity = opts.severity;
    // Restore the provenance captured at admission (issue #740). A pre-#740 row
    // (no captured source) falls back to `Api`: the debounce admission path is
    // the plain HTTP start route.
    let start_source = opts.start_source.as_deref().map_or(
        crate::types::StartSource::Api,
        crate::types::StartSource::from_str,
    );
    let start_source_ref = opts.start_source_ref;
    let started_by = opts.started_by;

    // The stored JSON can mark a schedule policy. Keep that source (issue #2409).
    let (retry_policy, retry_source) =
        crate::workflow_retry::decode_optional(opts.workflow_retry_policy.as_ref());
    let params = crate::execution::StartWorkflowParams {
        execution_timeout,
        memo: opts.memo,
        search_attrs: opts.search_attrs,
        reuse_policy,
        trace_context: opts.trace_context,
        max_execution_timeout_ceiling,
        chain_execution_timeout,
        max_workflow_chain_timeout_ceiling,
        concurrency_key: opts.concurrency_key,
        // Issue #2407: the limit of the type when the start fires.
        concurrency_limit: crate::completion_trigger::fire_time_concurrency_limit(
            &workflow_name,
            opts.concurrency_limit,
        ),
        concurrency_on_conflict: opts.concurrency_on_conflict.unwrap_or_default(),
        priority,
        max_workflow_input_bytes: opts.max_workflow_input_bytes.unwrap_or(u64::MAX),
        owner: owner.as_deref(),
        runbook_url: runbook_url.as_deref(),
        severity: severity.as_deref(),
        context_headers: opts.context_headers,
        sla,
        workflow_retry_policy: retry_policy,
        workflow_retry_source: retry_source,
        max_workflow_attempts_ceiling: opts.max_workflow_attempts_ceiling,
        completion_callbacks: opts.completion_callbacks,
        start_source,
        start_source_ref: start_source_ref.as_deref(),
        started_by: started_by.as_deref(),
        ..crate::execution::StartWorkflowParams::new(
            &workflow_name,
            &workflow_id,
            exec_id,
            row.last_input,
            &queue_name,
        )
    };

    // `in_outer_transaction = true`: this runs inside the scanner's fire
    // transaction. So a TerminateIfRunning pre-check cancellation is a savepoint
    // that rolls back with this transaction on error. The collect fn must not
    // spawn its follow-ups, because they would be orphaned. Deferred starts returned on
    // success are spawned by the caller only after the fire transaction commits.
    match crate::execution::start_or_load_workflow_execution_collect_with_codecs(
        conn, params, true, false, None, None, codecs,
    )
    .await
    {
        Ok((started, deferred_starts, deferred_checks, cancel_metrics)) => {
            delete_debounce_row(conn, row_id).await?;
            tracing::info!(
                workflow_name = %workflow_name,
                debounce_key = %debounce_key,
                exec_id = %started.exec_id,
                queue = %queue_name,
                "debounced start fired",
            );
            Ok(Some((
                started.workflow_name,
                queue_name,
                deferred_starts,
                deferred_checks,
                cancel_metrics,
            )))
        }
        // The target workflow_id is already taken under the reuse policy, so the
        // debounce intent cannot produce a new run. Drop the record so the
        // scanner does not retry the doomed start on every tick (and block the
        // rest of the batch).
        Err(crate::error::HarvestError::AlreadyExists { .. }) => {
            delete_debounce_row(conn, row_id).await?;
            tracing::warn!(
                workflow_name = %workflow_name,
                debounce_key = %debounce_key,
                workflow_id = %workflow_id,
                "debounced start skipped: workflow_id already exists under reuse policy",
            );
            Ok(None)
        }
        // An empty workflow_id here can only be a LEGACY row (issue #1353).
        // It predates this validation -- the admission path now rejects an
        // empty id before a debounce row can ever be written. Such a row
        // can never start, so retrying it changes
        // nothing. An un-caught `?` here would abort this whole batch's
        // fire transaction. It would repeat the same failure every scanner
        // tick. That starves every later scanner duty for as long as the
        // row sits at the head of the claim queue. That is the exact
        // hazard the `AlreadyExists` arm above already guards against.
        // Drop the row the same way.
        Err(crate::error::HarvestError::EmptyWorkflowId) => {
            delete_debounce_row(conn, row_id).await?;
            tracing::warn!(
                workflow_name = %workflow_name,
                debounce_key = %debounce_key,
                "debounced start skipped: legacy row has an empty workflow_id (issue #1353)",
            );
            Ok(None)
        }
        // Issue #946 (Task #7 hardening): a declared per-tenant quota is
        // exhausted at fire time. Unlike `AlreadyExists` above, this is
        // TEMPORARY. Usage frees up as an existing execution completes or is
        // deleted. So the row is RE-DEFERRED, not dropped: it stays, with
        // `effective_fire_at` bumped by a backoff and clamped at `max_fire_at`.
        // A bare `?` would abort this whole scanner tick's claim transaction.
        //
        // A debounce admission never runs the quota check itself, because no
        // execution row exists yet (see the module docs). So this fire-time
        // path is the FIRST point where a debounced start sees the cap. An
        // uncaught `?` here would roll back every OTHER started row in the
        // batch and propagate out through `enforce_timeouts_once`. That starves
        // every later scanner duty on every tick, while one quota-blocked tenant
        // sits at the head of the claim queue. Those duties include
        // history-ceiling enforcement, broken-session/mutex-lease reclaim and
        // the start-idempotency sweep.
        Err(crate::error::HarvestError::QuotaExceeded {
            workflow_name,
            key,
            resource,
            limit,
            current,
        }) => {
            let now = Timestamp::now();
            let new_effective_fire_at =
                redefer_target(now, max_fire_at, now + QUOTA_REDEFER_BACKOFF);
            redefer_debounce_row(conn, row_id, new_effective_fire_at).await?;
            tracing::debug!(
                workflow_name = %workflow_name,
                debounce_key = %debounce_key,
                workflow_id = %workflow_id,
                quota_key = %key,
                resource = %resource,
                limit,
                current,
                "debounced start blocked by a per-tenant quota at fire time; \
                 re-deferred with backoff",
            );
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Parse a persisted reuse-policy string back into its typed form.
///
/// Shared with `throttle.rs`, which persists the same string representation in
/// its own deferred-start options blob (`DebounceStartOptions.reuse_policy`).
#[cfg(feature = "db")]
pub(crate) fn parse_reuse_policy(s: &str) -> Option<crate::types::WorkflowIdReusePolicy> {
    use crate::types::WorkflowIdReusePolicy::{
        AllowDuplicate, AllowDuplicateFailedOnly, RejectDuplicate, TerminateIfRunning,
    };
    match s {
        "allow_duplicate" => Some(AllowDuplicate),
        "reject_duplicate" => Some(RejectDuplicate),
        "allow_duplicate_failed_only" => Some(AllowDuplicateFailedOnly),
        "terminate_if_running" => Some(TerminateIfRunning),
        _ => None,
    }
}

/// Timing, reuse-policy and priority fields common to every deferred
/// (debounce/throttle/batch) fire path, decoded from the persisted
/// [`DebounceStartOptions`].
///
/// Shared with `throttle.rs` and `event_batch.rs`, which each fire a
/// different deferred-start carrier from the same `DebounceStartOptions`
/// blob. `start_source`'s pre-#740-row fallback differs by carrier (API vs.
/// batch vs. schedule/backfill-derived), so it stays decoded at each call
/// site rather than here.
#[cfg(feature = "db")]
pub(crate) struct DeferredAdmissionFields {
    pub reuse_policy: crate::types::WorkflowIdReusePolicy,
    pub execution_timeout: Option<jiff::SignedDuration>,
    pub sla: Option<jiff::SignedDuration>,
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
    /// Chain-scoped lifetime cap captured at admission (issue #617), so a
    /// deferred start of a `#[workflow(chain_execution_timeout = ...)]`
    /// workflow does not silently drop the declared cap.
    pub chain_execution_timeout: Option<jiff::SignedDuration>,
    pub max_workflow_chain_timeout_ceiling: Option<jiff::SignedDuration>,
    pub priority: crate::types::Priority,
}

/// Decode [`DeferredAdmissionFields`] from persisted start options.
///
/// Pure and unit-testable without a database.
#[cfg(feature = "db")]
#[must_use]
pub(crate) fn decode_deferred_admission_fields(
    opts: &DebounceStartOptions,
) -> DeferredAdmissionFields {
    DeferredAdmissionFields {
        reuse_policy: opts
            .reuse_policy
            .as_deref()
            .and_then(parse_reuse_policy)
            .unwrap_or(crate::types::WorkflowIdReusePolicy::AllowDuplicate),
        execution_timeout: opts.execution_timeout_secs.and_then(duration_from_secs),
        sla: opts.sla_secs.and_then(duration_from_secs),
        max_execution_timeout_ceiling: opts
            .max_execution_timeout_ceiling_secs
            .and_then(duration_from_secs),
        chain_execution_timeout: opts
            .chain_execution_timeout_secs
            .and_then(duration_from_secs),
        max_workflow_chain_timeout_ceiling: opts
            .max_workflow_chain_timeout_ceiling_secs
            .and_then(duration_from_secs),
        priority: opts
            .priority
            .and_then(crate::types::Priority::from_i32)
            .unwrap_or_default(),
    }
}

/// Returns `secs` as a duration, or `None` past `i64::MAX` milliseconds.
///
/// This keeps the bound of `chrono::Duration::try_seconds`. A stored option
/// past that bound decodes as no limit, as it did before.
#[cfg(feature = "db")]
fn duration_from_secs(secs: i64) -> Option<jiff::SignedDuration> {
    secs.checked_mul(1000)?;
    Some(jiff::SignedDuration::from_secs(secs))
}

/// List all pending debounce records on this shard for the management API.
///
/// # Errors
/// Returns `HarvestError` if the database query fails.
#[cfg(feature = "db")]
pub async fn list_pending_debounce(
    conn: &mut diesel_async::AsyncPgConnection,
) -> crate::error::HarvestResult<Vec<PendingDebounceRecord>> {
    use diesel_async::RunQueryDsl;

    #[derive(diesel::QueryableByName)]
    struct ListRow {
        #[diesel(sql_type = diesel::sql_types::Uuid)]
        id: uuid::Uuid,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_name: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        debounce_key: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        workflow_id: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        queue_name: String,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        effective_fire_at: Timestamp,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        max_fire_at: Timestamp,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        pending_count: i32,
        #[diesel(sql_type = diesel::sql_types::Integer)]
        shard_id: i32,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        created_at: Timestamp,
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        updated_at: Timestamp,
    }

    let rows: Vec<ListRow> = diesel::sql_query(
        "SELECT id, workflow_name, debounce_key, workflow_id, queue_name,
                effective_fire_at, max_fire_at, pending_count, shard_id,
                created_at, updated_at
         FROM harvest_debounce
         ORDER BY effective_fire_at ASC",
    )
    .load(conn)
    .await
    .map_err(crate::error::database_error)?;

    Ok(rows
        .into_iter()
        .map(|row| PendingDebounceRecord {
            id: row.id,
            workflow_name: row.workflow_name,
            debounce_key: row.debounce_key,
            workflow_id: row.workflow_id,
            queue_name: row.queue_name,
            effective_fire_at: row.effective_fire_at,
            max_fire_at: row.max_fire_at,
            pending_count: row.pending_count,
            shard_id: row.shard_id,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Unit tests (no DB required)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    #[cfg(feature = "db")]
    #[test]
    fn fire_due_row_gives_the_quota_lock_inputs() {
        use crate::quota_lock_order::QuotaLockRow;
        let row = FireDueRow {
            id: uuid::Uuid::new_v4(),
            workflow_name: "wf_a".to_string(),
            debounce_key: "k".to_string(),
            workflow_id: "w".to_string(),
            queue_name: "default".to_string(),
            last_input: serde_json::json!({ "tenant_id": "t1" }),
            start_options: serde_json::json!({ "tenant_id": "wrong" }),
            shard_id: 0,
            max_fire_at: Timestamp::now(),
        };
        assert_eq!(row.workflow_name(), "wf_a");
        assert_eq!(row.quota_input()["tenant_id"], "t1");
    }

    fn ts(year: i32, month: u32, day: u32, h: u32, m: u32, s: u32) -> Timestamp {
        crate::time::utc_ymd_hms(year, month, day, h, m, s).unwrap()
    }

    // ── DebouncePolicy construction ──────────────────────────────────────────

    #[test]
    fn policy_fields_accessible() {
        let policy = DebouncePolicy {
            key_expr: "input.user_id",
            window: Duration::from_secs(30),
            max_wait: Some(Duration::from_secs(300)),
        };
        assert_eq!(policy.key_expr, "input.user_id");
        assert_eq!(policy.window, Duration::from_secs(30));
        assert_eq!(policy.max_wait, Some(Duration::from_secs(300)));
    }

    #[test]
    fn policy_max_wait_none() {
        let policy = DebouncePolicy {
            key_expr: "tenant_id",
            window: Duration::from_secs(10),
            max_wait: None,
        };
        assert!(policy.max_wait.is_none());
    }

    // ── resolve_debounce_key ─────────────────────────────────────────────────

    #[test]
    fn resolve_top_level_field() {
        let input = serde_json::json!({ "user_id": "alice" });
        assert_eq!(
            resolve_debounce_key("user_id", &input),
            Some("alice".to_string())
        );
    }

    #[test]
    fn resolve_input_prefix_stripped() {
        let input = serde_json::json!({ "user_id": "alice" });
        assert_eq!(
            resolve_debounce_key("input.user_id", &input),
            Some("alice".to_string())
        );
    }

    #[test]
    fn resolve_nested_path() {
        let input = serde_json::json!({ "event": { "tenant_id": "acme" } });
        assert_eq!(
            resolve_debounce_key("event.tenant_id", &input),
            Some("acme".to_string())
        );
    }

    #[test]
    fn resolve_missing_field_returns_none() {
        let input = serde_json::json!({ "other": "val" });
        assert_eq!(resolve_debounce_key("user_id", &input), None);
    }

    #[test]
    fn resolve_null_returns_none() {
        let input = serde_json::json!({ "user_id": null });
        assert_eq!(resolve_debounce_key("user_id", &input), None);
    }

    #[test]
    fn resolve_integer_coerced_to_string() {
        let input = serde_json::json!({ "user_id": 42 });
        assert_eq!(
            resolve_debounce_key("user_id", &input),
            Some("42".to_string())
        );
    }

    #[test]
    fn resolve_non_object_input_returns_none() {
        let input = serde_json::json!("plain");
        assert_eq!(resolve_debounce_key("user_id", &input), None);
    }

    // ── compute_fire_deadline ────────────────────────────────────────────────

    #[test]
    fn trailing_edge_extension() {
        // Each call to compute_fire_deadline pushes the deadline out.
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let window = Duration::from_secs(30);
        let max_wait = Duration::from_secs(300);
        let first_seen = t0;

        // First request: deadline = t0 + 30s
        let d1 = compute_fire_deadline(t0, window, first_seen, max_wait);
        assert_eq!(d1, t0 + jiff::SignedDuration::from_secs(30));

        // Second request arrives 10s later: deadline = (t0+10) + 30s = t0+40s
        let t1 = t0 + jiff::SignedDuration::from_secs(10);
        let d2 = compute_fire_deadline(t1, window, first_seen, max_wait);
        assert_eq!(d2, t0 + jiff::SignedDuration::from_secs(40));

        // Deadline moved out (trailing edge).
        assert!(d2 > d1);
    }

    #[test]
    fn max_wait_cap_clamps_deadline() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let window = Duration::from_secs(30);
        let max_wait = Duration::from_secs(60); // tight cap

        // Request arrives 40s after first_seen: trailing edge = now+30s = t0+70s,
        // but cap = t0+60s → deadline is clamped to t0+60s.
        let t1 = t0 + jiff::SignedDuration::from_secs(40);
        let deadline = compute_fire_deadline(t1, window, t0, max_wait);
        let cap = t0 + jiff::SignedDuration::from_secs(60);
        assert_eq!(deadline, cap, "deadline should be clamped to max_fire_at");
    }

    #[test]
    fn deadline_never_exceeds_max_fire_at() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let window = Duration::from_secs(30);
        let max_wait = Duration::from_secs(60);
        let cap = t0 + jiff::SignedDuration::from_secs(60);

        for i in 0..20i64 {
            let now = t0 + jiff::SignedDuration::from_secs(i * 5);
            let deadline = compute_fire_deadline(now, window, t0, max_wait);
            assert!(
                deadline <= cap,
                "deadline {deadline} exceeded cap {cap} at request {i}"
            );
        }
    }

    #[test]
    fn independent_keys_have_independent_deadlines() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let window = Duration::from_secs(30);
        let max_wait = Duration::from_secs(300);

        // Key A: last request at t0
        let deadline_a = compute_fire_deadline(t0, window, t0, max_wait);

        // Key B: last request at t0 + 15s
        let t1 = t0 + jiff::SignedDuration::from_secs(15);
        let deadline_b = compute_fire_deadline(t1, window, t1, max_wait);

        assert_ne!(deadline_a, deadline_b);
        assert_eq!(deadline_a, t0 + jiff::SignedDuration::from_secs(30));
        assert_eq!(deadline_b, t0 + jiff::SignedDuration::from_secs(45));
    }

    #[test]
    fn window_zero_fires_immediately() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        // A zero window means every request fires immediately (trailing edge = now).
        let deadline = compute_fire_deadline(t0, Duration::ZERO, t0, Duration::from_secs(300));
        assert_eq!(deadline, t0, "zero window should produce fire_at = now");
    }

    /// chrono read a `max_wait` past `i64::MAX` milliseconds as 100 years.
    /// The debounce then still fires on its window, not at once.
    #[test]
    fn a_max_wait_past_the_chrono_range_keeps_the_window() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let window = Duration::from_secs(30);
        let max_wait = Duration::from_hours(23_999_999_999_976);
        let deadline = compute_fire_deadline(t0, window, t0, max_wait);
        assert_eq!(deadline, t0 + jiff::SignedDuration::from_secs(30));
    }

    /// `chrono` held `now` plus 10,000 years. A cap that far past the jiff
    /// range saturates, so the debounce still fires on its window.
    #[test]
    fn a_far_max_wait_inside_the_chrono_range_keeps_the_window() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let thirty = Duration::from_secs(30);
        let ten_thousand_years = Duration::from_hours(87_660_000);
        let expected = t0 + jiff::SignedDuration::from_secs(30);
        assert_eq!(
            compute_fire_deadline(t0, thirty, t0, ten_thousand_years),
            expected
        );
        assert_eq!(
            admission_deadlines(t0, thirty, ten_thousand_years),
            (expected, Timestamp::MAX)
        );
    }

    /// A window that far past the jiff range fires on the cap, not at once.
    #[test]
    fn a_far_window_inside_the_chrono_range_fires_on_the_cap() {
        let t0 = ts(2026, 6, 18, 10, 0, 0);
        let hour = Duration::from_secs(3_600);
        let ten_thousand_years = Duration::from_hours(87_660_000);
        let expected = t0 + jiff::SignedDuration::from_hours(1);
        assert_eq!(
            compute_fire_deadline(t0, ten_thousand_years, t0, hour),
            expected
        );
        assert_eq!(
            admission_deadlines(t0, ten_thousand_years, hour),
            (expected, expected)
        );
    }

    // ── redefer_target (issue #1227, Finding 3) ─────────────────────────────

    #[test]
    fn redefer_target_clamps_to_max_fire_at_when_deadline_still_ahead() {
        let now = ts(2026, 6, 18, 10, 0, 0);
        let max_fire_at = now + jiff::SignedDuration::from_secs(3); // deadline in 3s
        let proposed = now + QUOTA_REDEFER_BACKOFF_FOR_TEST; // backoff of 5s overshoots it
        let target = redefer_target(now, max_fire_at, proposed);
        assert_eq!(
            target, max_fire_at,
            "a still-future max_fire_at must keep clamping the backoff, \
             preserving the pre-existing max_wait contract"
        );
    }

    #[test]
    fn redefer_target_does_not_clamp_when_max_fire_at_already_passed() {
        let now = ts(2026, 6, 18, 10, 0, 0);
        let max_fire_at = now - jiff::SignedDuration::from_secs(30); // deadline already blown
        let proposed = now + QUOTA_REDEFER_BACKOFF_FOR_TEST;
        let target = redefer_target(now, max_fire_at, proposed);
        assert_eq!(
            target, proposed,
            "once max_fire_at has passed, the clamp must not apply -- clamping \
             would write an already-expired effective_fire_at"
        );
        assert!(
            target > now,
            "the redeferred target must be in the future, not a past timestamp \
             (issue #1227 Finding 3: LEAST(now + backoff, an already-past \
             max_fire_at) evaluates to the past max_fire_at, defeating the \
             backoff and re-qualifying the row as due on the very next tick)"
        );
    }

    #[test]
    fn redefer_target_at_exact_deadline_still_clamps() {
        // max_fire_at == now is the boundary: not yet "passed", so the
        // pre-existing clamp behavior applies unchanged.
        let now = ts(2026, 6, 18, 10, 0, 0);
        let proposed = now + QUOTA_REDEFER_BACKOFF_FOR_TEST;
        let target = redefer_target(now, now, proposed);
        assert_eq!(target, now);
    }

    const QUOTA_REDEFER_BACKOFF_FOR_TEST: jiff::SignedDuration = jiff::SignedDuration::from_secs(5);

    // ── decode_deferred_admission_fields ─────────────────────────────────────
    //
    // Characterizes the field-by-field decode shared by debounce/throttle/
    // batch fire (clone class: debounce.rs, throttle.rs, event_batch.rs x2;
    // co-changed in 896978eb (#617) and 3fa812d2 (#740)). Pins the behavior
    // that was previously inlined at each of those four call sites.

    #[cfg(feature = "db")]
    #[test]
    fn decode_deferred_admission_fields_all_absent_uses_defaults() {
        let decoded = decode_deferred_admission_fields(&DebounceStartOptions::default());
        assert_eq!(
            decoded.reuse_policy,
            crate::types::WorkflowIdReusePolicy::AllowDuplicate
        );
        assert_eq!(decoded.execution_timeout, None);
        assert_eq!(decoded.sla, None);
        assert_eq!(decoded.max_execution_timeout_ceiling, None);
        assert_eq!(decoded.chain_execution_timeout, None);
        assert_eq!(decoded.max_workflow_chain_timeout_ceiling, None);
        assert_eq!(decoded.priority, crate::types::Priority::default());
    }

    #[cfg(feature = "db")]
    #[test]
    fn decode_deferred_admission_fields_decodes_every_present_field() {
        let opts = DebounceStartOptions {
            reuse_policy: Some("reject_duplicate".to_string()),
            execution_timeout_secs: Some(30),
            sla_secs: Some(60),
            max_execution_timeout_ceiling_secs: Some(3600),
            chain_execution_timeout_secs: Some(7200),
            max_workflow_chain_timeout_ceiling_secs: Some(86400),
            priority: Some(crate::types::Priority::High.as_i32()),
            ..DebounceStartOptions::default()
        };
        let decoded = decode_deferred_admission_fields(&opts);
        assert_eq!(
            decoded.reuse_policy,
            crate::types::WorkflowIdReusePolicy::RejectDuplicate
        );
        assert_eq!(
            decoded.execution_timeout,
            Some(jiff::SignedDuration::from_secs(30))
        );
        assert_eq!(decoded.sla, Some(jiff::SignedDuration::from_secs(60)));
        assert_eq!(
            decoded.max_execution_timeout_ceiling,
            Some(jiff::SignedDuration::from_secs(3600))
        );
        assert_eq!(
            decoded.chain_execution_timeout,
            Some(jiff::SignedDuration::from_secs(7200))
        );
        assert_eq!(
            decoded.max_workflow_chain_timeout_ceiling,
            Some(jiff::SignedDuration::from_secs(86400))
        );
        assert_eq!(decoded.priority, crate::types::Priority::High);
    }

    #[cfg(feature = "db")]
    #[test]
    fn decode_deferred_admission_fields_unparseable_reuse_policy_falls_back() {
        // An unrecognised persisted string must fall back to AllowDuplicate,
        // not error. A future build version may write a string this build
        // does not know. This mirrors every inline call site's prior
        // behavior.
        let opts = DebounceStartOptions {
            reuse_policy: Some("some_future_policy".to_string()),
            ..DebounceStartOptions::default()
        };
        let decoded = decode_deferred_admission_fields(&opts);
        assert_eq!(
            decoded.reuse_policy,
            crate::types::WorkflowIdReusePolicy::AllowDuplicate
        );
    }

    #[cfg(feature = "db")]
    #[test]
    fn decode_deferred_admission_fields_unparseable_priority_falls_back() {
        let opts = DebounceStartOptions {
            priority: Some(999),
            ..DebounceStartOptions::default()
        };
        let decoded = decode_deferred_admission_fields(&opts);
        assert_eq!(decoded.priority, crate::types::Priority::default());
    }
}
