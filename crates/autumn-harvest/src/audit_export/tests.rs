//! Unit tests of the audit export module. They need no database.

#[cfg(feature = "db")]
use super::checker::audit_export_liveness_interval;
#[cfg(feature = "db")]
use super::index::BuildEnd;
#[cfg(feature = "db")]
use super::index::BuildKey;
#[cfg(feature = "db")]
use super::index::INDEX_BUILD_GATE;
#[cfg(feature = "db")]
use super::index::INDEX_BUILD_RETRY;
#[cfg(feature = "db")]
use super::index::INDEX_PROBE_GATE;
#[cfg(feature = "db")]
use super::index::InFlightGuard;
#[cfg(feature = "db")]
use super::index::NoticeKey;
#[cfg(feature = "db")]
use super::index::ProbeKey;
#[cfg(all(feature = "db", test))]
use super::index::build_unexported_index_on_dedicated_connection;
#[cfg(feature = "db")]
use super::index::database_identity_of;
#[cfg(feature = "db")]
use super::index::dsn_fingerprint;
#[cfg(feature = "db")]
use super::index::index_build_due;
#[cfg(feature = "db")]
use super::index::index_build_finished;
#[cfg(feature = "db")]
use super::index::index_notice_due;
#[cfg(feature = "db")]
use super::index::index_probe_due;
#[cfg(feature = "db")]
use super::index::notice_key;
#[cfg(feature = "db")]
use super::index::until_cancelled;
#[cfg(feature = "db")]
use super::runtime_config::apply_config_edge;
use super::runtime_config::direct_worker_runtime_config;
#[cfg(feature = "db")]
use super::runtime_config::disabled_tick_shards;
#[cfg(feature = "db")]
use super::runtime_config::report_if_disabled;
#[cfg(feature = "db")]
use super::runtime_config::split_reserve;
#[cfg(feature = "db")]
use super::scanner::deliver_within_lease;
#[cfg(feature = "db")]
use super::scanner::fence_against_sink_swap;
use super::*;
use jiff::Timestamp;
use std::time::Duration;
use uuid::Uuid;

fn rec(seq: i64) -> AuditExportRecord {
    AuditExportRecord {
        shard: 3,
        seq,
        id: Uuid::from_u128(u128::try_from(seq).unwrap_or(0)),
        shard_id: Some(3),
        occurred_at: Timestamp::from_second(1_800_000_000).expect("valid ts"),
        actor: "alice".to_string(),
        operation: "workflow.cancel".to_string(),
        target_type: "workflow".to_string(),
        target_id: Some("exec-1".to_string()),
        route_or_command: "POST /workflows/{id}/cancel".to_string(),
        request_id: None,
        idempotency_key: None,
        status: "SUCCEEDED".to_string(),
        error_summary: None,
        source: "api".to_string(),
        chain_prev: None,
        chain_newest_before: None,
        chain_hash: None,
    }
}

// ── JSON-lines batch shape ──────────────────────────────────────────────

#[test]
fn serialize_batch_emits_one_compact_json_object_per_line() {
    let body = serialize_batch(&[rec(1), rec(2), rec(3)]).expect("serializes");
    let text = String::from_utf8(body).expect("utf8");
    assert!(
        text.ends_with('\n'),
        "JSON-lines bodies must end with a newline so a log-ingest tail never \
         merges the last record with the next batch; got {text:?}"
    );
    let lines: Vec<&str> = text.trim_end_matches('\n').split('\n').collect();
    assert_eq!(lines.len(), 3, "one line per record");
    for (i, line) in lines.iter().enumerate() {
        let parsed: serde_json::Value = serde_json::from_str(line).expect("each line is JSON");
        assert_eq!(
            parsed["seq"],
            serde_json::json!(i64::try_from(i).unwrap() + 1)
        );
        assert!(
            !line.contains('\n'),
            "a record must never contain a raw newline or it would split a line"
        );
    }
}

#[test]
fn serialize_batch_of_no_records_is_empty() {
    let body = serialize_batch(&[]).expect("serializes");
    assert!(
        body.is_empty(),
        "an empty batch must produce no bytes at all"
    );
}

// Redrive byte-identity (AC6): re-exporting the same (shard, seq) records
// must produce exactly the same bytes. Otherwise the receiver's dedup on
// (shard, seq) would check a different payload than it stored.
#[test]
fn serialize_batch_is_byte_identical_across_calls() {
    let first = serialize_batch(&[rec(7), rec(8)]).expect("serializes");
    let second = serialize_batch(&[rec(7), rec(8)]).expect("serializes");
    assert_eq!(first, second, "re-export must be byte-identical");
}

// A SIEM maps this to a fixed schema. So an absent optional field must
// still appear as an explicit `null`, not vanish from the object.
#[test]
fn absent_optional_fields_serialize_as_explicit_null() {
    let body = serialize_batch(&[rec(1)]).expect("serializes");
    let line = String::from_utf8(body).expect("utf8");
    let parsed: serde_json::Value =
        serde_json::from_str(line.trim_end_matches('\n')).expect("json");
    for field in ["request_id", "idempotency_key", "error_summary"] {
        assert!(
            parsed.get(field).is_some_and(serde_json::Value::is_null),
            "{field} must serialize as an explicit null, not be omitted"
        );
    }
    // Tamper-evidence identity fields (AC4) are always present.
    assert_eq!(parsed["shard"], serde_json::json!(3));
    assert_eq!(parsed["seq"], serde_json::json!(1));
}

#[test]
fn the_direct_worker_config_keeps_the_chain_key() {
    struct Nowhere;
    impl AuditSink for Nowhere {
        fn deliver<'a>(&'a self, _batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
            Box::pin(async { SinkAttempt::success(200) })
        }
    }
    let config = AuditExportBuilderConfig {
        sink: Some(std::sync::Arc::new(Nowhere)),
        secret: Some(CallbackSecret::new(b"s".to_vec())),
        chain_key: Some(CallbackSecret::new(vec![1_u8; 32])),
        ..AuditExportBuilderConfig::default()
    };
    let runtime = direct_worker_runtime_config(&config).expect("a sink is set");
    assert_eq!(
        runtime
            .chain_key
            .as_ref()
            .map(|key| key.secret().as_bytes()),
        Some(&[1_u8; 32][..])
    );
    assert!(direct_worker_runtime_config(&AuditExportBuilderConfig::default()).is_none());
}

#[test]
fn a_short_chain_key_never_reaches_the_runtime_config() {
    let with = |key: Option<Vec<u8>>| AuditExportBuilderConfig {
        chain_key: key.map(CallbackSecret::new),
        ..AuditExportBuilderConfig::default()
    };
    assert!(runtime_chain_key(&with(Some(vec![1_u8; 31]))).is_none());
    assert!(runtime_chain_key(&with(Some(Vec::new()))).is_none());
    assert!(runtime_chain_key(&with(None)).is_none());
    assert!(runtime_chain_key(&with(Some(vec![1_u8; 32]))).is_some());
}

#[test]
fn the_runtime_chain_key_accepts_the_configured_accept_keys() {
    let checkpoint = crate::audit_chain::ChainCheckpoint {
        start_seq: 1,
        head_seq: 1,
        head: crate::audit_chain::GENESIS,
        newest_at: Timestamp::UNIX_EPOCH,
    };
    let old = CallbackSecret::new(vec![2_u8; 32]);
    let short = CallbackSecret::new(vec![3_u8; 31]);
    let config = AuditExportBuilderConfig {
        chain_key: Some(CallbackSecret::new(vec![1_u8; 32])),
        chain_accept_keys: vec![old.clone(), short.clone()],
        ..AuditExportBuilderConfig::default()
    };
    let key = runtime_chain_key(&config).expect("an active key");
    assert_eq!(key.secret().as_bytes(), &[1_u8; 32][..]);
    assert!(key.accepts(&checkpoint, 0, &checkpoint.mac(&old, 0)));
    assert!(!key.accepts(&checkpoint, 0, &checkpoint.mac(&short, 0)));
    let mut unrelated = config;
    unrelated.chain_accept_keys.clear();
    let key = runtime_chain_key(&unrelated).expect("an active key");
    assert!(!key.accepts(&checkpoint, 0, &checkpoint.mac(&old, 0)));
}

#[test]
fn a_record_without_a_chain_hash_omits_the_field() {
    let body = serialize_batch(&[rec(1)]).expect("serializes");
    let line = String::from_utf8(body).expect("utf8");
    assert!(!line.contains("chain_hash"), "{line}");
}

#[test]
fn a_chained_record_carries_its_chain_hash_last() {
    let mut record = rec(1);
    record.chain_hash = Some("ab".repeat(32));
    let body = serialize_batch(&[record]).expect("serializes");
    let line = String::from_utf8(body).expect("utf8");
    let expected = format!(",\"chain_hash\":\"{}\"}}\n", "ab".repeat(32));
    assert!(line.ends_with(&expected), "{line}");
}

// ── Signing (the #605 X-Harvest-Signature scheme, reused verbatim) ───────

#[test]
fn export_headers_sign_the_exact_body_with_the_605_scheme() {
    let secret = CallbackSecret::new(b"topsecret".to_vec());
    let body = serialize_batch(&[rec(1), rec(2)]).expect("serializes");
    let now = Timestamp::from_second(1_800_000_000).expect("valid ts");
    let headers = export_headers(&secret, &body, 3, 1, 2, now);

    let signature = headers
        .iter()
        .find(|(name, _)| *name == SIGNATURE_HEADER)
        .map(|(_, v)| v.clone())
        .expect("signature header present");
    assert_eq!(
        signature,
        crate::completion_callback::sign(&secret, &body),
        "must be the same HMAC scheme as issue #605, over the exact POSTed bytes"
    );
    assert!(signature.starts_with("sha256="));
}

#[test]
fn export_headers_carry_the_shard_and_sequence_range() {
    let secret = CallbackSecret::new(Vec::new());
    let now = Timestamp::from_second(1_800_000_000).expect("valid ts");
    let headers = export_headers(&secret, b"body", 3, 10, 42, now);
    let get = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| *n == name)
            .map_or_else(|| panic!("{name} present"), |(_, value)| value.clone())
    };
    assert_eq!(get(SHARD_HEADER), "3");
    assert_eq!(get(FIRST_SEQ_HEADER), "10");
    assert_eq!(get(LAST_SEQ_HEADER), "42");
    assert_eq!(get(TIMESTAMP_HEADER), crate::time::rfc3339(now));
}

// ── Sink attempt classification ─────────────────────────────────────────

#[test]
fn sink_attempt_is_success_only_for_2xx() {
    assert!(SinkAttempt::success(200).is_success());
    assert!(SinkAttempt::success(204).is_success());
    assert!(SinkAttempt::success(299).is_success());
    assert!(!SinkAttempt::success(199).is_success());
    assert!(!SinkAttempt::success(302).is_success());
    assert!(!SinkAttempt::success(500).is_success());
    assert!(!SinkAttempt::transport_error("refused".to_string()).is_success());
}

// ── The core AC2 invariant: never advance past a failure ────────────────

#[test]
fn a_2xx_advances_the_cursor_through_the_delivered_batch() {
    let now = Timestamp::now();
    let outcome = classify_export_outcome(
        &SinkAttempt::success(202),
        42,
        3,
        &ExportBackoff::default(),
        now,
    );
    assert_eq!(
        outcome,
        ExportOutcome::Advance {
            through_seq: 42,
            status: 202
        }
    );
}

#[test]
fn a_failure_never_advances_the_cursor() {
    let now = Timestamp::now();
    for attempt in [
        SinkAttempt::success(500),
        SinkAttempt::success(404),
        SinkAttempt::success(301),
        SinkAttempt::transport_error("timeout".to_string()),
    ] {
        let outcome = classify_export_outcome(&attempt, 42, 0, &ExportBackoff::default(), now);
        assert!(
            matches!(outcome, ExportOutcome::Backoff { .. }),
            "a failed delivery must hold the cursor, never advance it: {attempt:?}"
        );
    }
}

// There is no dead-letter arm. Unlike a completion callback (#605), an
// audit record may never be dropped after N attempts, because the export
// is the compliance artifact. Retry forever, capped.
#[test]
fn repeated_failures_keep_backing_off_and_never_give_up() {
    let now = Timestamp::now();
    let backoff = ExportBackoff::default();
    for failures in [1_i32, 5, 50, 5_000, i32::MAX] {
        let outcome =
            classify_export_outcome(&SinkAttempt::success(503), 7, failures, &backoff, now);
        match outcome {
            ExportOutcome::Backoff {
                next_attempt_at,
                consecutive_failures,
                ..
            } => {
                assert!(next_attempt_at >= now, "backoff is always in the future");
                assert!(
                    next_attempt_at
                        <= now + jiff::SignedDuration::try_from(backoff.max_interval).unwrap(),
                    "backoff is capped at max_interval even after {failures} failures"
                );
                assert_eq!(
                    consecutive_failures,
                    failures.saturating_add(1),
                    "the failure counter increments (saturating at i32::MAX)"
                );
            }
            ExportOutcome::Advance { .. } => {
                panic!("a 503 must never advance the cursor")
            }
        }
    }
}

#[test]
fn backoff_grows_exponentially_before_the_cap() {
    let now = Timestamp::from_second(1_800_000_000).expect("valid ts");
    let backoff = ExportBackoff {
        initial_interval: Duration::from_secs(1),
        backoff_coefficient: 2.0,
        max_interval: Duration::from_secs(60),
    };
    let delay_after = |failures: i32| match classify_export_outcome(
        &SinkAttempt::success(500),
        1,
        failures,
        &backoff,
        now,
    ) {
        ExportOutcome::Backoff {
            next_attempt_at, ..
        } => (next_attempt_at - now).as_secs(),
        ExportOutcome::Advance { .. } => panic!("not a success"),
    };
    assert_eq!(delay_after(0), 1, "first failure waits initial_interval");
    assert_eq!(delay_after(1), 2);
    assert_eq!(delay_after(2), 4);
    assert_eq!(delay_after(3), 8);
    assert_eq!(delay_after(30), 60, "capped at max_interval");
}

#[test]
fn a_transport_error_is_recorded_as_the_last_error() {
    let now = Timestamp::now();
    let outcome = classify_export_outcome(
        &SinkAttempt::transport_error("connection refused".to_string()),
        9,
        0,
        &ExportBackoff::default(),
        now,
    );
    match outcome {
        ExportOutcome::Backoff {
            last_status,
            last_error,
            ..
        } => {
            assert_eq!(last_status, None);
            assert_eq!(last_error.as_deref(), Some("connection refused"));
        }
        ExportOutcome::Advance { .. } => panic!("transport error is never a success"),
    }
}

// ── Redrive: a rewind may only ever move the cursor backwards ───────────

#[test]
fn rewind_moves_the_cursor_backwards() {
    assert_eq!(
        resolve_rewind(100, 40),
        RewindOutcome::Rewound { from: 100, to: 40 }
    );
    assert_eq!(
        resolve_rewind(100, 0),
        RewindOutcome::Rewound { from: 100, to: 0 },
        "rewinding to 0 re-exports every retained record"
    );
}

// The dangerous direction: moving a cursor FORWARD would skip records that
// were never delivered, silently creating exactly the gap this feature
// exists to make impossible. It must be refused, not clamped-and-applied.
#[test]
fn rewind_refuses_to_move_the_cursor_forward() {
    assert_eq!(
        resolve_rewind(100, 101),
        RewindOutcome::NoOp {
            cursor: 100,
            requested: 101
        }
    );
    assert_eq!(
        resolve_rewind(100, i64::MAX),
        RewindOutcome::NoOp {
            cursor: 100,
            requested: i64::MAX
        }
    );
}

#[test]
fn rewind_to_the_current_position_is_a_noop() {
    assert_eq!(
        resolve_rewind(100, 100),
        RewindOutcome::NoOp {
            cursor: 100,
            requested: 100
        }
    );
}

#[test]
fn rewind_clamps_a_negative_request_to_zero() {
    assert_eq!(
        resolve_rewind(100, -5),
        RewindOutcome::Rewound { from: 100, to: 0 },
        "a negative position is meaningless; clamp to the beginning rather \
         than writing a negative cursor the CHECK constraint would reject"
    );
}

// ── Delivery state (pure; four branches, all reachable) ─────────────────

#[test]
fn delivery_state_reports_every_branch() {
    let now = Timestamp::from_second(1_800_000_000).expect("valid ts");
    let future = now + jiff::SignedDuration::from_secs(30);
    let past = now - jiff::SignedDuration::from_secs(30);

    assert_eq!(
        delivery_state(Some(future), 0, past, now, None),
        "DELIVERING",
        "a live lease means a batch is in flight right now"
    );
    assert_eq!(
        delivery_state(Some(future), 4, future, now, None),
        "DELIVERING",
        "a live lease outranks a pending backoff"
    );
    assert_eq!(
        delivery_state(Some(past), 3, future, now, None),
        "BACKOFF",
        "an expired lease with failures and a future retry is backing off"
    );
    assert_eq!(
        delivery_state(None, 3, past, now, None),
        "RETRYING",
        "failures with the retry deadline already passed is a due retry, \
         not a healthy idle"
    );
    assert_eq!(delivery_state(None, 0, past, now, None), "IDLE");

    // Retirement overrides every other reading of the row. Those columns
    // are a frozen snapshot. BACKOFF or RETRYING from them would report
    // records as pending that nothing owes and retention may purge.
    for (lease, failures, attempt) in [
        (Some(future), 0, past),
        (Some(past), 3, future),
        (None, 3, past),
        (None, 0, past),
    ] {
        assert_eq!(
            delivery_state(lease, failures, attempt, now, Some(past)),
            "RETIRED",
            "a retired cursor must never report a live delivery state"
        );
    }
    assert_eq!(
        delivery_state(Some(now), 0, past, now, None),
        "IDLE",
        "a lease expiring exactly now is expired, not live"
    );
}

// ── Batch-size and lease clamping ───────────────────────────────────────

#[test]
fn batch_size_is_clamped_into_the_supported_range() {
    let with = |size| {
        AuditExportBuilderConfig {
            batch_size: size,
            ..AuditExportBuilderConfig::default()
        }
        .effective_batch_size()
    };

    assert_eq!(with(0), 1, "a zero batch would never make progress");
    assert_eq!(with(-7), 1);
    assert_eq!(with(i64::MIN), 1);
    assert_eq!(with(1), 1);
    assert_eq!(with(250), 250);
    assert_eq!(with(MAX_EXPORT_BATCH_SIZE), MAX_EXPORT_BATCH_SIZE);
    assert_eq!(
        with(MAX_EXPORT_BATCH_SIZE + 1),
        MAX_EXPORT_BATCH_SIZE,
        "a batch is buffered in memory and POSTed as one body; the ceiling \
         is what stops a misconfiguration serializing a whole retention \
         window into one request"
    );
    assert_eq!(with(i64::MAX), MAX_EXPORT_BATCH_SIZE);
    assert_eq!(
        AuditExportBuilderConfig::default().effective_batch_size(),
        DEFAULT_EXPORT_BATCH_SIZE
    );
}

#[test]
fn the_lease_is_floored_at_one_second() {
    let with = |lease| {
        AuditExportBuilderConfig {
            lease,
            ..AuditExportBuilderConfig::default()
        }
        .effective_lease()
    };

    assert_eq!(
        with(std::time::Duration::ZERO),
        std::time::Duration::from_secs(1),
        "a zero lease also becomes a zero sink timeout, so every batch \
         would fail before it was sent"
    );
    assert_eq!(
        with(std::time::Duration::from_millis(1)),
        std::time::Duration::from_secs(1)
    );
    assert_eq!(
        with(std::time::Duration::from_secs(120)),
        std::time::Duration::from_secs(120)
    );
    assert_eq!(
        AuditExportBuilderConfig::default().effective_lease(),
        DEFAULT_EXPORT_LEASE
    );
}

// ── `split_reserve` shrinks both post-delivery bounds together ───────────
//
// PR #1520: a capped reserve must not let the checkout alone consume it,
// leaving the acknowledgement no margin.

#[test]
#[cfg(feature = "db")]
fn split_reserve_returns_the_fixed_bounds_at_the_uncapped_reserve() {
    let (checkout, ack) = split_reserve(SHARD_ACQUIRE_BOUND + ACK_QUERY_BOUND);
    assert_eq!(checkout, SHARD_ACQUIRE_BOUND);
    assert_eq!(ack, ACK_QUERY_BOUND);
}

#[test]
#[cfg(feature = "db")]
fn split_reserve_shrinks_both_bounds_proportionally() {
    let reserve = std::time::Duration::from_secs(1);
    let (checkout, ack) = split_reserve(reserve);

    assert_eq!(
        checkout + ack,
        reserve,
        "the split must account for every reserved nanosecond"
    );
    assert_eq!(checkout, std::time::Duration::from_nanos(714_285_714));
    assert_eq!(ack, std::time::Duration::from_nanos(285_714_286));
    assert!(
        checkout > ack,
        "the 5:2 ratio between SHARD_ACQUIRE_BOUND and ACK_QUERY_BOUND must survive the \
         split, or a request storm during the reacquire could still starve the query"
    );
}

#[test]
#[cfg(feature = "db")]
fn split_reserve_of_zero_is_zero() {
    assert_eq!(
        split_reserve(std::time::Duration::ZERO),
        (std::time::Duration::ZERO, std::time::Duration::ZERO)
    );
}

// ── The liveness budget sums every stage of a tick, not just the max ────

#[test]
#[cfg(feature = "db")]
fn liveness_interval_is_the_bare_poll_interval_when_unconfigured() {
    let interval = Duration::from_secs(30);
    assert_eq!(audit_export_liveness_interval(interval, None), interval);
}

#[test]
#[cfg(feature = "db")]
fn liveness_interval_sums_sleep_checkout_and_lease() {
    struct UnusedSink;
    impl AuditSink for UnusedSink {
        fn deliver<'a>(&'a self, _batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
            unreachable!("this test never delivers a batch")
        }
    }

    let interval = Duration::from_secs(60);
    let lease = Duration::from_secs(60);
    let config = AuditExportRuntimeConfig {
        sink: std::sync::Arc::new(UnusedSink),
        secret: CallbackSecret::new(Vec::new()),
        batch_size: 100,
        backoff: ExportBackoff::default(),
        lease,
        chain_key: None,
    };

    let budget = audit_export_liveness_interval(interval, Some(&config));

    assert_eq!(
        budget,
        interval + SHARD_ACQUIRE_BOUND + lease,
        "a poll interval close to the lease must not collapse to just their max: the \
         sleep, the initial checkout, and the lease-bounded cycle are three sequential \
         stages of one tick, so their worst cases add"
    );
}

// ── The HMAC secret is a required control for the webhook path ──────────

#[test]
fn a_webhook_without_a_secret_is_reported_as_misconfigured() {
    let webhook_only = AuditExportBuilderConfig {
        webhook_url: Some("https://siem.example.com/audit".to_string()),
        ..AuditExportBuilderConfig::default()
    };
    assert!(
        webhook_only.webhook_is_missing_a_secret(),
        "HMAC-SHA256 accepts an empty key and emits a well-formed signature \
         anyone can recompute, so an unconfigured secret is worse than no \
         signature at all -- it must fail the build, not warn"
    );

    let with_secret = AuditExportBuilderConfig {
        secret: Some(CallbackSecret::new(b"k".to_vec())),
        ..webhook_only.clone()
    };
    assert!(!with_secret.webhook_is_missing_a_secret());

    // An embedder-supplied sink may authenticate some other way (IAM,
    // mTLS, a local file), so a missing HMAC key there is legitimate.
    let custom_sink = AuditExportBuilderConfig {
        sink: Some(std::sync::Arc::new(NoopSink)),
        ..webhook_only
    };
    assert!(!custom_sink.webhook_is_missing_a_secret());

    assert!(
        !AuditExportBuilderConfig::default().webhook_is_missing_a_secret(),
        "an unconfigured feature is not a misconfiguration"
    );
}

#[test]
fn the_builder_config_debug_never_prints_the_secret() {
    let config = AuditExportBuilderConfig {
        secret: Some(CallbackSecret::new(b"SUPERSECRET".to_vec())),
        webhook_url: Some("https://siem.example.com/audit".to_string()),
        ..AuditExportBuilderConfig::default()
    };
    let rendered = format!("{config:?}");
    assert!(
        !rendered.contains("SUPERSECRET"),
        "the HMAC key must never reach a log line: {rendered}"
    );
    assert!(rendered.contains("redacted"));
}

// ── Trait shape ─────────────────────────────────────────────────────────

struct NoopSink;

impl AuditSink for NoopSink {
    fn deliver<'a>(&'a self, _batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        Box::pin(async { SinkAttempt::success(200) })
    }
}

/// Delivery is bounded by what REMAINS of the claim's lease, not the full
/// lease (issue #953). A sink that answers inside the full lease but
/// outside the remainder must time out here. The database lease has
/// expired, and another exporter may already have reclaimed the shard and
/// bumped the epoch. An acknowledgement from this attempt would be
/// refused. At near-lease latency the cursor would never advance.
#[cfg(feature = "db")]
#[tokio::test]
async fn delivery_is_bounded_by_the_remaining_lease_not_the_whole_one() {
    struct SlowSink;
    impl AuditSink for SlowSink {
        fn deliver<'a>(&'a self, _batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
            Box::pin(async {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                SinkAttempt::success(200)
            })
        }
    }

    let config = AuditExportRuntimeConfig {
        sink: std::sync::Arc::new(SlowSink),
        secret: CallbackSecret::new(b"k".to_vec()),
        batch_size: 10,
        backoff: ExportBackoff::default(),
        // A generous lease: bounding by THIS would let the 300ms sink win.
        lease: std::time::Duration::from_secs(60),
        chain_key: None,
    };
    let batch = AuditBatch {
        shard: 0,
        first_seq: 1,
        last_seq: 1,
        body: b"{}",
        headers: &[],
        records: &[],
    };

    // Most of the lease is already spent: only 50ms remain.
    let nearly_expired = Timestamp::now() + jiff::SignedDuration::from_millis(50);
    let attempt = deliver_within_lease(&config, &batch, nearly_expired).await;
    assert!(
        attempt.status.is_none(),
        "a sink answering after the lease remainder must be a transport \
         failure, not a success: the claim is gone by then"
    );

    // Ample remainder: the same sink succeeds.
    let fresh = Timestamp::now() + jiff::SignedDuration::from_secs(5);
    let attempt = deliver_within_lease(&config, &batch, fresh).await;
    assert_eq!(attempt.status, Some(200));

    // An already-elapsed lease is an immediate timeout, never a skip.
    let past = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    let attempt = deliver_within_lease(&config, &batch, past).await;
    assert!(attempt.status.is_none());
}

/// A SIEM ingest URL routinely carries its credential in the path or query,
/// so `Debug` must not echo it (issue #953). The
/// hand-written impl already redacted the HMAC key; the URL is a secret in
/// the same way.
#[test]
fn debug_never_prints_a_webhook_urls_path_or_query() {
    let config = AuditExportBuilderConfig {
        webhook_url: Some(
            "https://http-inputs.example.splunkcloud.com/services/collector/\
             B5A79AAD-D822-46CC-80D1-819F80D7BFB0?index=audit"
                .to_string(),
        ),
        secret: Some(CallbackSecret::new(b"hmac".to_vec())),
        ..AuditExportBuilderConfig::default()
    };

    let rendered = format!("{config:?}");
    assert!(
        !rendered.contains("B5A79AAD"),
        "the collector token must never reach a log line: {rendered}"
    );
    assert!(
        !rendered.contains("index=audit"),
        "nor the query string, which can carry one too: {rendered}"
    );
    assert!(
        rendered.contains("https://http-inputs.example.splunkcloud.com/<redacted>"),
        "the origin is the useful, non-secret part and should survive: {rendered}"
    );
    assert!(
        !rendered.contains("hmac"),
        "and the HMAC key stays redacted: {rendered}"
    );
}

#[test]
fn redact_webhook_url_strips_userinfo_and_refuses_to_echo_junk() {
    // Userinfo is itself a credential.
    assert_eq!(
        redact_webhook_url("https://user:s3cret@siem.example.com/ingest?k=v"),
        "https://siem.example.com/<redacted>"
    );
    // A bare origin still renders.
    assert_eq!(
        redact_webhook_url("https://siem.example.com"),
        "https://siem.example.com/<redacted>"
    );
    // Anything unparseable is NOT echoed back on the assumption it is safe.
    for junk in ["not-a-url", "https://", ""] {
        let rendered = redact_webhook_url(junk);
        assert_eq!(rendered, "<unparseable webhook url redacted>");
    }
}

#[test]
fn redact_webhook_url_stops_the_authority_at_a_backslash() {
    // Issue #1274: `url::Url::parse` treats a backslash as a path
    // separator for `https`/`http`, the same as a forward slash.
    // `redact_webhook_url` split only on `/`, `?`, and `#`, so a
    // backslash-delimited secret rode along as part of the authority.
    assert_eq!(
        redact_webhook_url("https://evil.com\\bearer-secret"),
        "https://evil.com/<redacted>"
    );
}

#[test]
fn redact_webhook_url_withholds_a_malformed_authority() {
    // Issue #1274: `user:s3cr3t` with no `@` is `host:port`, not
    // userinfo. `s3cr3t` is not a valid port, so `url::Url::parse`
    // rejects the whole string. A naive split on `/` still finds an
    // "authority" here and renders the secret through it.
    assert_eq!(
        redact_webhook_url("https://user:s3cr3t/api"),
        "<unparseable webhook url redacted>"
    );
}

#[test]
fn redact_webhook_url_keeps_a_non_default_port() {
    // Issue #1274: a port is part of the origin, not the credential.
    // Two targets on the same host at different ports are different
    // endpoints. Dropping the port made them indistinguishable in a
    // startup error or a runtime log line.
    assert_eq!(
        redact_webhook_url("https://siem.example.com:8443/token"),
        "https://siem.example.com:8443/<redacted>"
    );
    // The default port for the scheme adds no information; omit it,
    // matching the pre-existing behavior for a bare origin.
    assert_eq!(
        redact_webhook_url("https://siem.example.com:443/token"),
        "https://siem.example.com/<redacted>"
    );
}

/// A delivery whose sink was swapped mid-flight must not advance the
/// cursor. The records went to the OLD destination. Marking them
/// delivered would leave the newly configured SIEM without them (issue
/// #953).
///
/// Fully deterministic: the decision is a pure function of its arguments.
/// So this touches no process-wide state. It cannot race the 33 other
/// tests in this binary that write `GLOBAL_AUDIT_EXPORT_CONFIG`.
#[cfg(feature = "db")]
#[test]
fn a_sink_swapped_mid_flight_holds_the_cursor() {
    fn config(batch_size: i64) -> std::sync::Arc<AuditExportRuntimeConfig> {
        std::sync::Arc::new(AuditExportRuntimeConfig {
            sink: std::sync::Arc::new(NoopSink),
            secret: CallbackSecret::new(b"k".to_vec()),
            batch_size,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(30),
            chain_key: None,
        })
    }

    let delivered_with = config(10);

    // Same Arc still installed: the outcome is untouched.
    let kept = fence_against_sink_swap(
        SinkAttempt::success(200),
        &delivered_with,
        Some(&delivered_with),
    );
    assert_eq!(
        kept.status,
        Some(200),
        "an unchanged sink must leave the outcome alone"
    );

    // A different runtime's sink is now installed: the 2xx must not count.
    let replacement = config(99);
    let fenced = fence_against_sink_swap(
        SinkAttempt::success(200),
        &delivered_with,
        Some(&replacement),
    );
    assert!(
        fenced.status.is_none(),
        "a 2xx from the sink that was replaced mid-flight must be held, or \
         the cursor advances past records the new SIEM never received"
    );

    // An equal-but-distinct config is still a different sink: identity,
    // not value, is what decides where the bytes actually went.
    let twin = config(10);
    let fenced = fence_against_sink_swap(SinkAttempt::success(200), &delivered_with, Some(&twin));
    assert!(fenced.status.is_none());

    // Export switched off mid-flight counts as swapped too.
    let fenced = fence_against_sink_swap(SinkAttempt::success(200), &delivered_with, None);
    assert!(fenced.status.is_none());
}

#[test]
fn an_explicitly_empty_webhook_secret_is_missing() {
    // The realistic path: `audit_export_secret(std::env::var("SIEM_HMAC")
    // .unwrap_or_default())` with the variable unset. An `is_none()` check
    // waves this through and the build ships a signature anyone can
    // recompute -- the exact outcome the check exists to prevent.
    let mut config = AuditExportBuilderConfig {
        webhook_url: Some("https://siem.example.com/ingest".to_string()),
        secret: Some(CallbackSecret::new(Vec::new())),
        ..AuditExportBuilderConfig::default()
    };
    assert!(
        config.webhook_is_missing_a_secret(),
        "an empty secret must fail closed exactly like an absent one"
    );

    config.secret = Some(CallbackSecret::new(b"real".to_vec()));
    assert!(!config.webhook_is_missing_a_secret());

    // Still scoped to the webhook path: an embedder sink may authenticate
    // however it likes, so an empty secret there is only a warning.
    config.secret = Some(CallbackSecret::new(Vec::new()));
    config.sink = Some(std::sync::Arc::new(NoopSink));
    assert!(!config.webhook_is_missing_a_secret());
}

#[test]
fn audit_sink_is_object_safe_and_send_sync() {
    fn assert_bounds<T: AuditSink>() {}
    assert_bounds::<NoopSink>();
    let boxed: Box<dyn AuditSink> = Box::new(NoopSink);
    let _arc: std::sync::Arc<dyn AuditSink> = std::sync::Arc::from(boxed);
}

// ── Disabled-after-enabled signal (issue #1506) ─────────────────────────
//
// These tests use a private slot and flag. Builder tests in this binary
// write the process-wide statics at the same time.

#[cfg(feature = "db")]
#[derive(Default)]
struct ObservedLog(std::sync::Mutex<Vec<(u16, bool)>>);

#[cfg(feature = "db")]
impl crate::telemetry::MetricsRecorder for ObservedLog {
    fn record_audit_export_observed(&self, shard: u16, observed: bool) {
        self.0.lock().expect("log lock").push((shard, observed));
    }
}

#[cfg(feature = "db")]
fn live_config() -> std::sync::Arc<AuditExportRuntimeConfig> {
    std::sync::Arc::new(AuditExportRuntimeConfig {
        sink: std::sync::Arc::new(NoopSink),
        secret: CallbackSecret::new(b"k".to_vec()),
        batch_size: 10,
        backoff: ExportBackoff::default(),
        lease: Duration::from_secs(30),
        chain_key: None,
    })
}

/// A private config slot and flag.
#[cfg(feature = "db")]
#[derive(Default)]
struct Edge {
    slot: Option<std::sync::Arc<AuditExportRuntimeConfig>>,
    disabled: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "db")]
impl Edge {
    fn set(&mut self, live: bool) {
        apply_config_edge(&mut self.slot, &self.disabled, live.then(live_config));
    }

    fn report(&self, shard: u16, log: &ObservedLog) {
        report_if_disabled(
            self.disabled.load(std::sync::atomic::Ordering::Relaxed),
            log,
            shard,
        );
    }

    fn observed(&self) -> Vec<(u16, bool)> {
        let log = ObservedLog::default();
        self.report(3, &log);
        log.0.lock().expect("log lock").clone()
    }
}

#[cfg(feature = "db")]
#[test]
fn disabling_a_live_export_marks_the_shard_unobserved() {
    let mut edge = Edge::default();
    edge.set(true);
    edge.set(false);
    assert_eq!(edge.observed(), vec![(3, false)]);
}

#[cfg(feature = "db")]
#[test]
fn a_never_configured_process_reports_nothing() {
    let mut edge = Edge::default();
    edge.set(false);
    assert_eq!(edge.observed(), [] as [(u16, bool); 0]);
}

#[cfg(feature = "db")]
#[test]
fn reenabling_export_clears_the_signal() {
    let mut edge = Edge::default();
    for live in [true, false, true] {
        edge.set(live);
    }
    assert_eq!(edge.observed(), [] as [(u16, bool); 0]);
}

#[cfg(feature = "db")]
#[test]
fn clearing_twice_keeps_the_signal() {
    let mut edge = Edge::default();
    for live in [true, false, false] {
        edge.set(live);
    }
    assert_eq!(edge.observed(), vec![(3, false)]);
}

#[cfg(feature = "db")]
#[test]
fn the_signal_repeats_on_every_tick() {
    let mut edge = Edge::default();
    edge.set(true);
    edge.set(false);
    let log = ObservedLog::default();
    edge.report(1, &log);
    edge.report(2, &log);
    assert_eq!(
        *log.0.lock().expect("log lock"),
        vec![(1, false), (2, false)]
    );
}

#[cfg(feature = "db")]
#[test]
fn disabled_ticks_report_assigned_shards_or_the_default() {
    use crate::types::ShardId;
    let assigned = [ShardId::new(4), ShardId::new(7)];
    assert_eq!(disabled_tick_shards(Some(0), &assigned), vec![4, 7]);
    assert_eq!(disabled_tick_shards(Some(2), &[]), vec![2]);
    assert_eq!(disabled_tick_shards(None, &assigned), vec![0]);
}

/// Issue #1667: only a confirmed valid index opens the build gate. A lost
/// lock race keeps the retry wait. A refused build waits far longer.
#[cfg(feature = "db")]
#[test]
fn the_index_build_gate_opens_only_on_a_ready_index() {
    let key: BuildKey = (
        9_001,
        dsn_fingerprint("postgres://gate-test/lock-busy"),
        "public".to_owned(),
    );
    assert!(index_build_due(&key), "a fresh key is due");
    assert!(!index_build_due(&key), "an in-flight build is not due");

    index_build_finished(&key, BuildEnd::Retry);
    assert!(
        !index_build_due(&key),
        "a lost lock race keeps the gate closed"
    );

    index_build_finished(&key, BuildEnd::Ready);
    assert!(index_build_due(&key), "a valid index opens the gate");

    index_build_finished(&key, BuildEnd::Refused);
    let not_before = INDEX_BUILD_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
        .copied()
        .expect("a refused build leaves a gate entry");
    let remaining = not_before.saturating_duration_since(std::time::Instant::now());
    assert!(
        remaining > INDEX_BUILD_RETRY,
        "a refused build waits longer than an ordinary retry: {remaining:?}"
    );
    index_build_finished(&key, BuildEnd::Ready);
}

/// Issue #1667: the notice gate is per database. Two databases can share a
/// shard number inside one process. One must not hide the other's notice.
#[cfg(feature = "db")]
#[test]
fn the_index_notice_gate_is_per_database() {
    let first: NoticeKey = (9_002, "notice-test-db-a".to_owned());
    let second: NoticeKey = (9_002, "notice-test-db-b".to_owned());
    assert!(index_notice_due(&first), "a fresh key is due");
    assert!(
        !index_notice_due(&first),
        "a repeat inside the interval waits"
    );
    assert!(
        index_notice_due(&second),
        "another database with the same shard number is due"
    );
}

/// Issue #1667: a host that accepts the socket but never answers must not
/// hold the build task. The connect timeout turns the stall into an error.
#[cfg(feature = "db")]
#[tokio::test]
async fn a_stalled_connect_ends_the_build_attempt() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let _holder = tokio::spawn(async move {
        let Ok((_socket, _)) = listener.accept().await else {
            return;
        };
        // Hold the socket open and never answer.
        std::future::pending::<()>().await;
    });
    let dsn = format!("postgres://postgres@127.0.0.1:{port}/postgres");
    let started = std::time::Instant::now();
    let result = build_unexported_index_on_dedicated_connection(
        &dsn,
        "public",
        std::time::Duration::from_millis(200),
    )
    .await;
    assert!(result.is_err(), "a stalled connect must be an error");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

/// Issue #1667: the operator statements name the schema the builder
/// resolved. A migration role with another default path then acts on the
/// right table. `CREATE INDEX` takes an unqualified index name.
#[test]
fn the_operator_statements_name_the_resolved_schema() {
    let build = unexported_index_ddl_in("tenant");
    assert!(build.contains("ON tenant.harvest_audit_log"), "{build}");
    assert!(build.contains("CONCURRENTLY"), "{build}");
    let cleanup = unexported_index_drop_ddl_in("tenant");
    assert!(
        cleanup.contains("tenant.harvest_audit_log_unexported_idx"),
        "{cleanup}"
    );
}

/// Issue #1667: two tenant schemas in one database share a shard number
/// and a database identity. The schema must tell their notices apart.
#[cfg(feature = "db")]
#[test]
fn the_notice_key_names_the_schema() {
    let first = notice_key(0, "db@host:5432", "tenant_a");
    let second = notice_key(0, "db@host:5432", "tenant_b");
    assert_ne!(first, second);
    assert_eq!(first, notice_key(0, "db@host:5432", "tenant_a"));
}

/// Issue #1667: a task that is still alive keeps its gate closed. A task
/// can stall after it connects, so the retry wait must not reopen the gate
/// while the task runs. Only the end of the task sets the next wait.
#[cfg(feature = "db")]
#[test]
fn an_in_flight_build_keeps_the_gate_closed_past_the_retry_wait() {
    let key: BuildKey = (
        9_003,
        dsn_fingerprint("postgres://gate-test/in-flight"),
        "public".to_owned(),
    );
    assert!(index_build_due(&key));
    let not_before = INDEX_BUILD_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&key)
        .copied()
        .expect("an in-flight build leaves a gate entry");
    let remaining = not_before.saturating_duration_since(std::time::Instant::now());
    assert!(
        remaining > INDEX_BUILD_REFUSED_RETRY,
        "an in-flight build must outlast every retry wait: {remaining:?}"
    );
    index_build_finished(&key, BuildEnd::Ready);
}

/// Issue #1667: two tenant schemas can share a shard number and a build
/// URL. A refused build in one must not close the gate of the other.
#[cfg(feature = "db")]
#[test]
fn the_build_gate_is_per_schema() {
    let dsn = dsn_fingerprint("postgres://gate-test/schemas");
    let first: BuildKey = (9_004, dsn, "tenant_a".to_owned());
    let second: BuildKey = (9_004, dsn, "tenant_b".to_owned());
    assert!(index_build_due(&first));
    index_build_finished(&first, BuildEnd::Refused);
    assert!(!index_build_due(&first), "the refused schema waits");
    assert!(index_build_due(&second), "the other schema is not blocked");
    index_build_finished(&first, BuildEnd::Ready);
    index_build_finished(&second, BuildEnd::Ready);
}

/// Issue #1667: Unix-socket connections report no address and no port. Two
/// clusters with the same database name must still differ, so the start
/// time of the postmaster is part of the identity.
#[cfg(feature = "db")]
#[test]
fn the_database_identity_tells_unix_socket_clusters_apart() {
    let first = database_identity_of("harvest", "", "", "2026-10-02 08:00:00+00");
    let second = database_identity_of("harvest", "", "", "2026-10-02 08:05:00+00");
    assert_ne!(first, second);
    assert_eq!(
        first,
        database_identity_of("harvest", "", "", "2026-10-02 08:00:00+00")
    );
}

/// Issue #1667: a probe on a stalled connection must not hold shutdown. The
/// race against the cancel token ends it.
#[cfg(feature = "db")]
#[tokio::test]
async fn a_stalled_probe_ends_when_shutdown_is_requested() {
    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let stalled = std::future::pending::<u8>();
    assert_eq!(until_cancelled(&cancel, stalled).await, None);
    let live = tokio_util::sync::CancellationToken::new();
    assert_eq!(until_cancelled(&live, async { 7_u8 }).await, Some(7));
}

/// Issue #1667: a dropped build future must not leave the gate closed for
/// the in-flight period. Shutdown can drop it mid-probe. The guard turns
/// the gate into an ordinary retry wait. A disarmed guard changes nothing.
#[cfg(feature = "db")]
#[test]
fn a_dropped_in_flight_guard_leaves_a_retry_wait() {
    let key: BuildKey = (
        9_005,
        dsn_fingerprint("postgres://gate-test/guard"),
        "public".to_owned(),
    );
    let remaining = |key: &BuildKey| {
        INDEX_BUILD_GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .copied()
            .map(|not_before| not_before.saturating_duration_since(std::time::Instant::now()))
    };
    assert!(index_build_due(&key));
    drop(InFlightGuard::new(key.clone()));
    let after_drop = remaining(&key).expect("a dropped guard leaves an entry");
    assert!(after_drop <= INDEX_BUILD_RETRY, "{after_drop:?}");
    assert!(!index_build_due(&key), "the retry wait still holds");
    index_build_finished(&key, BuildEnd::Ready);

    assert!(index_build_due(&key));
    InFlightGuard::new(key.clone()).disarm();
    let after_disarm = remaining(&key).expect("a disarmed guard keeps the entry");
    assert!(after_disarm > INDEX_BUILD_REFUSED_RETRY, "{after_disarm:?}");
    index_build_finished(&key, BuildEnd::Ready);
}

/// Issue #1667: a healthy exporter must not probe the catalogs on every
/// tick. The probe gate admits one probe per interval for each shard, build
/// URL and pool. A second pool with the same shard and URL has its own gate,
/// so two tenants cannot starve each other.
#[cfg(feature = "db")]
#[test]
fn the_index_probe_is_throttled_per_pool() {
    let dsn = dsn_fingerprint("postgres://probe-test/db");
    let key: ProbeKey = (9_006, dsn, 1);
    let other_pool: ProbeKey = (9_006, dsn, 2);
    assert!(index_probe_due(&key), "the first tick probes");
    assert!(
        !index_probe_due(&key),
        "the next tick inside the interval waits"
    );
    assert!(
        index_probe_due(&other_pool),
        "another pool has its own gate"
    );
}

/// Issue #1667: the gates are process-wide statics. A build URL can carry a
/// password, so no key may hold its text. A fingerprint stands in for it.
#[cfg(feature = "db")]
#[test]
fn the_gate_keys_hold_no_dsn_text() {
    let dsn = "postgres://user:s3cret-pass@host/db";
    let fingerprint = dsn_fingerprint(dsn);
    assert_eq!(fingerprint, dsn_fingerprint(dsn), "stable inside a process");
    assert_ne!(
        fingerprint,
        dsn_fingerprint("postgres://user:other@host/db")
    );
    let key: ProbeKey = (1, fingerprint, 0);
    assert!(!format!("{key:?}").contains("s3cret"));
}

/// Issue #1667: a gate entry that has expired means the same as no entry.
/// A long-lived process that churns workers must not keep it. Each new
/// admission evicts the expired entries.
#[cfg(feature = "db")]
#[test]
fn expired_gate_entries_are_evicted() {
    let expired = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(1))
        .expect("an instant one second ago");
    let stale_probe: ProbeKey = (9_008, dsn_fingerprint("postgres://evict/probe"), 1);
    INDEX_PROBE_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(stale_probe, expired);
    assert!(index_probe_due(&(
        9_008,
        dsn_fingerprint("postgres://evict/probe"),
        2
    )));
    assert!(
        !INDEX_PROBE_GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&stale_probe),
        "an expired probe entry must be evicted"
    );

    let stale_build: BuildKey = (
        9_008,
        dsn_fingerprint("postgres://evict/build"),
        "s".to_owned(),
    );
    INDEX_BUILD_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(stale_build.clone(), expired);
    let fresh: BuildKey = (
        9_008,
        dsn_fingerprint("postgres://evict/build"),
        "t".to_owned(),
    );
    assert!(index_build_due(&fresh));
    assert!(
        !INDEX_BUILD_GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&stale_build),
        "an expired build entry must be evicted"
    );
    index_build_finished(&fresh, BuildEnd::Ready);
}

/// Issue #1667: a privilege failure is the one error a retry cannot fix.
#[cfg(feature = "db")]
#[test]
fn a_privilege_error_needs_an_owner() {
    use crate::error::HarvestError;
    for message in [
        "must be owner of table harvest_audit_log",
        "permission denied for table harvest_audit_log",
        "SQLSTATE 42501",
    ] {
        assert!(
            index_build_needs_owner(&HarvestError::Database(message.to_owned())),
            "{message}"
        );
    }
    assert!(!index_build_needs_owner(&HarvestError::Database(
        "canceling statement due to statement timeout".to_owned()
    )));
    assert!(!index_build_needs_owner(&HarvestError::Config(
        "must be owner".to_owned()
    )));
}
