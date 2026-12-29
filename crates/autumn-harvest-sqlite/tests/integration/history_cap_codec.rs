//! The history byte cap under a payload codec that changes the event size.
//!
//! The cap counts the stored bytes of each row, as Postgres counts
//! `pg_column_size` of the stored `event_data`. A codec encodes each payload
//! field before the insert. So the stored row of an event can be much larger
//! or much smaller than its plaintext JSON.
//!
//! Each test uses one of two fixture codecs:
//!
//! - [`PadCodec`] adds a fixed block to each payload. A stored row is then
//!   much larger than its plaintext.
//! - [`RleCodec`] stores each run of equal bytes as one byte and a count. A
//!   stored row of a repeated payload is then much smaller than its plaintext.
//!
//! Each cap sits between the plaintext size and the stored size of the new
//! events. The expanding codec must then reach the cap, and the compressing
//! codec must not reach it. Each test reads the stored size from the file
//! with `SUM(length(CAST(event_json AS BLOB)))`.

// The `#[workflow]` macro reads the input parameter, so an unused one is a
// used underscore binding.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::Arc;

use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::prelude::*;
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionOutcome, ExternalActivityToken, HistoryCapReason, RunState,
    SqliteError, SqliteRuntime, UpdateWithStart,
};
use jiff::Timestamp;
use serde_json::{Value, json};

// ── Codecs ───────────────────────────────────────────────────────────────────

/// The size of the block that [`PadCodec`] adds to each payload.
const PAD: usize = 16 * 1024;

/// An expanding codec. It adds [`PAD`] bytes to each payload.
#[derive(Debug)]
struct PadCodec;

impl PayloadCodec for PadCodec {
    fn codec_id(&self) -> &'static str {
        "pad"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.extend(std::iter::repeat_n(b'#', PAD));
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let len = encoded
            .len()
            .checked_sub(PAD)
            .ok_or_else(|| CodecError("a padded payload is shorter than its pad".into()))?;
        Ok(encoded[..len].to_vec())
    }
}

/// A compressing codec. Each run of one byte becomes the byte and a 4-byte
/// big-endian count.
#[derive(Debug)]
struct RleCodec;

impl PayloadCodec for RleCodec {
    fn codec_id(&self) -> &'static str {
        "rle"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::new();
        let mut rest = raw;
        while let Some(&byte) = rest.first() {
            let run = rest.iter().take_while(|&&b| b == byte).count();
            let count = u32::try_from(run).map_err(|e| CodecError(e.to_string()))?;
            out.push(byte);
            out.extend_from_slice(&count.to_be_bytes());
            rest = &rest[run..];
        }
        Ok(out)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let (runs, rest) = encoded.as_chunks::<5>();
        if !rest.is_empty() {
            return Err(CodecError(
                "a run-length payload is not in 5-byte runs".into(),
            ));
        }
        let mut out = Vec::new();
        for &[byte, a, b, c, d] in runs {
            let count = u32::from_be_bytes([a, b, c, d]);
            out.extend(std::iter::repeat_n(byte, count as usize));
        }
        Ok(out)
    }
}

fn codecs_of(codec: Arc<dyn PayloadCodec>) -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(codec);
    codecs
}

fn pad_codecs() -> PayloadCodecs {
    codecs_of(Arc::new(PadCodec))
}

fn rle_codecs() -> PayloadCodecs {
    codecs_of(Arc::new(RleCodec))
}

/// The two codecs keep their round trip.
#[test]
fn the_fixture_codecs_round_trip() {
    let raw = br#""xxxxxxxxyz""#;
    for codec in [&PadCodec as &dyn PayloadCodec, &RleCodec] {
        let encoded = codec.encode(raw).unwrap();
        assert_eq!(codec.decode(&encoded).unwrap(), raw.to_vec());
    }
    assert!(PadCodec.encode(raw).unwrap().len() > raw.len());
    assert!(RleCodec.encode(&[b'x'; 1024]).unwrap().len() < 16);
}

// ── Workflows ────────────────────────────────────────────────────────────────

/// Registers `echo_ok`, then waits for `go` and completes. The terminal
/// output is small, so only the new events change the stored size.
#[workflow]
async fn sized_wf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.register_update_handler_no_validator(
        "echo_ok",
        |_input: Value| async move { Ok(json!("ok")) },
    );
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Awaits one external activity, then completes.
#[workflow]
async fn sized_bridge(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_external("bridge", json!({}), "camel", 600)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

// ── Helpers ──────────────────────────────────────────────────────────────────

/// The fixed epoch second of the runtime clock.
const T0: i64 = 3_000_000;

const fn now() -> Timestamp {
    Timestamp::constant(T0, 0)
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// A runtime on `path` with `codecs`, a fixed clock and both workflows.
fn runtime(path: &Path, codecs: PayloadCodecs) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs).unwrap();
    rt.set_clock(now);
    rt.register_workflow(&sized_wf_info());
    rt.register_workflow(&sized_bridge_info());
    rt
}

/// The stored bytes of the rows of `exec` at or after `from_seq`.
fn stored_bytes_from(path: &Path, exec: ExecutionId, from_seq: i64) -> u64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    let bytes: i64 = raw
        .query_row(
            "SELECT COALESCE(SUM(length(CAST(event_json AS BLOB))), 0) \
               FROM harvest_events WHERE exec_id = ?1 AND seq >= ?2",
            rusqlite::params![exec.to_string(), from_seq],
            |r| r.get(0),
        )
        .unwrap();
    u64::try_from(bytes).unwrap()
}

/// The stored bytes of every row of `exec`.
fn stored_bytes(path: &Path, exec: ExecutionId) -> u64 {
    stored_bytes_from(path, exec, 0)
}

/// The `seq` that the next row of `exec` takes.
fn next_seq(path: &Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT COALESCE(MAX(seq) + 1, 0) FROM harvest_events WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The stored rows of `exec`.
fn row_count(path: &Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// The stored event types of `exec`, in `seq` order.
fn stored_types(path: &Path, exec: ExecutionId) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare(
            "SELECT json_extract(event_json, '$.type') FROM harvest_events \
              WHERE exec_id = ?1 ORDER BY seq",
        )
        .unwrap();
    stmt.query_map([exec.to_string()], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// The plaintext JSON length of `events`. The old cap check counts this.
fn plaintext(events: &[WorkflowEvent]) -> u64 {
    events
        .iter()
        .map(|e| serde_json::to_string(e).unwrap().len() as u64)
        .sum()
}

/// The stored length of `events` under `codecs`. The insert stores this.
fn encoded(codecs: &PayloadCodecs, events: &[WorkflowEvent]) -> u64 {
    events
        .iter()
        .map(|e| codecs.encode_event_json(e).unwrap().len() as u64)
        .sum()
}

/// The two events that one `echo_ok` update with `input` appends.
fn update_events(update_id: UpdateId, input: Value) -> [WorkflowEvent; 2] {
    [
        WorkflowEvent::UpdateAdmitted {
            update_id,
            name: "echo_ok".to_string(),
            input,
            timestamp: now(),
        },
        WorkflowEvent::UpdateCompleted {
            update_id,
            output: json!("ok"),
        },
    ]
}

fn signal_event(payload: Value) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: "go".to_string(),
        payload,
    }
}

/// Starts `sized_wf` and drives it to its signal wait.
async fn parked_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("sized_wf", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    exec
}

/// Starts `sized_bridge` and drives it to its external park.
async fn parked_bridge(rt: &mut SqliteRuntime) -> (ExecutionId, ExternalActivityToken) {
    let exec = rt.start_workflow("sized_bridge", json!(0)).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::WaitingExternal(token) => (exec, token),
        other => panic!("expected WaitingExternal, got {other:?}"),
    }
}

/// The event that settles the parked external activity of `exec`.
fn settle_event(
    rt: &SqliteRuntime,
    exec: ExecutionId,
    token: ExternalActivityToken,
    output: Value,
) -> WorkflowEvent {
    let activity_id = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .find_map(|e| match e {
            WorkflowEvent::ActivityAwaitingExternal { activity_id, .. } => Some(activity_id),
            _ => None,
        })
        .expect("a parked run records its handoff");
    WorkflowEvent::ActivityCompletedExternally {
        activity_id,
        token,
        output,
    }
}

/// The byte count of a byte-cap reason.
fn reason_bytes(reason: &HistoryCapReason) -> u64 {
    match reason {
        HistoryCapReason::HistoryBytesCapExceeded { bytes, .. } => *bytes,
        other @ HistoryCapReason::HistoryCapExceeded { .. } => {
            panic!("expected HistoryBytesCapExceeded, got {other:?}")
        }
    }
}

/// An update payload that the pad codec grows by about [`PAD`] bytes.
fn small_payload() -> Value {
    json!("p".repeat(1000))
}

/// An update payload that the run-length codec stores in a few bytes.
fn repeated_payload() -> Value {
    json!("x".repeat(64 * 1024))
}

/// Room for the plaintext of the new events, far below the pad growth.
const MARGIN: u64 = 64;

/// Each sized update leaves the run open. A sanity check that `encoded`
/// gives the stored size of an update, read from a twin run with no cap.
async fn assert_update_size_model(
    rt: &mut SqliteRuntime,
    path: &Path,
    codecs: &PayloadCodecs,
    input: &Value,
) {
    let twin = parked_run(rt).await;
    let from = next_seq(path, twin);
    rt.update(twin, "echo_ok", input.clone()).await.unwrap();
    let stored = stored_bytes_from(path, twin, from);
    let model = encoded(codecs, &update_events(UpdateId::new(), input.clone()));
    assert_eq!(stored, model, "the size model must match the stored rows");
}

// ── Update ───────────────────────────────────────────────────────────────────

/// An update whose plaintext fits under the byte cap, but whose stored rows
/// do not, fails the run. No update event stays in history.
#[tokio::test]
async fn an_update_that_the_codec_expands_past_the_byte_cap_fails_the_run() {
    let (_dir, path) = temp_db();
    let codecs = pad_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let input = small_payload();
    assert_update_size_model(&mut rt, &path, &codecs, &input).await;

    let exec = parked_run(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let events = update_events(UpdateId::new(), input.clone());
    let (plain, stored) = (plaintext(&events), encoded(&codecs, &events));
    assert!(
        stored > plain + MARGIN,
        "the pad codec must expand the update"
    );
    let cap = before + plain + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt.update(exec, "echo_ok", input).await;

    let Err(SqliteError::UpdateHistoryCapReached { reason, .. }) = result else {
        panic!(
            "the stored update ({} bytes) crosses the cap {cap}, so it must fail \
             the run, got {result:?}",
            before + stored
        );
    };
    assert_eq!(
        reason_bytes(&reason),
        before + stored,
        "the cap counts the stored rows"
    );
    let types = stored_types(&path, exec);
    assert!(
        !types.iter().any(|t| t.starts_with("Update")),
        "no update event stays in history: {types:?}"
    );
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Failed(_)
    ));
}

/// An update whose plaintext crosses the byte cap, but whose stored rows fit,
/// is admitted. The run stays open.
#[tokio::test]
async fn an_update_that_the_codec_shrinks_under_the_byte_cap_is_admitted() {
    let (_dir, path) = temp_db();
    let codecs = rle_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let input = repeated_payload();
    assert_update_size_model(&mut rt, &path, &codecs, &input).await;

    let exec = parked_run(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let events = update_events(UpdateId::new(), input.clone());
    let (plain, stored) = (plaintext(&events), encoded(&codecs, &events));
    assert!(
        plain > stored + MARGIN,
        "the run-length codec must shrink the update"
    );
    let cap = before + stored + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt.update(exec, "echo_ok", input).await;

    assert!(
        matches!(result, Ok(ref output) if *output == json!("ok")),
        "the stored update ({} bytes) fits under the cap {cap}, the plaintext \
         ({} bytes) does not, got {result:?}",
        before + stored,
        before + plain
    );
    assert_eq!(stored_bytes(&path, exec), before + stored);
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Running
    ));
}

// ── Update-with-start ────────────────────────────────────────────────────────

/// An update-with-start of `echo_ok` with `input` on the `sized_wf` key
/// `workflow_id`.
fn start_request(workflow_id: &str, update_id: UpdateId, input: Value) -> UpdateWithStart<'_> {
    UpdateWithStart {
        workflow_name: "sized_wf",
        workflow_id,
        input: json!(0),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        update_name: "echo_ok",
        update_input: input,
        update_id,
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    }
}

fn runs_of(rt: &SqliteRuntime, workflow_id: &str) -> usize {
    rt.list_executions(
        &ExecutionFilter::new()
            .workflow_name("sized_wf")
            .workflow_id(workflow_id),
    )
    .unwrap()
    .executions
    .len()
}

/// The stored bytes of a fresh start before its update, read from a twin
/// key of the same length with no cap. It also checks the size model.
async fn fresh_start_bytes(
    rt: &mut SqliteRuntime,
    path: &Path,
    codecs: &PayloadCodecs,
    input: &Value,
) -> u64 {
    let update_id = UpdateId::new();
    let twin = rt
        .update_with_start(start_request("uws-twin", update_id, input.clone()))
        .await
        .unwrap();
    assert!(twin.started_fresh);
    let exec = twin.exec_id;
    let update = encoded(codecs, &update_events(update_id, input.clone()));
    let update_from = next_seq(path, exec) - 2;
    assert_eq!(
        stored_bytes_from(path, exec, update_from),
        update,
        "the size model must match the stored rows"
    );
    stored_bytes(path, exec) - update
}

/// A fresh start can carry an update that fits under the byte cap in
/// plaintext, but not as stored rows. The start then commits nothing. No run
/// and no event of the key stay.
#[tokio::test]
async fn an_update_with_start_that_the_codec_expands_past_the_cap_commits_nothing() {
    let (_dir, path) = temp_db();
    let codecs = pad_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let input = small_payload();
    let start = fresh_start_bytes(&mut rt, &path, &codecs, &input).await;

    let update_id = UpdateId::new();
    let events = update_events(update_id, input.clone());
    let (plain, stored) = (plaintext(&events), encoded(&codecs, &events));
    let cap = start + plain + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt
        .update_with_start(start_request("uws-real", update_id, input))
        .await;

    let Err(SqliteError::UpdateHistoryCapReached {
        execution_id,
        reason,
        ..
    }) = result
    else {
        panic!(
            "the stored start and update ({} bytes) cross the cap {cap}, so \
             nothing may commit, got {result:?}",
            start + stored
        );
    };
    assert_eq!(reason_bytes(&reason), start + stored);
    assert_eq!(runs_of(&rt, "uws-real"), 0, "the start rolls back");
    assert_eq!(row_count(&path, execution_id), 0, "no event row commits");
}

/// A fresh start whose update crosses the byte cap in plaintext, but fits as
/// stored rows, commits the run and the update.
#[tokio::test]
async fn an_update_with_start_that_the_codec_shrinks_under_the_cap_commits() {
    let (_dir, path) = temp_db();
    let codecs = rle_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let input = repeated_payload();
    let start = fresh_start_bytes(&mut rt, &path, &codecs, &input).await;

    let update_id = UpdateId::new();
    let events = update_events(update_id, input.clone());
    let (plain, stored) = (plaintext(&events), encoded(&codecs, &events));
    let cap = start + stored + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt
        .update_with_start(start_request("uws-real", update_id, input))
        .await;

    let outcome = result.unwrap_or_else(|error| {
        panic!(
            "the stored start and update ({} bytes) fit under the cap {cap}, \
             the plaintext ({} bytes) does not, got {error:?}",
            start + stored,
            start + plain
        )
    });
    assert!(outcome.started_fresh);
    assert_eq!(outcome.result, Some(Ok(json!("ok"))));
    assert_eq!(stored_bytes(&path, outcome.exec_id), start + stored);
}

// ── External result ──────────────────────────────────────────────────────────

/// An external result whose plaintext fits under the byte cap, but whose
/// stored row does not, ends the run at the cap.
#[tokio::test]
async fn an_external_result_that_the_codec_expands_past_the_byte_cap_ends_the_run() {
    let (_dir, path) = temp_db();
    let codecs = pad_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let (exec, token) = parked_bridge(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let output = small_payload();
    let event = [settle_event(&rt, exec, token, output.clone())];
    let (plain, stored) = (plaintext(&event), encoded(&codecs, &event));
    let cap = before + plain + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt.complete_external(token, output);

    let Err(SqliteError::ExternalHistoryCapReached { reason, .. }) = result else {
        panic!(
            "the stored result ({} bytes) crosses the cap {cap}, so it must end \
             the run, got {result:?}",
            before + stored
        );
    };
    assert_eq!(reason_bytes(&reason), before + stored);
    let types = stored_types(&path, exec);
    assert!(
        !types.iter().any(|t| t == "ActivityCompletedExternally"),
        "the result does not commit: {types:?}"
    );
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Failed(_)
    ));
}

/// An external result whose plaintext crosses the byte cap, but whose stored
/// row fits, settles. The run then completes.
#[tokio::test]
async fn an_external_result_that_the_codec_shrinks_under_the_byte_cap_settles() {
    let (_dir, path) = temp_db();
    let codecs = rle_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let (exec, token) = parked_bridge(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let output = repeated_payload();
    let event = [settle_event(&rt, exec, token, output.clone())];
    let (plain, stored) = (plaintext(&event), encoded(&codecs, &event));
    let cap = before + stored + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));

    let result = rt.complete_external(token, output);

    assert!(
        matches!(result, Ok(true)),
        "the stored result ({} bytes) fits under the cap {cap}, the plaintext \
         ({} bytes) does not, got {result:?}",
        before + stored,
        before + plain
    );
    assert_eq!(stored_bytes(&path, exec), before + stored);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

// ── Drive ────────────────────────────────────────────────────────────────────

/// The drive check counts the stored signal rows. A twin run with no cap
/// checks the size model of the signal row first.
async fn assert_signal_size_model(
    rt: &mut SqliteRuntime,
    path: &Path,
    codecs: &PayloadCodecs,
    payload: &Value,
) {
    let twin = parked_run(rt).await;
    let signal_seq = next_seq(path, twin);
    rt.send_signal(twin, "go", payload.clone()).unwrap();
    let state = rt.run_until_blocked(twin).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let row =
        stored_bytes_from(path, twin, signal_seq) - stored_bytes_from(path, twin, signal_seq + 1);
    assert_eq!(
        row,
        encoded(codecs, &[signal_event(payload.clone())]),
        "the size model must match the stored signal row"
    );
}

/// A signal whose plaintext fits under the byte cap, but whose stored row
/// does not, fails the decision that ingests it.
#[tokio::test]
async fn a_signal_that_the_codec_expands_past_the_byte_cap_fails_the_drive() {
    let (_dir, path) = temp_db();
    let codecs = pad_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let payload = small_payload();
    assert_signal_size_model(&mut rt, &path, &codecs, &payload).await;

    let exec = parked_run(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let event = [signal_event(payload.clone())];
    let (plain, stored) = (plaintext(&event), encoded(&codecs, &event));
    let cap = before + plain + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));
    rt.send_signal(exec, "go", payload).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    let expected = format!("\"bytes\":{}", before + stored);
    assert!(
        matches!(
            state,
            RunState::Failed(ref m)
                if m.contains("HistoryBytesCapExceeded") && m.contains(&expected)
        ),
        "the stored signal ({} bytes) crosses the cap {cap}, so the drive must \
         fail with {expected}, got {state:?}",
        before + stored
    );
}

/// A signal whose plaintext crosses the byte cap, but whose stored row fits,
/// lets the decision that ingests it complete the run.
#[tokio::test]
async fn a_signal_that_the_codec_shrinks_under_the_byte_cap_completes() {
    let (_dir, path) = temp_db();
    let codecs = rle_codecs();
    let mut rt = runtime(&path, codecs.clone());
    let payload = repeated_payload();
    assert_signal_size_model(&mut rt, &path, &codecs, &payload).await;

    let exec = parked_run(&mut rt).await;
    let before = stored_bytes(&path, exec);
    let event = [signal_event(payload.clone())];
    let (plain, stored) = (plaintext(&event), encoded(&codecs, &event));
    let cap = before + stored + MARGIN;
    rt.set_history_byte_hard_cap(Some(cap));
    rt.send_signal(exec, "go", payload).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!("done")),
        "the stored signal ({} bytes) fits under the cap {cap}, the plaintext \
         ({} bytes) does not, got {state:?}",
        before + stored,
        before + plain
    );
}
