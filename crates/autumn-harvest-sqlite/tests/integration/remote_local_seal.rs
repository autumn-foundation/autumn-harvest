//! A local body whose result does not encode runs once, inline or remote.
//!
//! The Postgres worker fails the run when the result of a local attempt
//! does not encode. The run then holds no completion, and no next
//! dispatch runs the body again. A `SQLite` inline drive does the same. A
//! decider of the task market cannot seal the verdict of such a cycle. Its
//! verdict then fails the run on the driver, so the next decision runs no
//! body. Twin of
//! `payload_depth_tests::a_local_result_that_does_not_encode_fails_the_run`.
//!
//! The codec of this suite refuses each value that holds [`MARKER`]. Each
//! other value takes a byte reversal, so the file holds no plaintext.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime, StartOptions};
use serde_json::json;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The text that each refused value holds.
const MARKER: &str = "unsealable-output";

/// The count of the local bodies that ran, by the key of each test.
static BODIES: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// Count one body of `key`.
fn count_body(key: &str) {
    let mut guard = BODIES.lock().unwrap();
    *guard
        .get_or_insert_with(HashMap::new)
        .entry(key.to_owned())
        .or_default() += 1;
}

/// The count of the local bodies of `key` that ran.
fn bodies(key: &str) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(key).copied())
        .unwrap_or(0)
}

/// A codec that refuses each value with [`MARKER`], as a key service that
/// refuses one tenant would. It reverses the bytes of each other value.
#[derive(Debug)]
struct Refusing;

impl PayloadCodec for Refusing {
    fn codec_id(&self) -> &'static str {
        "refusing"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let needle = MARKER.as_bytes();
        if raw.windows(needle.len()).any(|window| window == needle) {
            return Err(CodecError("the key service refuses this value".to_owned()));
        }
        Ok(raw.iter().rev().copied().collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().rev().copied().collect())
    }
}

/// The codecs of this suite.
fn codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Refusing));
    codecs
}

/// A local activity whose output never encodes. It counts each body.
#[activity(local = true, retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn unsealable_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    count_body(&key);
    Ok(format!("{MARKER}:{key}"))
}

/// Runs [`unsealable_local`] for `key`.
#[workflow]
async fn unsealable_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&unsealable_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// A runtime of the file `path` with the codecs of this suite.
fn runtime_at(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(codecs()).unwrap();
    rt.register_workflow(&unsealable_flow_info());
    rt
}

/// Assert that no file in `dir` holds [`MARKER`]. The search reads the raw
/// bytes, the write-ahead log too. Drop each runtime of `dir` first.
fn assert_no_plaintext(dir: &Path) {
    let needle = MARKER.as_bytes();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        let found = bytes.windows(needle.len()).any(|window| window == needle);
        assert!(!found, "{} holds the plain output", path.display());
    }
}

/// Assert that `state` is the failure of a result that did not encode.
fn assert_encode_failure(state: &RunState) {
    let RunState::Failed(reason) = state else {
        panic!("the run must fail: {state:?}");
    };
    assert!(reason.contains("payload codec failure"), "{reason}");
    assert!(!reason.contains(MARKER), "{reason}");
}

/// The decider cannot seal the verdict of a body that ran. The verdict
/// still keeps the record of the body, so the driver fails the run and the
/// next decision runs no body. The market and the file hold no plaintext.
#[tokio::test]
async fn an_unsealed_verdict_never_runs_its_local_body_again() {
    let key = "remote";
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime_at(&dir.path().join("driver.db"));
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let mut far = SqliteRuntime::open_in_memory().unwrap();
    far.set_payload_codecs(codecs()).unwrap();
    far.register_workflow(&unsealable_flow_info());
    far.register_activity(&unsealable_local_info());
    far.set_worker_id("decider");

    let exec = rt
        .start_workflow_with_options(
            "unsealable_flow",
            json!(key),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let mut errors = Vec::new();
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    for _ in 0..8 {
        if !matches!(state, RunState::WaitingDelivery) {
            break;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            let wire = serde_json::to_string(&verdict).unwrap();
            assert!(!wire.contains(MARKER), "a verdict in clear: {wire}");
            if let Err(error) = rt.apply_remote_decision(verdict).await {
                errors.push(error.to_string());
            }
        }
        state = rt.run_until_blocked(exec).await.unwrap();
    }

    assert_eq!(bodies(key), 1, "the body runs once: {errors:?}");
    assert_eq!(errors, [] as [String; 0]);
    assert_encode_failure(&state);
    // Windows refuses a read of a file that an open connection locks.
    drop(rt);
    assert_no_plaintext(dir.path());
}

/// Twin of [`an_unsealed_verdict_never_runs_its_local_body_again`] on an
/// inline drive. The attempt does not encode, so the run fails, and no
/// later drive runs the body again.
#[tokio::test]
async fn an_inline_attempt_that_does_not_encode_never_runs_its_body_again() {
    let key = "inline";
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime_at(&dir.path().join("inline.db"));
    rt.register_activity(&unsealable_local_info());

    let exec = rt.start_workflow("unsealable_flow", json!(key)).unwrap();
    let mut last = None;
    for _ in 0..4 {
        match rt.run_until_blocked(exec).await {
            Ok(state @ RunState::Failed(_)) => {
                last = Some(state);
                break;
            }
            other => last = other.ok(),
        }
    }

    assert_eq!(bodies(key), 1, "the body runs once");
    assert_encode_failure(&last.expect("the drive ends the run"));
    drop(rt);
    assert_no_plaintext(dir.path());
}
