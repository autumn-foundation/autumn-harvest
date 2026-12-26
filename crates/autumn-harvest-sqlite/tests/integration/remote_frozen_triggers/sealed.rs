//! The input digest of a frozen trigger target under an encrypting codec.
//!
//! The digest fences the frozen keys to the input that the decider planned.
//! A plain SHA-256 of a low-entropy input yields to a guess. So the digest
//! takes the rule of the payload that it sits next to. The verdict seals it
//! under the event rule, and the outbox row seals it under the column rule.
//! Only a serving process opens it, in memory.
//!
//! The Postgres worker writes the terminal of the run that it decides. It
//! freezes no target and stores no digest, so these tests have no Postgres
//! twin. The fence tests in the parent module name their Postgres twins.

use std::path::Path;
use std::sync::{Arc, Mutex};

use autumn_harvest::completion_trigger::InputMapping;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs, is_codec_envelope};
use autumn_harvest_sqlite::SqliteRuntime;
use autumn_harvest_sqlite::remote_decision::input_digest;
use serde_json::{Value, json};

use super::{
    DECIDER_TIMEOUT_MS, decider, drive_until_closed, drive_until_closed_with, driver,
    keyed_older_target, older_target, outbox_rows, re_put_trigger, relay_until_empty, run_state,
    start_source, target_of, trigger,
};

/// Byte-reversal "encryption", as in `payload_codec.rs`.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = encoded.to_vec();
        bytes.reverse();
        Ok(bytes)
    }
}

/// The reverse codecs with column encoding on.
fn codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    codecs
}

/// The driver of a file, with the reverse codecs.
fn sealed_driver(path: &Path) -> (SqliteRuntime, super::TestClock) {
    let (mut rt, clock) = driver(path);
    rt.set_payload_codecs(codecs()).unwrap();
    (rt, clock)
}

/// A serving process of the newer build, with the reverse codecs.
fn sealed_decider() -> SqliteRuntime {
    let mut rt = decider();
    rt.set_payload_codecs(codecs()).unwrap();
    rt
}

/// The plain digest of the input `{"tenant": "a"}` that the decider plans.
fn planned_digest() -> String {
    input_digest(&json!({ "tenant": "a" }))
}

/// The stored frozen target text of each outbox row of the file.
fn outbox_frozen(path: &Path) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT frozen_target_json FROM harvest_completion_trigger_outbox")
        .unwrap();
    stmt.query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Assert that the stored text `text` holds a sealed digest and no plain
/// digest of the planned input.
fn assert_sealed_digest(text: &str, digest: &Value, what: &str) {
    assert!(
        !text.contains(&planned_digest()),
        "{what} holds the plain digest of the input: {text}"
    );
    assert!(
        is_codec_envelope(digest),
        "{what} seals its digest: {digest}"
    );
}

// The sealed verdict of a decider holds no plain digest of the planned
// input. The driver opens the digest, so the frozen keys and the frozen
// timeout of an unchanged mapping still win over an older registration.
#[tokio::test]
async fn a_sealed_verdict_holds_no_plain_digest_and_keeps_the_frozen_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed_verdict.db");
    let (mut rt, _clock) = sealed_driver(&path);
    rt.register_workflow(&older_target());
    let mut far = sealed_decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    let posted = Mutex::new(Vec::new());
    drive_until_closed_with(&mut rt, &mut far, &path, source, |verdict| {
        posted
            .lock()
            .unwrap()
            .push(serde_json::to_value(&verdict).unwrap());
        verdict
    })
    .await;

    let posted = posted.into_inner().unwrap();
    let closing = posted
        .iter()
        .find(|verdict| {
            verdict["cycle"]["targets"]
                .as_array()
                .is_some_and(|targets| !targets.is_empty())
        })
        .expect("the closing verdict freezes the target");
    let digest = &closing["cycle"]["targets"][0]["run"]["input_digest"];
    assert_sealed_digest(&closing.to_string(), digest, "the posted verdict");
    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("a"), "{target:?}");
}

// A mapping change before the settle still re-resolves the keys under an
// encrypting codec. The sealed digest of the old input never matches the
// new input, so the key of the new input binds the start.
#[tokio::test]
async fn a_sealed_digest_still_fences_a_mapping_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed_remapped.db");
    let (mut rt, _clock) = sealed_driver(&path);
    rt.register_workflow(&keyed_older_target());
    let mut far = sealed_decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    super::drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;

    let target = target_of(&path, id, source).expect("the target started");
    assert_eq!(target.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{target:?}");
    assert_eq!(target.quota_key.as_deref(), Some("b"), "{target:?}");
}

// A deferred fire stores its frozen target in the outbox. The row seals
// the digest under the column rule, as it seals the input. The relay opens
// it, so the planned input keeps the frozen keys on a driver that does not
// register the type.
#[tokio::test]
async fn an_outbox_row_seals_its_digest_and_the_relay_keeps_the_frozen_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed_outbox.db");
    let (mut rt, clock) = sealed_driver(&path);
    let mut far = sealed_decider();
    let id = trigger(&mut rt);
    let first = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, first).await;
    let open = target_of(&path, id, first).expect("the first target started");
    let second = start_source(&mut rt, json!({ "tenant": "a" }));
    drive_until_closed(&mut rt, &mut far, &path, second).await;
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");

    let stored = outbox_frozen(&path);
    let frozen: Value = serde_json::from_str(&stored[0]).unwrap();
    assert_sealed_digest(&stored[0], &frozen["input_digest"], "the outbox row");

    rt.send_signal(open.exec, "go", json!(null)).unwrap();
    drive_until_closed(&mut rt, &mut far, &path, open.exec).await;
    assert_eq!(run_state(&path, open.exec), "COMPLETED");
    relay_until_empty(&mut rt, &clock, &path).await;
    let relayed = target_of(&path, id, second).expect("the relay starts the target");
    assert_eq!(relayed.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{relayed:?}");
    assert_eq!(relayed.quota_key.as_deref(), Some("a"), "{relayed:?}");
}

// A changed mapping on a driver without the type defers the fire. The row
// seals the digest of the old input. The relay opens it, finds another
// input, and resolves the key of the new input once the type registers.
#[tokio::test]
async fn a_sealed_outbox_digest_still_fences_a_mapping_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sealed_unkeyed.db");
    let (mut rt, clock) = sealed_driver(&path);
    let mut far = sealed_decider();
    let id = trigger(&mut rt);
    let source = start_source(&mut rt, json!({ "tenant": "a" }));
    super::drive_until_closed_changing(&mut rt, &mut far, &path, source, |rt| {
        re_put_trigger(rt, id, InputMapping::Static(json!({ "tenant": "b" })));
    })
    .await;
    assert_eq!(outbox_rows(&path), 1, "the fire waits in the outbox");
    let stored = outbox_frozen(&path);
    let frozen: Value = serde_json::from_str(&stored[0]).unwrap();
    assert_sealed_digest(&stored[0], &frozen["input_digest"], "the outbox row");

    rt.register_workflow(&keyed_older_target());
    relay_until_empty(&mut rt, &clock, &path).await;
    let relayed = target_of(&path, id, source).expect("the relay starts the target");
    assert_eq!(relayed.timeout_ms, Some(DECIDER_TIMEOUT_MS), "{relayed:?}");
    assert_eq!(relayed.quota_key.as_deref(), Some("b"), "{relayed:?}");
}
