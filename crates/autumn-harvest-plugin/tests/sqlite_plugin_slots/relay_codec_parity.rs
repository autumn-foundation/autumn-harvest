//! The relay of a slot-mode deployment while the payload codec fails.
//!
//! A Postgres outbox sweep leaves a signal request pending while the codec
//! cannot encode the signal column. A later sweep delivers it. A target
//! that is terminal reports its state first. Slot mode keeps these rules:
//! the relay delivers through the driver of the target file, and a codec
//! failure there keeps the request pending.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use autumn_harvest::payload_codec::{CodecError, PayloadCodec};

use super::*;

/// The secret of each signal of this module. The codec fails only on a
/// payload that holds it.
const MARKER: &str = "relay-codec-marker";

/// Byte reversal. While `failing` is set, each encode of a payload with
/// [`MARKER`] after the first fails. The first is the request event of the
/// caller. A later one is the signal column of the target.
struct MarkerToggle {
    failing: Arc<AtomicBool>,
    seen: AtomicUsize,
    failures: Arc<AtomicUsize>,
}

impl PayloadCodec for MarkerToggle {
    fn codec_id(&self) -> &'static str {
        "marker-toggle"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let marker = MARKER.as_bytes();
        if raw.windows(marker.len()).any(|window| window == marker)
            && self.seen.fetch_add(1, Ordering::SeqCst) > 0
            && self.failing.load(Ordering::SeqCst)
        {
            self.failures.fetch_add(1, Ordering::SeqCst);
            return Err(CodecError("the key service is down".to_owned()));
        }
        Ok(raw.iter().rev().copied().collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().rev().copied().collect())
    }
}

/// Waits for the signal `go` and returns its payload.
#[workflow]
async fn codec_target(ctx: &WorkflowContext, wait: bool) -> Result<Value, String> {
    if !wait {
        return Ok(json!("done"));
    }
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())
}

/// Signals the run `target` with [`MARKER`] and reports the outcome.
#[workflow]
async fn codec_signal_to(ctx: &WorkflowContext, target: ExecutionId) -> Result<String, String> {
    match ctx
        .signal_external_workflow(target, "go", json!({ "pin": MARKER }))
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Signals the `codec_target` run of the key `id` with [`MARKER`].
#[workflow]
async fn codec_signal_key(ctx: &WorkflowContext, id: String) -> Result<String, String> {
    match ctx
        .signal_external_workflow_by_id("codec_target", &id, "go", json!({ "pin": MARKER }))
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// The flags of one host: set `failing` to fail the codec, and read the
/// failures it counted.
struct Toggle {
    failing: Arc<AtomicBool>,
    failures: Arc<AtomicUsize>,
}

/// Boot a host of two slots with the [`MarkerToggle`] codec, failing.
fn boot_toggle(dir: &Path) -> (Host, Toggle) {
    let toggle = Toggle {
        failing: Arc::new(AtomicBool::new(true)),
        failures: Arc::new(AtomicUsize::new(0)),
    };
    let control = dir.join("a.harvest.db");
    let plugin = HarvestPlugin::new()
        .workflows(workflows![codec_target, codec_signal_to, codec_signal_key])
        .payload_codec_key(
            "toggle",
            MarkerToggle {
                failing: Arc::clone(&toggle.failing),
                seen: AtomicUsize::new(0),
                failures: Arc::clone(&toggle.failures),
            },
        )
        .encode_payload_columns()
        .sqlite_slots(2)
        .sqlite_path(&control)
        .api("/harvest");
    (boot_with(dir, "a", plugin, None, |_config| {}), toggle)
}

/// The type names of the history of `exec`.
async fn history_types(client: &TestClient, exec: &str) -> Vec<String> {
    let response = client
        .get(&format!("/harvest/workflows/{exec}/history"))
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    body["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|event| event["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// Wait until the codec has failed at least once.
async fn await_a_failure(toggle: &Toggle) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while toggle.failures.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the relay must try to encode the signal"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The output of `exec` once it completes, decoded. The read route returns
/// the stored envelope, as on Postgres.
async fn completed_output(client: &TestClient, exec: &str) -> Value {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    let reader = autumn_harvest::payload_codec::PayloadCodecs::default();
    reader
        .register_key(
            "toggle",
            Arc::new(MarkerToggle {
                failing: Arc::new(AtomicBool::new(false)),
                seen: AtomicUsize::new(0),
                failures: Arc::new(AtomicUsize::new(0)),
            }),
        )
        .expect("the reader key");
    reader
        .decode_column(&body["execution"]["output"])
        .expect("the output decodes")
}

/// The request stays pending in the caller, and the target has no signal.
async fn assert_pending(host: &Host, caller: &str, target: &str) {
    // A few relay passes run on the failing codec.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        history_types(&host.client, caller).await,
        ["WorkflowStarted", "ExternalSignalRequested"],
        "a codec failure must leave the request pending"
    );
    assert!(
        !history_types(&host.client, target)
            .await
            .contains(&"SignalReceived".to_owned()),
        "no signal reaches the target"
    );
}

/// Mirrors `the_outbox_leaves_a_signal_pending_while_the_codec_fails`.
#[tokio::test(flavor = "multi_thread")]
async fn the_outbox_leaves_a_signal_pending_while_the_codec_fails() {
    let dir = tempfile::tempdir().unwrap();
    let (host, toggle) = boot_toggle(dir.path());
    let target_id = id_on(2, "codec_target", slot(8192), "target");
    let target = start(&host.client, "codec_target", &target_id, json!(true)).await;
    let caller_id = id_on(2, "codec_signal_to", slot(0), "caller");
    let caller = start(&host.client, "codec_signal_to", &caller_id, json!(target)).await;

    await_a_failure(&toggle).await;
    assert_pending(&host, &caller, &target).await;

    toggle.failing.store(false, Ordering::SeqCst);
    assert_eq!(
        completed_output(&host.client, &caller).await,
        json!("delivered"),
        "a later pass delivers the signal"
    );
    assert_eq!(
        completed_output(&host.client, &target).await,
        json!({ "pin": MARKER })
    );
    let stored: String = rusqlite::Connection::open(host.slot_file(slot(8192)))
        .unwrap()
        .query_row("SELECT payload_json FROM harvest_signals", [], |r| r.get(0))
        .unwrap();
    assert!(
        !stored.contains(MARKER),
        "the delivered signal is ciphertext: {stored}"
    );
    host.close_all().await;
}

/// Mirrors `a_terminal_target_wins_over_a_codec_failure`. The relay reads
/// the state of the target first, so the caller records `target_terminal`.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_target_wins_over_a_codec_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (host, toggle) = boot_toggle(dir.path());
    let target_id = id_on(2, "codec_target", slot(8192), "target");
    let target = start(&host.client, "codec_target", &target_id, json!(false)).await;
    assert_eq!(completed_output(&host.client, &target).await, json!("done"));
    let caller_id = id_on(2, "codec_signal_to", slot(0), "caller");
    let caller = start(&host.client, "codec_signal_to", &caller_id, json!(target)).await;

    assert_eq!(
        completed_output(&host.client, &caller).await,
        json!("target_terminal"),
        "a terminal target must report its state"
    );
    assert_eq!(
        toggle.failures.load(Ordering::SeqCst),
        0,
        "the relay never encodes a signal for a terminal target"
    );
    host.close_all().await;
}

/// Mirrors `a_shard_move_does_not_hide_a_codec_failure`.
///
/// `SQLite` has no `MIGRATED` or `MIGRATING` state, because no run moves
/// between files. The nearest path is a by-id target that the fan-out finds
/// in another file. The relay must not read a codec failure there as a
/// moved run or as a missing run. The request stays pending.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_move_does_not_hide_a_codec_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (host, toggle) = boot_toggle(dir.path());
    let target_id = id_on(2, "codec_target", slot(8192), "target");
    let target = start(&host.client, "codec_target", &target_id, json!(true)).await;
    let caller_id = id_on(2, "codec_signal_key", slot(0), "caller");
    let caller = start(
        &host.client,
        "codec_signal_key",
        &caller_id,
        json!(target_id),
    )
    .await;

    await_a_failure(&toggle).await;
    assert_pending(&host, &caller, &target).await;

    toggle.failing.store(false, Ordering::SeqCst);
    assert_eq!(
        completed_output(&host.client, &caller).await,
        json!("delivered")
    );
    assert_eq!(
        completed_output(&host.client, &target).await,
        json!({ "pin": MARKER })
    );
    host.close_all().await;
}
