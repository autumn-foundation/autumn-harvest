//! `GET /workflows/changes/stream` over the slot files.
//!
//! A Postgres change stream listens to each shard, so a run on any shard
//! sends a `changed` frame. In slot mode the unscoped stream follows the
//! hub of each slot file that this process drives, and of the control
//! file. A slot file that opens after the subscription joins the stream.
//! Each test mirrors `change_stream_sends_changed_after_an_event` of
//! `workflow_filter_integration.rs`.

use super::change_stream::{self, ChangeReader};
use super::*;

/// The router and the fleet of a slot host, for a test that reads a live
/// stream.
struct StreamHost {
    router: autumn_web::reexports::axum::Router,
    fleet: HarvestFleet,
}

impl StreamHost {
    fn of(host: Host) -> Self {
        let fleet = host.harvest();
        Self {
            router: host.client.into_router(),
            fleet,
        }
    }

    /// Start `workflow` under `workflow_id` with `input`, and return its id.
    async fn start(&self, workflow: &str, workflow_id: &str, input: Value) -> String {
        let (status, body) = change_stream::call(
            &self.router,
            "POST",
            &format!("/harvest/workflows/{workflow}/start"),
            Some(&json!({ "workflow_id": workflow_id, "input": input })),
        )
        .await;
        assert_eq!(status.as_u16(), 201, "{body}");
        body["execution_id"].as_str().expect("an id").to_owned()
    }

    /// Wait until `exec` is `COMPLETED`.
    async fn completed(&self, exec: &str) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let (_, body) = change_stream::call(
                &self.router,
                "GET",
                &format!("/harvest/workflows/{exec}"),
                None,
            )
            .await;
            if body["execution"]["state"] == "COMPLETED" {
                return;
            }
            assert!(Instant::now() < deadline, "{exec} did not complete: {body}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn changes(&self) -> ChangeReader {
        change_stream::open(&self.router, "/harvest/workflows/changes/stream").await
    }

    fn is_open(&self, target: ShardId) -> bool {
        let key = FleetDbKey::slot(u16::try_from(target.as_i32()).unwrap()).unwrap();
        self.fleet.database_fleet().open_keys().contains(&key)
    }
}

/// A run on a slot file that was open before the subscription sends a
/// `changed` frame on the unscoped stream. The frame names no run.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_on_an_open_slot_file_sends_changed_on_the_unscoped_stream() {
    let dir = tempfile::tempdir().unwrap();
    let host = StreamHost::of(boot(dir.path(), "a", 4, None));
    let target = fleet_slot_shards(4).unwrap()[1];
    let first = host
        .start(
            "slot_flow",
            &id_on(4, "slot_flow", target, "open"),
            json!(false),
        )
        .await;
    host.completed(&first).await;
    assert!(host.is_open(target), "the first run opens the slot file");

    let mut reader = host.changes().await;
    reader.settle().await;
    let exec = host
        .start(
            "slot_flow",
            &id_on(4, "slot_flow", target, "next"),
            json!(false),
        )
        .await;
    let frame = reader
        .next(change_stream::CHANGE_DEADLINE)
        .await
        .expect("a changed frame for the run on the slot file");
    super::wire_contract::changed_frame_shape(&frame);
    assert!(!frame.data.contains(&exec), "{frame:?}");
    host.completed(&exec).await;
    assert_replays(
        &host
            .fleet
            .open(&FleetDbKey::slot(u16::try_from(target.as_i32()).unwrap()).unwrap())
            .await
            .expect("the slot"),
        &exec,
        slot_flow_info(),
    )
    .await;
    host.fleet.database_fleet().close_all().await;
}

/// A slot file that opens after the subscription joins the unscoped
/// stream. The start that opens it sends a `changed` frame.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_file_that_opens_after_the_subscription_sends_changed() {
    let dir = tempfile::tempdir().unwrap();
    let host = StreamHost::of(boot(dir.path(), "a", 4, None));
    let target = fleet_slot_shards(4).unwrap()[2];
    let mut reader = host.changes().await;
    reader.settle().await;
    assert!(!host.is_open(target), "the slot file is not open yet");

    let exec = host
        .start(
            "slot_flow",
            &id_on(4, "slot_flow", target, "late"),
            json!(false),
        )
        .await;
    reader.changed().await;
    host.completed(&exec).await;
    assert!(host.is_open(target), "the start opened the slot file");
    host.fleet.database_fleet().close_all().await;
}

/// A slot file that closes leaves the stream open, as a fleet closes an
/// idle file. A reopen of the file joins the stream again.
#[tokio::test(flavor = "multi_thread")]
async fn a_closed_slot_file_keeps_the_stream_and_a_reopen_joins_it() {
    let dir = tempfile::tempdir().unwrap();
    let host = StreamHost::of(boot(dir.path(), "a", 4, None));
    let target = fleet_slot_shards(4).unwrap()[3];
    let first = host
        .start(
            "slot_flow",
            &id_on(4, "slot_flow", target, "c1"),
            json!(false),
        )
        .await;
    host.completed(&first).await;
    let mut reader = host.changes().await;
    reader.settle().await;

    let key = FleetDbKey::slot(u16::try_from(target.as_i32()).unwrap()).unwrap();
    host.fleet.database_fleet().close(&key).await;
    reader
        .stays_quiet("a closed slot file ends no stream")
        .await;

    let exec = host
        .start(
            "slot_flow",
            &id_on(4, "slot_flow", target, "c2"),
            json!(false),
        )
        .await;
    reader.changed().await;
    host.completed(&exec).await;
    host.fleet.database_fleet().close_all().await;
}
