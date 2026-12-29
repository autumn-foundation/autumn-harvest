//! `GET /workflows/changes/stream` over a slot file that a sibling process
//! drives.
//!
//! A Postgres change stream hears a run that another node drives, because
//! each node sends its `NOTIFY` to the same shard. A SQLite hub reaches its
//! own process only. So the unscoped stream polls each file on this volume
//! that a sibling process drives. A run there sends a `changed` frame
//! within the poll bound.

use super::change_stream::{self, ChangeReader};
use super::*;

/// Open the unscoped change stream of `router`.
async fn changes(router: &autumn_web::reexports::axum::Router) -> ChangeReader {
    change_stream::open(router, "/harvest/workflows/changes/stream").await
}

/// Start `park_flow` on `slot` through the sibling, which drives that slot.
fn start_on_sibling(sibling: &mut Sibling, slot: ShardId, prefix: &str) -> String {
    let (status, body) = sibling.call(
        "POST",
        "/harvest/workflows/park_flow/start",
        &json!({ "workflow_id": id_on("park_flow", slot, prefix), "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    body["execution_id"].as_str().expect("an id").to_owned()
}

/// This process drives the control file. A run on a slot file that the
/// sibling drives sends a `changed` frame here.
#[tokio::test(flavor = "multi_thread")]
async fn the_change_stream_hears_a_slot_file_that_a_sibling_drives() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let theirs = fleet_slot_shards(N).unwrap()[2];
    let mut sibling = Sibling::spawn(dir.path(), "drive", &[theirs]);
    assert!(
        sibling.drives.contains(&key_of(theirs).name()),
        "{:?}",
        sibling.drives
    );
    let fleet = fleet_of(&client);
    assert!(!fleet.open_tenants().contains(&key_of(theirs)));
    let router = client.into_router();

    let mut reader = changes(&router).await;
    reader.settle().await;
    let exec = start_on_sibling(&mut sibling, theirs, "seen");
    let frame = reader
        .next(change_stream::CHANGE_DEADLINE)
        .await
        .expect("a changed frame for the run of the sibling");
    super::wire_contract::changed_frame_shape(&frame);
    assert!(!frame.data.contains(&exec), "{frame:?}");
    fleet.database_fleet().close_all().await;
}

/// A sibling drives the control file, so this process stands by. The
/// stream still opens, and hears a slot file that the sibling drives.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_process_streams_the_changes_of_its_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let theirs = fleet_slot_shards(N).unwrap()[1];
    let mut sibling = Sibling::spawn(dir.path(), "drive", &[theirs]);
    let client = boot(dir.path(), false);
    assert!(client.state().extension::<HarvestSqlite>().is_none());
    let fleet = fleet_of(&client);
    let router = client.into_router();

    let mut reader = changes(&router).await;
    reader.settle().await;
    start_on_sibling(&mut sibling, theirs, "standby");
    reader.changed().await;
    fleet.database_fleet().close_all().await;
}

/// A triage change that the sibling makes appends no event. The stream
/// still sends a `changed` frame for it, as a Postgres stream hears the
/// wake that the triage sends.
#[tokio::test(flavor = "multi_thread")]
async fn the_change_stream_hears_a_triage_change_of_a_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), false);
    let theirs = fleet_slot_shards(N).unwrap()[2];
    let mut sibling = Sibling::spawn(dir.path(), "drive", &[theirs]);
    let fleet = fleet_of(&client);
    let router = client.into_router();
    let exec = start_on_sibling(&mut sibling, theirs, "triaged");

    let mut reader = changes(&router).await;
    reader.settle().await;
    let (status, body) = sibling.call(
        "PATCH",
        &format!("/harvest/workflows/{exec}/triage"),
        &json!({ "owner": "ops", "severity": "high" }),
    );
    assert_eq!(status, 200, "{body}");
    reader.changed().await;
    fleet.database_fleet().close_all().await;
}
