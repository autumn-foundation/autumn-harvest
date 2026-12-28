//! `GET /admin/codec/rotation` on the SQLite plugin.
//!
//! Each test mirrors a Postgres test of
//! `codec_rotation_admin_integration.rs`. The route needs harvest admin, and
//! it answers the Postgres body. A file is one shard, so the body names
//! shard `0`.

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Returns its input.
#[workflow]
async fn rotated(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![rotated])
                .sqlite_path(dir.join("harvest.db"))
                .api("/harvest"),
        )
        .build()
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    (
        response.status.as_u16(),
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// Mirrors `admin_codec_rotation_requires_admin_auth`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_codec_rotation_requires_admin_auth() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");

    let (status, body) = get(&client, "/admin/codec/rotation").await;

    assert_eq!(status, 401, "{body}");
}

/// Mirrors `an_unrotated_deployment_reports_a_clean_zero_state`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unrotated_deployment_reports_a_clean_zero_state() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let (status, body) = get(&client, "/admin/codec/rotation").await;

    assert_eq!(status, 200, "{body}");
    super::wire_contract::codec_rotation_shape(&body);
    assert_eq!(body["active_key_id"], "legacy");
    assert_eq!(body["registered_key_ids"], json!([]));
    assert_eq!(body["rows_remaining_total"], json!(0));
    assert_eq!(body["status"], "complete");
    assert_eq!(body["unavailable_shards"], json!([]));
    assert_eq!(
        body["shards"],
        json!([{
            "shard_id": 0,
            "rows_by_key_id": {},
            "rows_remaining": 0,
            "cursor": null,
        }])
    );
}
