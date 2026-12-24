//! `GET /workflows/changes/stream` over the tenant files.
//!
//! A Postgres change stream listens to each shard, so a run of any tenant
//! sends a `changed` frame. Here the unscoped stream follows the hub of the
//! control file and of each tenant file that this process drives. A tenant
//! file that opens after the subscription joins the stream. A tenant route
//! keeps the file of its tenant, as each tenant route does.

use super::change_stream::{self, ChangeReader};
use super::*;

/// The router of a fleet app, for a test that reads a live stream.
struct StreamFleet {
    _dir: tempfile::TempDir,
    fleet: DatabaseFleet,
    router: autumn_web::reexports::axum::Router,
}

impl StreamFleet {
    async fn boot(tenants: &[&str]) -> Self {
        let Fixture { dir, fleet, client } = boot("dev");
        provision(&fleet, tenants).await;
        Self {
            _dir: dir,
            fleet,
            router: client.into_router(),
        }
    }

    /// Start a run of `tenant_flow` in `tenant` that completes.
    async fn start(&self, tenant: &str) -> String {
        let (status, body) = change_stream::call(
            &self.router,
            "POST",
            &format!("/harvest/tenants/{tenant}/workflows/tenant_flow/start"),
            Some(&json!({ "input": false })),
        )
        .await;
        assert_eq!(status.as_u16(), 201, "{body}");
        body["execution_id"].as_str().expect("an id").to_owned()
    }

    /// Wait until `exec` of `tenant` is `COMPLETED`.
    async fn completed(&self, tenant: &str, exec: &str) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let (_, body) = change_stream::call(
                &self.router,
                "GET",
                &format!("/harvest/tenants/{tenant}/workflows/{exec}"),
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

    async fn changes(&self, path: &str) -> ChangeReader {
        change_stream::open(&self.router, path).await
    }
}

/// The unscoped stream hears a run of each tenant file. A tenant stream
/// hears its own tenant only.
#[tokio::test(flavor = "multi_thread")]
async fn the_unscoped_stream_hears_each_tenant_file_and_a_tenant_stream_its_own() {
    let fx = StreamFleet::boot(&["acme", "globex"]).await;
    let mut all = fx.changes("/harvest/workflows/changes/stream").await;
    let mut globex = fx
        .changes("/harvest/tenants/globex/workflows/changes/stream")
        .await;
    all.settle().await;
    globex.settle().await;

    let exec = fx.start("acme").await;
    all.changed().await;
    globex
        .stays_quiet("a tenant stream hears no run of another tenant")
        .await;
    fx.completed("acme", &exec).await;

    let other = fx.start("globex").await;
    globex.changed().await;
    all.changed().await;
    fx.completed("globex", &other).await;
    fx.fleet.close_all().await;
}
