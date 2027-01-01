//! The task market of a Harvest per tenant, over three processes.
//!
//! The processes share the control database of the fleet. The inbox, the
//! task market and the worker registry live there. A standby serves a
//! queue that the driver of the tenant file does not serve, as a second
//! Postgres worker polls a queue that the first one does not poll.

use autumn_web::config::DatabaseFleetConfig;
use autumn_web::db::fleet::DatabaseFleet;

use super::*;

/// The layout of a child with a Harvest per tenant and worker knobs.
const MARKET_LAYOUT: (&str, &str) = (LAYOUT_VAR, "tenant-market");

/// Whether this process is a child of [`MARKET_LAYOUT`].
pub fn in_market_child() -> bool {
    in_child() && std::env::var(LAYOUT_VAR).is_ok_and(|layout| layout == "tenant-market")
}

/// The tenant fleet of the deployment in `dir`. Each process builds its own
/// fleet on the one root.
fn tenant_fleet(dir: &Path) -> DatabaseFleet {
    let config: DatabaseFleetConfig = serde_json::from_value(json!({
        "mode": "tenant",
        "root": dir.join("tenants").display().to_string(),
        "max_open": 8,
        "pool_size": 2,
        "create_on_demand": true,
        "idle_close_secs": 3600,
    }))
    .expect("fleet config");
    DatabaseFleet::builder(config).build().expect("fleet")
}

/// Boot one process with a Harvest per tenant in `dir`. The worker knobs
/// come from the environment of the child.
fn boot_market_tenants(dir: &Path) -> TestClient {
    let plugin = HarvestPlugin::new()
        .workflows(workflows![park_flow, remote_flow, remote_where_flow])
        .activities(activities![pid_step, remote_whereami])
        .sqlite_per_tenant()
        .sqlite_path(control_file(dir))
        .history_archiver(EmptyArchive)
        .api("/harvest");
    let plugin = match worker_of(&Knobs::of_env()) {
        Some(worker) => plugin.worker(worker),
        None => plugin,
    };
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .with_fleet(tenant_fleet(dir))
        .plugin(plugin)
        .build()
}

/// The child of [`MARKET_LAYOUT`]. It runs each request that a line of
/// stdin names.
pub async fn child(dir: &Path) {
    let client = boot_market_tenants(dir);
    println!("PROBE:READY");
    serve(&client).await;
}

/// Per-tenant files have a task market. The driver of the tenant file
/// serves the `default` queue. A standby claims the activity of the
/// `remote` queue from the market, and runs it in the tenant scope. A front
/// sends its signal and its starts through the inbox to the driver of the
/// tenant file.
#[tokio::test(flavor = "multi_thread")]
async fn a_standby_of_tenant_files_runs_a_queue_that_the_driver_does_not_serve() {
    let dir = tempfile::tempdir().unwrap();
    // The fleet records a tenant on the control database, so the setup app
    // opens it too.
    let control_db = dir.path().join("control.db");
    let fleet = tenant_fleet(dir.path());
    let setup = TestApp::new()
        .profile("dev")
        .with_db(control_pool(&control_db))
        .with_fleet(fleet.clone())
        .build();
    let acme = fleet.key_for("acme").expect("a tenant key");
    drop(fleet.provision(&acme).await.expect("provision"));
    fleet.close_all().await;
    drop(setup);
    let both = (QUEUES_VAR, "default,remote");
    let mut driver = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[MARKET_LAYOUT, both, (WORKER_QUEUES_ENV, "default")],
    );
    let standby = Sibling::spawn_with(
        dir.path(),
        "drive",
        &[],
        &[MARKET_LAYOUT, both, (WORKER_QUEUES_ENV, "remote")],
    );
    let mut front = Sibling::spawn_with(dir.path(), "front", &[], &[MARKET_LAYOUT, both]);

    let runs = "/harvest/tenants/acme/workflows";
    // The driver makes the Harvest file of the tenant at its first start. A
    // front reaches only a tenant file that exists.
    let (status, body) = driver.call(
        "POST",
        &format!("{runs}/park_flow/start"),
        &json!({ "workflow_id": "market-park", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let parked = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call("POST", &format!("{runs}/{parked}/signal/go"), &Value::Null);
    assert_eq!(status, 202, "{body}");
    let (status, body) = front.call(
        "POST",
        &format!("{runs}/remote_flow/start"),
        &json!({ "workflow_id": "market-remote", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let remote = body["execution_id"].as_str().expect("an id").to_owned();
    let (status, body) = front.call(
        "POST",
        &format!("{runs}/remote_where_flow/start"),
        &json!({ "workflow_id": "market-where", "input": null }),
    );
    assert_eq!(status, 201, "{body}");
    let scoped = body["execution_id"].as_str().expect("an id").to_owned();

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, parked_body) = front.call("GET", &format!("{runs}/{parked}"), &Value::Null);
        let (_, remote_body) = front.call("GET", &format!("{runs}/{remote}"), &Value::Null);
        let (_, scoped_body) = front.call("GET", &format!("{runs}/{scoped}"), &Value::Null);
        let done = |body: &Value| body["execution"]["state"] == "COMPLETED";
        if done(&parked_body) && done(&remote_body) && done(&scoped_body) {
            assert_eq!(
                remote_body["execution"]["output"],
                json!(format!("pid-{}", standby.child.id())),
                "the standby runs the activity: {remote_body}"
            );
            assert_eq!(
                scoped_body["execution"]["output"],
                json!(acme.name()),
                "the remote body runs in the tenant scope: {scoped_body}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "each run completes: {parked_body} {remote_body} {scoped_body}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
