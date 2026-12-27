//! A route completion trigger with a Harvest per tenant, over two processes.
//!
//! A run fires the triggers of its own tenant file. So an unscoped create
//! writes each tenant file that a process drives now, as Postgres writes
//! every shard. A front process drives no file. It sends the write of each
//! driven tenant file through the inbox to the driver of that file.

use autumn_web::config::DatabaseFleetConfig;
use autumn_web::db::fleet::DatabaseFleet;

use super::*;

/// The layout of a child that serves a Harvest per tenant.
const TENANT_LAYOUT: (&str, &str) = (LAYOUT_VAR, "tenant");

/// The source of the trigger. It returns its input.
#[workflow]
async fn tenant_trig_src(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target of the trigger. It returns its input.
#[workflow]
async fn tenant_trig_copy(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Whether this process is a child with a Harvest per tenant.
pub fn in_tenant_child() -> bool {
    in_child() && std::env::var(LAYOUT_VAR).is_ok_and(|layout| layout == "tenant")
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

/// Boot one process with a Harvest per tenant in `dir`. A child boots as a
/// front, because its spawn sets `harvest.worker_enabled = false`.
fn boot_tenants(dir: &Path) -> (TestClient, DatabaseFleet) {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    let fleet = tenant_fleet(dir);
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .with_fleet(fleet.clone())
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![park_flow, tenant_trig_src, tenant_trig_copy])
                .sqlite_per_tenant()
                .sqlite_path(control_file(dir))
                .api("/harvest"),
        )
        .build();
    (client, fleet)
}

/// The front child with a Harvest per tenant. It runs each request that a
/// line of stdin names.
pub async fn front_child(dir: &Path) {
    let (client, _fleet) = boot_tenants(dir);
    println!("PROBE:READY");
    serve(&client).await;
}

/// The Harvest file of `tenant`.
fn tenant_file(fleet: &DatabaseFleet, tenant: &str) -> PathBuf {
    tenant_harvest_file(&fleet.path_of(&fleet.key_for(tenant).expect("a tenant key")))
}

/// The ids of the route triggers of the file at `path`.
fn route_triggers(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    let mut select = conn
        .prepare("SELECT id FROM harvest_completion_triggers WHERE is_static = 0 ORDER BY id")
        .unwrap();
    let rows = select.query_map([], |row| row.get(0)).unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

/// Start `workflow` in the file of `tenant` through `client`, and return
/// the run id.
async fn start_in(client: &TestClient, tenant: &str, workflow: &str) -> String {
    let response = client
        .post(&format!(
            "/harvest/tenants/{tenant}/workflows/{workflow}/start"
        ))
        .json(&json!({ "input": { "tenant": tenant } }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().expect("an id").to_owned()
}

/// A front creates a route trigger while a driver process holds the tenant
/// file open. The tenant file takes the row at the create, and a run there
/// fires the trigger. Postgres writes the row to every shard, whatever
/// process serves the create.
#[tokio::test(flavor = "multi_thread")]
async fn a_front_route_trigger_reaches_a_tenant_file_that_a_driver_holds() {
    let dir = tempfile::tempdir().unwrap();
    let (driver, fleet) = boot_tenants(dir.path());
    drop(
        fleet
            .provision(&fleet.key_for("acme").expect("a tenant key"))
            .await
            .expect("provision"),
    );
    let parked = start_in(&driver, "acme", "park_flow").await;
    let file = tenant_file(&fleet, "acme");
    assert_eq!(route_triggers(&file), [] as [String; 0], "no row before");
    let mut front = Sibling::spawn_with(dir.path(), "front", &[], &[TENANT_LAYOUT]);

    let id = uuid::Uuid::new_v4();
    let (status, body) = front.call(
        "POST",
        "/harvest/admin/completion-triggers",
        &json!({
            "id": id,
            "source_workflow_name": "tenant_trig_src",
            "target_workflow_name": "tenant_trig_copy",
        }),
    );
    assert_eq!(status, 201, "{body}");
    assert_eq!(
        route_triggers(&file),
        [id.to_string()],
        "the tenant file that the driver holds"
    );

    let source = start_in(&driver, "acme", "tenant_trig_src").await;
    let target = format!("completion-trigger-{id}-{source}");
    eventually(Duration::from_secs(20), "the trigger target runs", || {
        workflow_ids_in(&file, "tenant_trig_copy").contains(&target)
    })
    .await;
    let response = driver
        .post(&format!(
            "/harvest/tenants/acme/workflows/{parked}/signal/go"
        ))
        .json(&json!(null))
        .send()
        .await;
    assert!(response.status.is_success(), "{}", response.status);
    fleet.close_all().await;
}
