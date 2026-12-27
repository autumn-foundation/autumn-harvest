//! The build ramp guard over the slot files of a two-host fleet.
//!
//! A Postgres guard reads every shard pool, merges the counts of one ramp
//! and clears the ramp on each pool. A slot of another host answers the
//! guard through its owner, so a slot fleet keeps that rule. Twin of the
//! Postgres `guard_merges_pools_clears_each_and_audits_once`.

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::ramp_guard::RampGuardConfig;

use super::*;

/// Waits for the `outcome` signal, then fails when it is `true`.
#[workflow]
async fn slot_ramp_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let outcome = ctx
        .wait_for_signal("outcome")
        .await
        .map_err(|e| e.to_string())?;
    if outcome == Value::Bool(true) {
        Err("the target build fails".to_owned())
    } else {
        Ok(input)
    }
}

const BASE: &str = "base-v1";
const TARGET: &str = "canary-v2";

/// The ramp steps that the file at `path` holds, read only.
fn ramp_steps(path: &Path) -> Vec<autumn_harvest_sqlite::RampStep> {
    SqliteReader::open(path)
        .expect("reader")
        .build_ramp_steps()
        .expect("ramp steps")
}

/// Boot host `name` with the slot range `slots`. Its worker runs the
/// target build. `guard` turns on a guard that passes every two seconds.
fn boot_ramp(dir: &Path, name: &str, owner: &str, slots: &str, guard: bool) -> Host {
    let control = dir.join(format!("{name}.harvest.db"));
    let mut plugin = plugin(2, &control)
        .workflows(workflows![slot_ramp_flow])
        .worker(WorkerConfig {
            build_id: TARGET.to_owned(),
            ..WorkerConfig::default()
        });
    if guard {
        plugin = plugin.ramp_guard(
            RampGuardConfig::new()
                .with_interval(Duration::from_secs(2))
                .with_min_samples(5),
        );
    }
    boot_with(dir, name, plugin, Some((owner, slots)), |_config| {})
}

/// Send `body` to `path` on `client`, and check the status.
async fn post_ok(client: &TestClient, path: &str, body: &Value, status: u16) {
    let response = client
        .post(&format!("/harvest{path}"))
        .header("x-harvest-actor", "ops@example.com")
        .json(body)
        .send()
        .await;
    assert_eq!(response.status.as_u16(), status, "{path}");
}

/// The guard of one host reads the slot of the other host through its
/// owner. It merges the counts, aborts the failing ramp and clears it in
/// every file of the fleet.
#[tokio::test(flavor = "multi_thread")]
async fn the_guard_judges_a_ramp_over_the_slots_of_two_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot_ramp(dir.path(), "a", "host-a", "0-8191", true);
    let b = boot_ramp(dir.path(), "b", "host-b", "8192-16383", false);
    post_ok(
        &a.client,
        "/admin/build-routing/policies",
        &json!({ "queue_name": "default", "build_id": BASE }),
        200,
    )
    .await;
    post_ok(
        &a.client,
        "/admin/build-routing/compat",
        &json!({ "build_id": TARGET, "compatible_with": BASE }),
        201,
    )
    .await;
    post_ok(
        &a.client,
        "/admin/build-routing/ramp",
        &json!({ "queue_name": "default", "target_build_id": TARGET, "ramp_percent": 50 }),
        200,
    )
    .await;
    let far = b.slot_file(slot(8192));
    assert_eq!(ramp_steps(&far).len(), 1, "the far slot holds the ramp");

    let mut builds = [0_u32; 2];
    for n in 0..30 {
        let id = id_on(2, "slot_ramp_flow", slot(0), &format!("ramp-{n}"));
        let exec = start(&a.client, "slot_ramp_flow", &id, Value::Null).await;
        let response = a
            .client
            .get(&format!("/harvest/workflows/{exec}"))
            .send()
            .await;
        response.assert_ok();
        let described: Value = response.json();
        let on_target = described["execution"]["assigned_build_id"] == TARGET;
        builds[usize::from(on_target)] += 1;
        let signal = a
            .client
            .post(&format!("/harvest/workflows/{exec}/signal/outcome"))
            .json(&json!(on_target))
            .send()
            .await;
        assert!(signal.status.is_success(), "{}", signal.status);
    }
    assert!(
        builds.iter().all(|count| *count >= 5),
        "each build needs enough runs for a verdict: {builds:?}"
    );

    let files = [a.control.clone(), a.slot_file(slot(0)), far];
    let deadline = Instant::now() + Duration::from_secs(40);
    while files.iter().any(|path| !ramp_steps(path).is_empty()) {
        assert!(
            Instant::now() < deadline,
            "the guard did not clear each file: {:?}",
            files
                .iter()
                .map(|path| ramp_steps(path))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    a.close_all().await;
    b.close_all().await;
}
