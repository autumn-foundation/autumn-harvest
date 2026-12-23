//! Signal, cancel and await between the slot files of one process.
//!
//! A Postgres caller defers a request to a run on another shard to its
//! outbox. A sweep delivers it there, and records the outcome in the
//! caller. Slot mode keeps these rules over its files. The outbox of the
//! caller file keeps the request. The relay of the plugin delivers it
//! through the driver of the target file. Each history replays.

use super::*;

/// Signals the run `target` and reports the outcome.
#[workflow]
async fn signal_to(ctx: &WorkflowContext, target: ExecutionId) -> Result<String, String> {
    match ctx
        .signal_external_workflow(target, "go", json!({ "from": "relay" }))
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Signals the run of a `slot_flow` key, with the key `idem` if set.
#[workflow]
async fn signal_key(ctx: &WorkflowContext, args: Value) -> Result<String, String> {
    let id = args["id"].as_str().unwrap_or_default().to_owned();
    let sent = match args["idem"].as_str() {
        Some(idem) => {
            ctx.signal_external_workflow_by_id_with_idempotency(
                "slot_flow",
                &id,
                "go",
                json!("by-id"),
                idem.to_owned(),
            )
            .await
        }
        None => {
            ctx.signal_external_workflow_by_id("slot_flow", &id, "go", json!("by-id"))
                .await
        }
    };
    match sent {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalSignalFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Cancels the run of a `slot_flow` key and reports the outcome.
#[workflow]
async fn cancel_key(ctx: &WorkflowContext, id: String) -> Result<String, String> {
    match ctx
        .request_cancel_external_workflow_by_id("slot_flow", &id)
        .await
    {
        Ok(()) => Ok("delivered".to_owned()),
        Err(HarvestError::ExternalCancelFailed { reason_code, .. }) => Ok(reason_code),
        Err(other) => Err(other.to_string()),
    }
}

/// Awaits the run `target` and reports its output.
#[workflow]
async fn await_run(ctx: &WorkflowContext, target: ExecutionId) -> Result<Value, String> {
    ctx.await_external_workflow_value(target)
        .await
        .map_err(|error| error.to_string())
}

/// The workflows of this module, for the plugin of the slot tests.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![
        signal_to_info(),
        signal_key_info(),
        cancel_key_info(),
        await_run_info(),
    ]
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

/// The output of `exec` once it completes.
async fn output_of(client: &TestClient, exec: &str) -> Value {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    body["execution"]["output"].clone()
}

/// The history of `exec` replays, read through the file that holds it.
async fn replays(host: &Host, exec: &str, workflow: WorkflowInfo) {
    let id: ExecutionId = exec.parse().expect("an execution id");
    let file = if id.shard().is_unencoded() {
        host.control_harvest()
    } else {
        slot_harvest(host, id.shard()).await
    };
    assert_replays(&file, exec, workflow).await;
}

/// A signal from one slot file to a run in another slot file. The caller
/// records the request, the relay delivers it, and the caller records
/// `ExternalSignalDelivered`. Twin of the Postgres
/// `test_cross_shard_outbox_delivery`.
#[tokio::test(flavor = "multi_thread")]
async fn test_cross_slot_outbox_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let target_id = id_on(2, "slot_flow", slot(8192), "target");
    let target = start(&host.client, "slot_flow", &target_id, json!(true)).await;
    let caller_id = id_on(2, "signal_to", slot(0), "caller");
    let caller = start(&host.client, "signal_to", &caller_id, json!(target)).await;
    assert_ne!(
        caller.parse::<ExecutionId>().unwrap().shard(),
        target.parse::<ExecutionId>().unwrap().shard(),
        "the caller and the target live in two files"
    );

    assert_eq!(output_of(&host.client, &caller).await, json!("delivered"));
    let target_output = output_of(&host.client, &target).await;
    assert_eq!(target_output["at"], "slot:08192");
    let types = history_types(&host.client, &caller).await;
    assert_eq!(
        types,
        [
            "WorkflowStarted",
            "ExternalSignalRequested",
            "ExternalSignalDelivered",
            "WorkflowCompleted"
        ]
    );
    let received = history_types(&host.client, &target)
        .await
        .iter()
        .filter(|kind| *kind == "SignalReceived")
        .count();
    assert_eq!(received, 1, "the target got the signal once");
    replays(&host, &caller, signal_to_info()).await;
    replays(&host, &target, slot_flow_info()).await;
    host.close_all().await;
}

/// A by-id cancel cancels the live run that it found. It records
/// `ExternalCancelDelivered` only after a complete fan-out finds no live
/// run. A slot of another host is never read, so there the cancel stands
/// but the caller never reports. Twin of the Postgres
/// `test_cross_shard_cancel_via_outbox` and the `reverify_after_cancel`
/// rule of its cancel outbox.
#[tokio::test(flavor = "multi_thread")]
async fn a_cross_slot_cancel_withholds_delivered_until_a_complete_fan_out() {
    // One host reads every slot: the cancel ends the run, then reports.
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let target_id = id_on(2, "slot_flow", slot(8192), "doomed");
    let target = start(&host.client, "slot_flow", &target_id, json!(true)).await;
    let caller_id = id_on(2, "cancel_key", slot(0), "canceller");
    let caller = start(&host.client, "cancel_key", &caller_id, json!(target_id)).await;
    assert_eq!(output_of(&host.client, &caller).await, json!("delivered"));
    assert_eq!(state_of(&host.client, &target).await, "CANCELLED");
    replays(&host, &caller, cancel_key_info()).await;
    host.close_all().await;

    // Host b owns the other slot. The fan-out of host a is partial, so the
    // cancel ends the run it found and holds back the report.
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let target_id = id_on(2, "slot_flow", slot(0), "partial");
    let target = start(&a.client, "slot_flow", &target_id, json!(true)).await;
    let caller_id = id_on(2, "cancel_key", slot(0), "partial-canceller");
    let caller = start(&a.client, "cancel_key", &caller_id, json!(target_id)).await;
    wait_for(&a.client, &format!("/harvest/workflows/{target}"), |body| {
        body["execution"]["state"] == "CANCELLED"
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(state_of(&a.client, &caller).await, "RUNNING");
    assert_eq!(
        history_types(&a.client, &caller).await,
        ["WorkflowStarted", "ExternalCancelRequested"],
        "a partial fan-out never reports the cancel"
    );
    a.close_all().await;
    b.close_all().await;
}

/// A slot that this host cannot read keeps the request pending past the
/// grace window. A host that reads every slot fails the same request
/// `target_unknown` once the window ends. Twin of the Postgres
/// `outbox_signal_by_id_never_reports_target_unknown_while_a_shard_cannot_be_inspected`.
#[tokio::test(flavor = "multi_thread")]
async fn an_uninspected_slot_keeps_the_row_pending_and_never_fails_target_unknown() {
    let whole_dir = tempfile::tempdir().unwrap();
    let whole = boot(whole_dir.path(), "whole", 2, None);
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let caller_id = id_on(2, "signal_key", slot(0), "lost");
    let args = json!({ "id": "nowhere" });
    let partial = start(&a.client, "signal_key", &caller_id, args.clone()).await;
    let complete = start(&whole.client, "signal_key", &caller_id, args).await;

    assert_eq!(
        output_of(&whole.client, &complete).await,
        json!("target_unknown")
    );
    assert_eq!(state_of(&a.client, &partial).await, "RUNNING");
    assert_eq!(
        history_types(&a.client, &partial).await,
        ["WorkflowStarted", "ExternalSignalRequested"],
        "an uninspected slot never gives target_unknown"
    );
    replays(&whole, &complete, signal_key_info()).await;
    whole.close_all().await;
    a.close_all().await;
    b.close_all().await;
}

/// A key with a terminal run in one file and a live run in another file
/// resolves to the live run. The signal reaches it, never `not_running`.
/// Twin of the Postgres `select_resolved_run` ranking over shards.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_run_wins_over_a_stale_terminal_one() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let key = id_on(2, "slot_flow", slot(8192), "twice");
    let stale = start(&host.client, "slot_flow", &key, json!(false)).await;
    output_of(&host.client, &stale).await;
    let live = host
        .control_harvest()
        .start(
            "slot_flow",
            json!(true),
            StartOptions::new().workflow_id(key.as_str()),
        )
        .await
        .expect("a live run of the key in the control file")
        .exec_id
        .to_string();
    let caller_id = id_on(2, "signal_key", slot(0), "chooser");
    let caller = start(&host.client, "signal_key", &caller_id, json!({ "id": key })).await;

    assert_eq!(output_of(&host.client, &caller).await, json!("delivered"));
    assert_eq!(output_of(&host.client, &live).await["at"], "control");
    replays(&host, &caller, signal_key_info()).await;
    replays(&host, &live, slot_flow_info()).await;
    host.close_all().await;
}

/// A keyed retry whose key an earlier run of the chain holds in another
/// file reports delivered and stages nothing in the current run. Twin of
/// the Postgres
/// `outbox_signal_by_id_keyed_retry_does_not_double_deliver_across_a_shard_crossing_continue_as_new`.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_retry_never_double_delivers_across_a_slot_crossing_continue_as_new() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let key = id_on(2, "slot_flow", slot(8192), "keyed");
    // The first attempt reached an earlier run of the chain, in the
    // control file.
    let control = host.control_harvest();
    let earlier = control
        .start(
            "slot_flow",
            json!(true),
            StartOptions::new().workflow_id(key.as_str()),
        )
        .await
        .expect("an earlier run")
        .exec_id;
    assert!(
        control
            .signal(earlier, "go", json!("first"), Some("once".to_owned()))
            .await
            .expect("the first delivery")
    );
    output_of(&host.client, &earlier.to_string()).await;
    // The chain goes on in the slot file of the key.
    let current = start(&host.client, "slot_flow", &key, json!(true)).await;
    assert_eq!(current.parse::<ExecutionId>().unwrap().shard(), slot(8192));

    let caller_id = id_on(2, "signal_key", slot(0), "retry");
    let caller = start(
        &host.client,
        "signal_key",
        &caller_id,
        json!({ "id": key, "idem": "once" }),
    )
    .await;

    assert_eq!(output_of(&host.client, &caller).await, json!("delivered"));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(state_of(&host.client, &current).await, "RUNNING");
    assert!(
        !history_types(&host.client, &current)
            .await
            .iter()
            .any(|kind| kind == "SignalReceived"),
        "the retry stages no second signal in the current run"
    );
    replays(&host, &caller, signal_key_info()).await;
    host.close_all().await;
}

/// An await of a run in another file resolves when that run ends.
#[tokio::test(flavor = "multi_thread")]
async fn an_await_of_a_run_in_another_slot_resolves() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let target_id = id_on(2, "slot_flow", slot(8192), "awaited");
    let target = start(&host.client, "slot_flow", &target_id, json!(false)).await;
    let caller_id = id_on(2, "await_run", slot(0), "waiter");
    let caller = start(&host.client, "await_run", &caller_id, json!(target)).await;

    assert_eq!(
        output_of(&host.client, &caller).await,
        json!({ "at": "slot:08192" })
    );
    replays(&host, &caller, await_run_info()).await;
    host.close_all().await;
}

/// A by-id request reads a deployment with more slot files than
/// `max_open`. The relay opens one slot file at a time and lets it close
/// before the next. So the fan-out is complete, and a key that no file
/// holds fails `target_unknown` after the grace window.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_fan_out_reads_more_slot_files_than_max_open() {
    const SLOTS: u32 = 128;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", SLOTS, None);
    let max_open = host.harvest().database_fleet().max_open();
    let slots = fleet_slot_shards(SLOTS).expect("a slot count");
    let with_files = max_open + 4;
    assert!(
        slots.len() >= with_files,
        "the test needs more slots than max_open"
    );
    for shard in &slots[..with_files] {
        drop(slot_harvest(&host, *shard).await);
    }
    host.close_open().await;

    let caller = start(
        &host.client,
        "signal_key",
        "wide",
        json!({ "id": "nowhere" }),
    )
    .await;
    assert_eq!(
        output_of(&host.client, &caller).await,
        json!("target_unknown"),
        "every slot file answers, so no file holds the key"
    );
    replays(&host, &caller, signal_key_info()).await;
    host.close_all().await;
}

/// More awaits of a live run than one relay batch never starve a newer
/// request of the same file. Each pass of the relay reads the next page
/// of the outbox, so a later signal reaches its target. Twin of the
/// Postgres outbox sweep, which skips each row it has seen in a sweep.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_batch_of_pending_awaits_never_starves_a_newer_signal() {
    const AWAITS: usize = 72;
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 2, None);
    let live_id = id_on(2, "slot_flow", slot(8192), "live");
    let live = start(&host.client, "slot_flow", &live_id, json!(true)).await;
    let mut waiters = Vec::new();
    for n in 0..AWAITS {
        let id = id_on(2, "await_run", slot(0), &format!("waiter{n}"));
        waiters.push(start(&host.client, "await_run", &id, json!(live)).await);
    }
    for waiter in &waiters {
        wait_for(
            &host.client,
            &format!("/harvest/workflows/{waiter}/history"),
            |body| {
                body["events"].as_array().is_some_and(|events| {
                    events
                        .iter()
                        .any(|event| event["type"] == "ExternalAwaitRequested")
                })
            },
        )
        .await;
    }

    let target_id = id_on(2, "slot_flow", slot(8192), "signalled");
    let target = start(&host.client, "slot_flow", &target_id, json!(true)).await;
    let caller_id = id_on(2, "signal_to", slot(0), "late");
    let caller = start(&host.client, "signal_to", &caller_id, json!(target)).await;

    assert_eq!(
        output_of(&host.client, &caller).await,
        json!("delivered"),
        "the newer signal reaches its target"
    );
    assert_eq!(output_of(&host.client, &target).await["at"], "slot:08192");
    assert_eq!(state_of(&host.client, &live).await, "RUNNING");
    replays(&host, &caller, signal_to_info()).await;
    host.close_all().await;
}

/// Two hosts own one half of the slots each, on one control database. A
/// run of host a signals and awaits runs in a slot of host b. Host a cannot
/// open that file, so its relay posts each request to the inbox of the
/// control database. The sweep of host b applies it in the target file, and
/// host a records the outcome. Each history replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_signal_to_a_slot_of_another_fleet_instance_is_delivered_by_its_owner() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let target_id = id_on(2, "slot_flow", slot(8192), "far");
    let target = start(&b.client, "slot_flow", &target_id, json!(true)).await;
    let caller_id = id_on(2, "signal_to", slot(0), "near");
    let caller = start(&a.client, "signal_to", &caller_id, json!(target)).await;

    assert_eq!(output_of(&a.client, &caller).await, json!("delivered"));
    assert_eq!(output_of(&b.client, &target).await["at"], "slot:08192");
    assert_eq!(
        history_types(&a.client, &caller).await,
        [
            "WorkflowStarted",
            "ExternalSignalRequested",
            "ExternalSignalDelivered",
            "WorkflowCompleted"
        ]
    );
    let received = history_types(&b.client, &target)
        .await
        .iter()
        .filter(|kind| *kind == "SignalReceived")
        .count();
    assert_eq!(received, 1, "the target got the signal once");

    let awaited_id = id_on(2, "slot_flow", slot(8192), "far-awaited");
    let awaited = start(&b.client, "slot_flow", &awaited_id, json!(false)).await;
    let waiter_id = id_on(2, "await_run", slot(0), "near-waiter");
    let waiter = start(&a.client, "await_run", &waiter_id, json!(awaited)).await;
    assert_eq!(
        output_of(&a.client, &waiter).await,
        json!({ "at": "slot:08192" })
    );

    replays(&a, &caller, signal_to_info()).await;
    replays(&b, &target, slot_flow_info()).await;
    replays(&a, &waiter, await_run_info()).await;
    a.close_all().await;
    b.close_all().await;
}

/// The `output` of each await outcome in the JSON rows `rows`.
fn await_outputs(rows: &[String]) -> Vec<Value> {
    rows.iter()
        .map(|row| {
            let outcome: Value = serde_json::from_str(row).expect("an outcome");
            outcome["value"]["outcome"]["data"]["output"].clone()
        })
        .collect()
}

/// A relayed await of a run that another host owns leaves its outcome in
/// two places. They are the inbox of the control database and the applied
/// set of the target file. An erasure of that run through the route tombstones the output in
/// both places. Each row stays, so a retry of the relay still reads a
/// final outcome.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_tombstones_the_inbox_outcomes_of_an_await_of_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let a = boot(dir.path(), "a", 2, Some(("host-a", "0-8191")));
    let b = boot(dir.path(), "b", 2, Some(("host-b", "8192-16383")));
    let awaited_id = id_on(2, "slot_flow", slot(8192), "erased-awaited");
    let awaited = start(&b.client, "slot_flow", &awaited_id, json!(false)).await;
    let waiter_id = id_on(2, "await_run", slot(0), "erased-waiter");
    let waiter = start(&a.client, "await_run", &waiter_id, json!(awaited)).await;
    let secret = json!({ "at": "slot:08192" });
    assert_eq!(output_of(&a.client, &waiter).await, secret);

    let control = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    control.busy_timeout(Duration::from_secs(5)).unwrap();
    let suffix = format!("%@{awaited}");
    let control_rows = |control: &rusqlite::Connection| -> Vec<String> {
        let mut statement = control
            .prepare(
                "SELECT outcome FROM harvest_fleet_inbox \
                 WHERE delivery_id LIKE ?1 AND state = 'DONE'",
            )
            .unwrap();
        statement
            .query_map([&suffix], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(
        await_outputs(&control_rows(&control)),
        std::slice::from_ref(&secret)
    );

    let response = b
        .client
        .post(&format!("/harvest/workflows/{awaited}/erase-payloads"))
        .json(&json!({ "reason": "gdpr" }))
        .send()
        .await;
    response.assert_ok();

    let erased = json!({ "_harvest_erased": true });
    assert_eq!(
        await_outputs(&control_rows(&control)),
        std::slice::from_ref(&erased),
        "the inbox of the control database holds no output of the erased run"
    );
    let file = rusqlite::Connection::open(b.slot_file(slot(8192))).unwrap();
    file.busy_timeout(Duration::from_secs(5)).unwrap();
    let applied: Vec<String> = file
        .prepare("SELECT outcome FROM harvest_inbox_applied WHERE delivery_id LIKE ?1")
        .unwrap()
        .query_map([&suffix], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        await_outputs(&applied),
        [erased],
        "the applied set of the target file holds no output of the erased run"
    );
    replays(&a, &waiter, await_run_info()).await;
    a.close_all().await;
    b.close_all().await;
}
