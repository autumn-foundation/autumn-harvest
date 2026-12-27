//! The external task token routes over the slot files.
//!
//! A Postgres token route finds the token on the shard of its run. Slot
//! mode keeps that rule over its files. A token of a slot run settles
//! through `/complete`, `/fail` and `/heartbeat`. A token of a run in the
//! control file settles the same way. The token encodes the slot of its run, so
//! the route reads one file, as the route of an execution id does.

use super::*;

/// Awaits one external approval, and answers its output or its error.
#[workflow]
async fn slot_approval(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_external("slot_sign_off", json!({ "n": n }), "approvals", 3600)
        .await
    {
        Ok(output) => Ok(format!("ok:{output}")),
        Err(error) => Ok(format!("err:{error}")),
    }
}

/// The workflows of this module.
pub fn workflows() -> Vec<WorkflowInfo> {
    vec![slot_approval_info()]
}

/// The token of the one pending handoff of `exec`. The handoff list reads
/// every file.
async fn token_of(client: &TestClient, exec: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client
            .get(&format!(
                "/harvest/admin/external-handoffs?execution_id={exec}"
            ))
            .send()
            .await;
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if let Some(token) = body["items"][0]["token"].as_str() {
            return token.to_owned();
        }
        assert!(Instant::now() < deadline, "no handoff of {exec}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The output of `exec` once it completes.
async fn output_of(client: &TestClient, exec: &str) -> Value {
    let body = wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;
    body["execution"]["output"].clone()
}

/// A token of a run in a slot file settles through each token route, as a
/// token of a Postgres shard does. The token names the slot of its run, so
/// the route needs no scan. The history of each run replays.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_of_a_slot_run_settles_through_each_token_route() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(8192);
    let completed = start(
        &host.client,
        "slot_approval",
        &id_on(4, "slot_approval", target, "done"),
        json!(1),
    )
    .await;
    let failed = start(
        &host.client,
        "slot_approval",
        &id_on(4, "slot_approval", target, "denied"),
        json!(2),
    )
    .await;
    let token = token_of(&host.client, &completed).await;

    let (status, beat) = post(
        &host.client,
        &format!("/harvest/activities/external/{token}/heartbeat"),
        &json!({ "extend_by_secs": 60 }),
    )
    .await;
    assert_eq!(status, 200, "{beat}");
    assert_eq!(beat["status"], "extended", "{beat}");

    let (status, ack) = post(
        &host.client,
        &format!("/harvest/activities/external/{token}/complete"),
        &json!({ "output": { "approved": true } }),
    )
    .await;
    assert_eq!(status, 200, "{ack}");
    assert_eq!(ack["status"], "completed", "{ack}");
    assert_eq!(ack["newly_resolved"], true, "{ack}");
    assert_eq!(
        output_of(&host.client, &completed).await,
        json!("ok:{\"approved\":true}")
    );

    let token = token_of(&host.client, &failed).await;
    let (status, ack) = post(
        &host.client,
        &format!("/harvest/activities/external/{token}/fail"),
        &json!({ "error": "denied" }),
    )
    .await;
    assert_eq!(status, 200, "{ack}");
    assert_eq!(ack["status"], "failed", "{ack}");
    let output = output_of(&host.client, &failed).await;
    assert!(
        output.as_str().is_some_and(|text| text.starts_with("err:")),
        "{output}"
    );

    let harvest = slot_harvest(&host, target).await;
    for exec in [&completed, &failed] {
        assert_replays(&harvest, exec, slot_approval_info()).await;
    }
    let parsed: uuid::Uuid = token.parse().unwrap();
    assert_eq!(
        ShardId::from_uuid(&parsed),
        target,
        "the token names the slot of its run"
    );
    host.close_all().await;
}

/// A token of a run in the control file still settles in slot mode. Its
/// run has an `UNENCODED` id, so the token names no slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_of_a_control_run_settles_in_slot_mode() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let outcome = host
        .control_harvest()
        .start(
            "slot_approval",
            json!(3),
            StartOptions::new().workflow_id("legacy-approval"),
        )
        .await
        .expect("a control start");
    let exec = outcome.exec_id.to_string();
    let token = token_of(&host.client, &exec).await;
    let (status, ack) = post(
        &host.client,
        &format!("/harvest/activities/external/{token}/complete"),
        &json!({ "output": "yes" }),
    )
    .await;
    assert_eq!(status, 200, "{ack}");
    assert_eq!(ack["status"], "completed", "{ack}");
    assert_eq!(output_of(&host.client, &exec).await, json!("ok:\"yes\""));
    host.close_all().await;
}

/// An unknown token answers `404` in slot mode, as on Postgres. It names
/// a slot of the set that has no file, or the control file.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_token_answers_404_in_slot_mode() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let unknown = [
        ExecutionId::new_for_shard(slot(8192)),
        ExecutionId::new_for_shard(ShardId::UNENCODED),
    ]
    .map(|id| id.as_uuid());
    for token in unknown {
        for (verb, body) in [
            ("complete", json!({ "output": null })),
            ("fail", json!({ "error": "boom" })),
            ("heartbeat", json!({})),
        ] {
            let (status, answer) = post(
                &host.client,
                &format!("/harvest/activities/external/{token}/{verb}"),
                &body,
            )
            .await;
            assert_eq!(status, 404, "{verb} {token}: {answer}");
        }
    }
    host.close_all().await;
}

/// A handoff input that the codecs here cannot decode does not hide its
/// token. The settle needs no input, so the token still settles, as in
/// single-file mode and on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_whose_input_does_not_decode_still_settles_in_slot_mode() {
    let dir = tempfile::tempdir().unwrap();
    let host = boot(dir.path(), "a", 4, None);
    let target = slot(8192);
    let exec = start(
        &host.client,
        "slot_approval",
        &id_on(4, "slot_approval", target, "undecodable"),
        json!(4),
    )
    .await;
    let token = token_of(&host.client, &exec).await;
    let foreign = json!({
        autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY: {
            "codec_id": "cc-gone",
            "data": "AAAA"
        }
    });
    let file = rusqlite::Connection::open(host.slot_file(target)).unwrap();
    file.busy_timeout(Duration::from_secs(10)).unwrap();
    let changed = file
        .execute(
            "UPDATE harvest_external_tasks SET input_json = ?1 WHERE token = ?2",
            [foreign.to_string(), token.clone()],
        )
        .unwrap();
    assert_eq!(changed, 1, "the handoff row of {token}");
    drop(file);

    let (status, ack) = post(
        &host.client,
        &format!("/harvest/activities/external/{token}/complete"),
        &json!({ "output": "yes" }),
    )
    .await;
    assert_eq!(status, 200, "{ack}");
    assert_eq!(ack["status"], "completed", "{ack}");
    assert_eq!(output_of(&host.client, &exec).await, json!("ok:\"yes\""));
    host.close_all().await;
}
