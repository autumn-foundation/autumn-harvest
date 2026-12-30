//! The recall sweep on the embedded SQLite backend.

use std::fmt::Write as _;

use autumn_harvest::entity::ENTITY_OP_SIGNAL;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use sha2::{Digest, Sha256};

use super::{RecallFixture, RecallItem, RecallOutcome, RecallReport, RecallRow};
use crate::agent::profile_read::OverlayRead;
use crate::agent::{AgentId, AgentOp};
use crate::harness::AgentHarness;
use crate::score::{ExactMatch, ScoreContext, ScoreInput, Scorer};
use crate::sqlite;
use crate::types::AgentStop;

/// The hex digits of the run fingerprint in an agent name.
const FINGERPRINT_HEX: usize = 12;

/// Run each item of `fixture` under each of `configs`, and score each last
/// answer with [`ExactMatch`].
///
/// Register `harness` on `rt` first, with a profile for each config name.
/// [`harness`](super::harness) gives the standard configs.
///
/// Each item runs on the agent `<config>/<item>.<fingerprint>`. The
/// fingerprint hashes the item, the profile and the model id. With an
/// overlay store, it hashes the profile with the active overlay applied.
/// An activation therefore gives new agents. Each op has the idempotency
/// key `recall:<agent name>:<n>`. A rerun with the same inputs on the same
/// database calls no model for a finished item. A changed item, profile,
/// overlay or model gets new agents.
///
/// Do not activate an overlay while a sweep runs. The fingerprint reads the
/// overlay once for each item, and each op reads it again.
///
/// A model with no `model_id` has no stable identity. Its fingerprint also
/// hashes the start time of the sweep, so each sweep gets new agents.
///
/// A failure ends its item only. The row holds the error, and the sweep goes
/// on, so the report always has one row for each config and item. A failed
/// item stays failed on that database.
pub async fn sweep(
    rt: &mut SqliteRuntime,
    harness: &AgentHarness,
    fixture: &RecallFixture,
    configs: &[String],
) -> RecallReport {
    let run = run_nonce();
    let mut rows = Vec::with_capacity(configs.len() * fixture.items.len());
    for config in configs {
        for item in &fixture.items {
            let outcome = run_item(rt, harness, config, item, &run)
                .await
                .unwrap_or_else(|error| RecallOutcome::Failed { error });
            tracing::info!(
                config = %config,
                item = %item.id,
                failed = matches!(outcome, RecallOutcome::Failed { .. }),
                "recall item done"
            );
            rows.push(RecallRow {
                config: config.clone(),
                item: item.id.clone(),
                outcome,
            });
        }
    }
    RecallReport {
        configs: configs.to_vec(),
        items: fixture.items.iter().map(|item| item.id.clone()).collect(),
        rows,
    }
}

/// Send each op of `item` to its agent under `config`, then score the last
/// answer.
async fn run_item(
    rt: &mut SqliteRuntime,
    harness: &AgentHarness,
    config: &str,
    item: &RecallItem,
    run: &str,
) -> Result<RecallOutcome, String> {
    let question = item.ops.last().ok_or("the item has no op")?;
    let name = agent_name(harness, config, item, run).await?;
    let id = AgentId::new(config, &name).map_err(|err| err.to_string())?;
    for (n, op) in item.ops.iter().enumerate() {
        let key = format!("recall:{name}:{n}");
        sqlite::send(rt, &id, &AgentOp::message(op.as_str()), Some(&key))
            .map_err(|err| format!("op {n} was not sent: {err}"))?;
        let state = sqlite::drive(rt, &id)
            .await
            .map_err(|err| format!("op {n} did not run: {err}"))?;
        // An idle agent waits for its next op. Any other state, such as a
        // retry timer, means that the op did not end.
        match state {
            Some(RunState::WaitingSignal(signal)) if signal == ENTITY_OP_SIGNAL => {}
            other => return Err(format!("op {n} did not end: {other:?}")),
        }
    }
    let state = sqlite::state(rt, &id)
        .await
        .map_err(|err| format!("the state does not read: {err}"))?
        .ok_or("the agent has no run")?;
    // After a failed op, `last_answer` can hold the answer of an older op.
    // An item with a failed op therefore has no score.
    if state.failures > 0 {
        return Err(state
            .last_error
            .unwrap_or_else(|| format!("{} ops failed", state.failures)));
    }
    let answer = state.last_answer.ok_or("the agent has no answer")?;
    let input = ScoreInput::new(
        question.as_str(),
        answer.as_str(),
        state.last_stop.unwrap_or(AgentStop::Completed),
    );
    let verdict = ExactMatch::new(item.expected.as_str())
        .score(&input, &ScoreContext::unmetered(harness))
        .await
        .map_err(|err| format!("the scorer failed: {err}"))?;
    Ok(RecallOutcome::Scored { answer, verdict })
}

/// A text that differs for each sweep: the start time in nanoseconds.
fn run_nonce() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos())
        .to_string()
}

/// The agent name of `item` under `config`: the item id and a fingerprint.
///
/// The fingerprint hashes the item, the profile and the id of each model
/// that the profile runs. These are the model of each op and the model of
/// each episode pass. A model with no id adds `run` in place of the id, so
/// no other sweep reuses its agents.
///
/// With an overlay store, the profile is the op profile: the bare profile
/// with the active overlay applied (issue #2556). An overlay can change the
/// prompt and the model, so the op model comes from that profile. The pass
/// model comes from the bare profile, as the episode pass reads it. An
/// overlay that does not apply gives an error, as it does for an op.
async fn agent_name(
    harness: &AgentHarness,
    config: &str,
    item: &RecallItem,
    run: &str,
) -> Result<String, String> {
    let bare = harness
        .agent_profile(config)
        .ok_or_else(|| format!("the harness has no profile {config:?}"))?;
    // The episode pass reads the bare profile, so its model falls back to
    // the bare profile model and not to the overlay model.
    let pass = bare
        .episodes
        .as_ref()
        .and_then(|settings| settings.model.clone())
        .or_else(|| bare.model.clone());
    let profile = if harness.overlays().is_some() {
        let request = OverlayRead {
            kind: config.to_owned(),
            profile: bare,
            version: None,
        };
        harness.overlaid_profile(&request).await?.profile
    } else {
        bare
    };
    let mut models = Vec::new();
    for name in [profile.model.as_deref(), pass.as_deref()] {
        let identity = harness
            .model(name)?
            .model_id()
            .map_or_else(|| format!("unidentified:{run}"), |id| format!("id:{id}"));
        models.push(identity);
    }
    let inputs = serde_json::json!({
        "item": item,
        "profile": profile,
        "models": models,
    });
    let digest = Sha256::digest(inputs.to_string().as_bytes());
    let hex = digest.iter().take(FINGERPRINT_HEX / 2).fold(
        String::with_capacity(FINGERPRINT_HEX),
        |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        },
    );
    Ok(format!("{}.{hex}", item.id))
}
