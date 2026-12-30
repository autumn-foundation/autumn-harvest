//! The held-out check of a refine run (issue #3099).
//!
//! The loop picks an overlay from probes of the source runs. A gain on those
//! runs can vanish on other inputs. So a run with a [`Holdout`] scores the
//! base and the chosen overlay on items that the loop never reads. The
//! design is in `docs/design/DESIGN-3099.md`.
//!
//! 1. The start step admits the check before any model call. See
//!    [`preflight`].
//! 2. A child `agent_sweep` scores the version that was active at refine
//!    start, or the bare profile.
//! 3. [`agent_refine_trial`] stores the chosen overlay as an inactive
//!    version, with the provenance `refine:<run>`.
//! 4. A second child sweep pins that version.
//! 5. [`holdout_keeps`] decides. An overlay that it keeps goes on to the
//!    adoption gate. Any other one ends the run as
//!    [`RefineStatus::HeldBack`](super::RefineStatus::HeldBack).
//!
//! Each proposer, composer and selector request leaves out the items. So a
//! stage never fits an overlay to them.

use std::collections::BTreeSet;
use std::time::Duration;

use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::types::ExecutionId;
use serde::{Deserialize, Serialize};

use super::gate::{no_store, store_failure};
use super::ledger::{RefineError, RefineLedger};
use crate::agent::AgentProfile;
use crate::agent::overlay::{Ceilings, ProfileOverlay, apply};
use crate::agent::overlay_store::{OverlayVersion, Provenance};
use crate::harness::{AgentHarness, truncate};
use crate::mesh_control::MeshBudget;
use crate::message::TokenUsage;
use crate::sampling::{
    OverlayPin, SWEEP_WORKFLOW_NAME, SampleStrategy, ScorerRef, SweepInput, SweepItemStatus,
    SweepItems, SweepPage, SweepReport, SweepStop, admit_sweep,
};
use crate::score::FiniteF64;
use crate::tool::ToolEffect;

/// The most characters of the reason of an incomplete check.
const MAX_REASON_CHARS: usize = 500;

/// The held-out set of a refine run.
///
/// Each item runs one draw. To average the noise of the model, name an item
/// more than once. Do not name an input of a source run, because the loop
/// reads the source runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holdout {
    /// The items, in the input or by reference.
    pub items: SweepItems,
    /// The scorer. The sampling policy of the kind must allow it.
    pub scorer: ScorerRef,
}

impl Holdout {
    /// The sweep of the kind `kind` under `pin`.
    ///
    /// Each draw keeps only the tool effects in `effects`: a held-out draw
    /// runs an overlay that no person approved, as a live re-probe does.
    /// With a token cap, the sweep runs one item at a time. Each item then
    /// gets the whole rest of the cap, so the cap cuts no item short before
    /// the budget is spent.
    fn sweep(
        &self,
        kind: &str,
        pin: OverlayPin,
        effects: &BTreeSet<ToolEffect>,
        cap: Option<u32>,
    ) -> SweepInput {
        let mut sweep = SweepInput::new(
            kind,
            self.items.clone(),
            SampleStrategy::single(),
            self.scorer.clone(),
        );
        sweep.overlay = Some(pin);
        sweep.allowed_effects = Some(effects.clone());
        match cap {
            Some(cap) => sweep.concurrency(1).max_total_tokens(cap),
            None => sweep,
        }
    }
}

/// The held-out result of one overlay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldoutScore {
    /// The overlay version that the sweep pinned. `None` is the bare
    /// profile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_version: Option<OverlayVersion>,
    /// The revision of the sampling policy that the sweep read.
    pub revision: u64,
    /// The items that ran.
    pub items: u32,
    /// The items whose answer passed.
    pub accepted: u32,
    /// The mean score. A reject counts as 0. `None` when no item has a
    /// verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_score: Option<FiniteF64>,
    /// The tokens of the sweep.
    pub usage: TokenUsage,
    /// The cost of the sweep, in millionths of a US dollar.
    pub cost_usd_micros: u64,
}

impl HoldoutScore {
    const fn of(report: &SweepReport) -> Self {
        Self {
            overlay_version: report.overlay_version,
            revision: report.revision,
            items: report.totals.run,
            accepted: report.totals.accepted,
            mean_score: report.totals.mean_score,
            usage: report.totals.usage,
            cost_usd_micros: report.totals.cost_usd_micros,
        }
    }
}

/// What the held-out check decided.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HoldoutVerdict {
    /// Keep: the chosen overlay has a higher mean score.
    Improved,
    /// Keep: the scores are equal, and the chosen prompt is shorter.
    Shorter,
    /// Hold back: the score is lower, or it is equal with no shorter prompt.
    NotImproved,
    /// Hold back: a sweep has no fair score, for example after a provider
    /// outage.
    Incomplete {
        /// Why.
        reason: String,
    },
    /// The run spent its budget before the check ended.
    BudgetExhausted,
}

impl HoldoutVerdict {
    /// Whether the run keeps the chosen overlay.
    #[must_use]
    pub const fn keeps(&self) -> bool {
        matches!(self, Self::Improved | Self::Shorter)
    }

    fn incomplete(reason: &str) -> Self {
        Self::Incomplete {
            reason: truncate(reason, MAX_REASON_CHARS),
        }
    }
}

/// The held-out check in the report of a refine run.
///
/// It holds no item and no answer, so a reader of the report does not see
/// the held-out set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldoutReport {
    /// What the check decided.
    #[serde(flatten)]
    pub verdict: HoldoutVerdict,
    /// The version that was active at refine start, or the bare profile.
    /// `None` when its sweep gave no report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<HoldoutScore>,
    /// The chosen overlay. `None` when its sweep gave no report.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<HoldoutScore>,
    /// The stored version of the chosen overlay and the two prompt sizes.
    /// `None` when the check ended before the store step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial: Option<Trial>,
}

/// Whether the held-out scores keep the chosen overlay.
///
/// `base` and `candidate` are the order keys of the mean scores. A higher
/// score keeps the overlay. An equal score keeps it only with a shorter
/// prompt, so a refine never grows a prompt for no gain.
///
/// `formal/verus/src/refine_holdout.rs` proves it.
#[must_use]
pub const fn holdout_keeps(base: i64, candidate: i64, base_len: u64, candidate_len: u64) -> bool {
    if candidate == base {
        candidate_len < base_len
    } else {
        candidate > base
    }
}

/// The verdict of two complete sweeps.
fn verdict_of(base: FiniteF64, candidate: FiniteF64, trial: &Trial) -> HoldoutVerdict {
    let keeps = holdout_keeps(
        base.order_key(),
        candidate.order_key(),
        trial.base_prompt_bytes,
        trial.prompt_bytes,
    );
    match (keeps, candidate > base) {
        (true, true) => HoldoutVerdict::Improved,
        (true, false) => HoldoutVerdict::Shorter,
        (false, _) => HoldoutVerdict::NotImproved,
    }
}

/// The mean score of `report`, or why the sweep has no fair score.
///
/// Each item must run to its end with a verdict on its answer. A failed
/// draw and a failed score give a reject too. Those rejects would lower one
/// side only, so the check refuses to compare them.
fn fair_score(report: &SweepReport) -> Result<FiniteF64, String> {
    if report.stopped != SweepStop::Completed {
        return Err(format!("the sweep stopped early ({:?})", report.stopped));
    }
    let bad = report.rows.iter().find(|row| {
        row.status != SweepItemStatus::Completed || row.faulted || row.verdict.is_none()
    });
    if let Some(row) = bad {
        return Err(format!(
            "item {} has no verdict on an answer: {}",
            row.item,
            row.error
                .as_deref()
                .unwrap_or("a draw or its score did not complete")
        ));
    }
    report
        .totals
        .mean_score
        .ok_or_else(|| "the sweep has no score".to_owned())
}

/// Check the held-out set of a refine run of `kind` before any model call.
///
/// The sampling policy must admit the sweep, and the harness must have the
/// scorer. A stored list must match its reference.
///
/// # Errors
///
/// Returns [`RefineError::HoldoutRefused`] as its failure payload. Returns
/// the error of a failed policy or list read.
pub(crate) async fn preflight(
    harness: &AgentHarness,
    kind: &str,
    holdout: &Holdout,
) -> Result<(), String> {
    let refused = |reason: String| {
        let err = RefineError::HoldoutRefused { reason };
        ActivityFailure::non_retryable(err.code(), err.to_string())
            .with_details(serde_json::to_value(&err).unwrap_or_default())
            .into_error_payload()
    };
    let read = harness.sampling_policy(kind).await?;
    let sweep = holdout.sweep(kind, OverlayPin::Bare, &BTreeSet::new(), None);
    admit_sweep(&read.policy, &sweep).map_err(|refusal| refused(refusal.to_string()))?;
    let scorer = holdout.scorer.id.as_str();
    if !harness.has_scorer(scorer) {
        return Err(refused(format!("the harness has no scorer {scorer}")));
    }
    if let SweepItems::Stored(items) = &holdout.items {
        let page = SweepPage {
            items: items.clone(),
            start: 0,
        };
        harness.sweep_page(&page).await?;
    }
    Ok(())
}

/// The input of [`agent_refine_trial`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrialRequest {
    /// The refined kind.
    pub kind: String,
    /// The refine run.
    pub run: ExecutionId,
    /// The overlay that was active at refine start, or the empty overlay.
    pub base: ProfileOverlay,
    /// The chosen overlay.
    pub candidate: ProfileOverlay,
    /// The resolved ceilings of the run.
    pub ceilings: Ceilings,
}

/// The output of [`agent_refine_trial`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trial {
    /// The inactive version of the chosen overlay.
    pub version: OverlayVersion,
    /// The prompt size of the base. See [`prompt_bytes`].
    pub base_prompt_bytes: u64,
    /// The prompt size of the chosen overlay.
    pub prompt_bytes: u64,
}

/// The bytes of the prompt text of `profile`: the system text, the tool
/// guidance and the skills, bodies included.
#[must_use]
pub fn prompt_bytes(profile: &AgentProfile) -> u64 {
    let system = profile.system.as_ref().map_or(0, String::len);
    let guidance: usize = profile
        .tool_guidance
        .iter()
        .map(|(tool, text)| tool.len().saturating_add(text.len()))
        .sum();
    let skills: usize = profile
        .skills
        .iter()
        .map(|(name, skill)| {
            name.len()
                .saturating_add(skill.summary.len())
                .saturating_add(skill.body.len())
        })
        .sum();
    u64::try_from(system.saturating_add(guidance).saturating_add(skills)).unwrap_or(u64::MAX)
}

/// Store the chosen overlay as an inactive version, and measure both
/// prompts.
///
/// A retry finds the version of its first attempt, so it stores no second
/// one. The step never moves the active pointer.
///
/// # Errors
///
/// Returns a retryable error for a backend failure. Returns
/// `OverlayStoreMissing` for a worker with no store, and a non-retryable
/// payload for an overlay that does not apply or any other store error.
pub(crate) async fn run_trial(
    harness: &AgentHarness,
    request: TrialRequest,
) -> Result<Trial, String> {
    let store = harness.overlays().ok_or_else(no_store)?;
    let kind = request.kind.as_str();
    let refused = |why: String| {
        ActivityFailure::non_retryable("RefineTrialRefused", truncate(&why, MAX_REASON_CHARS))
            .into_error_payload()
    };
    let profile = harness
        .agent_profile(kind)
        .ok_or_else(|| refused("the harness has no profile of the kind".to_owned()))?;
    let size = |overlay: &ProfileOverlay| {
        apply(&profile, overlay, &request.ceilings, harness)
            .map(|applied| prompt_bytes(&applied))
            .map_err(|err| refused(err.to_string()))
    };
    let base_prompt_bytes = size(&request.base)?;
    let prompt_bytes = size(&request.candidate)?;
    let own = Provenance::refine(request.run);
    let earlier = store
        .list(kind)
        .await
        .map_err(|err| store_failure(&err))?
        .iter()
        .find(|stored| stored.provenance() == &own && stored.overlay() == &request.candidate)
        .map(crate::agent::overlay_store::StoredOverlay::version);
    let version = match earlier {
        Some(version) => version,
        None => store
            .put(kind, &request.candidate, own)
            .await
            .map_err(|err| store_failure(&err))?,
    };
    Ok(Trial {
        version,
        base_prompt_bytes,
        prompt_bytes,
    })
}

/// The store step of a held-out check, as an activity. See [`run_trial`].
///
/// # Errors
///
/// The errors of [`run_trial`].
#[activity(
    start_to_close = "1m",
    retry = RetryPolicy::exponential(5, Duration::from_secs(1))
)]
pub async fn agent_refine_trial(
    ctx: &ActivityContext,
    request: TrialRequest,
) -> Result<Trial, String> {
    run_trial(crate::workflow::harness(ctx)?, request).await
}

/// What the held-out check of one refine run reads.
pub(super) struct Check<'a> {
    pub ctx: &'a WorkflowContext,
    pub kind: &'a str,
    pub holdout: &'a Holdout,
    pub budget: Option<&'a MeshBudget>,
    /// The version that was active at refine start.
    pub active: Option<OverlayVersion>,
    /// Its overlay, or the empty overlay.
    pub base: &'a ProfileOverlay,
    /// The chosen overlay.
    pub candidate: &'a ProfileOverlay,
    pub ceilings: &'a Ceilings,
    /// The tool effects that a live re-probe may run.
    pub effects: &'a BTreeSet<ToolEffect>,
}

/// How one sweep ended.
struct Swept {
    /// The scores, when the sweep gave a report.
    score: Option<HoldoutScore>,
    /// The mean score, or the verdict that ends the check.
    mean: Result<FiniteF64, HoldoutVerdict>,
}

impl Check<'_> {
    /// Run the check, and add its spend to `ledger`.
    ///
    /// Both sweeps pin a version. So an activation during the check changes
    /// neither side. The gate then finds the moved pointer.
    ///
    /// # Errors
    ///
    /// Returns a failure payload when the store step fails for good, and any
    /// other engine error, such as a cancel.
    pub(super) async fn run(self, ledger: &mut RefineLedger) -> Result<HoldoutReport, String> {
        let pin = self.active.map_or(OverlayPin::Bare, OverlayPin::Version);
        let base = self.sweep(pin, ledger).await?;
        let mut report = HoldoutReport {
            verdict: HoldoutVerdict::BudgetExhausted,
            base: base.score,
            candidate: None,
            trial: None,
        };
        let revision = report.base.as_ref().map(|score| score.revision);
        let base = match base.mean {
            Ok(mean) => mean,
            Err(verdict) => {
                report.verdict = verdict;
                return Ok(report);
            }
        };
        if self.spent(ledger) {
            return Ok(report);
        }
        let request = TrialRequest {
            kind: self.kind.to_owned(),
            run: self.ctx.execution_id(),
            base: self.base.clone(),
            candidate: self.candidate.clone(),
            ceilings: self.ceilings.clone(),
        };
        let trial: Trial = self
            .ctx
            .execute_activity(&agent_refine_trial_info(), request)
            .await
            .map_err(|err| stage_failure(&err))?;
        report.trial = Some(trial);
        let candidate = self
            .sweep(OverlayPin::Version(trial.version), ledger)
            .await?;
        report.candidate = candidate.score;
        report.verdict = match candidate.mean {
            // The policy sets the tools and the scorer of a draw. So two
            // revisions give two scores that do not compare.
            Ok(_) if revision != report.candidate.as_ref().map(|score| score.revision) => {
                HoldoutVerdict::incomplete("the sampling policy changed between the two sweeps")
            }
            Ok(mean) => verdict_of(base, mean, &trial),
            Err(verdict) => verdict,
        };
        Ok(report)
    }

    fn spent(&self, ledger: &RefineLedger) -> bool {
        self.budget
            .is_some_and(|budget| budget.is_spent(&ledger.spent()))
    }

    /// Score the overlay of `pin` with one child sweep.
    async fn sweep(&self, pin: OverlayPin, ledger: &mut RefineLedger) -> Result<Swept, String> {
        let ended = |verdict| Swept {
            score: None,
            mean: Err(verdict),
        };
        if self.spent(ledger) {
            return Ok(ended(HoldoutVerdict::BudgetExhausted));
        }
        let cap = self
            .budget
            .and_then(|budget| budget.max_tokens)
            .map(|max| u32::try_from(max.saturating_sub(ledger.tokens)).unwrap_or(u32::MAX));
        let input = self.holdout.sweep(self.kind, pin, self.effects, cap);
        let input = serde_json::to_value(&input).map_err(|err| err.to_string())?;
        // The collect form gives a failed child as a value. So a sweep that
        // fails holds the overlay back, and the report keeps the loop.
        let result = self
            .ctx
            .spawn_child_workflow_fan_out_collect_raw(vec![(SWEEP_WORKFLOW_NAME.to_owned(), input)])
            .await
            .map_err(|err| stage_failure(&err))?
            .pop()
            .unwrap_or_else(|| Err("the sweep returned no result".to_owned()));
        let report = result.and_then(|value| {
            serde_json::from_value::<SweepReport>(value).map_err(|err| err.to_string())
        });
        let report = match report {
            Ok(report) => report,
            Err(err) => {
                return Ok(ended(HoldoutVerdict::incomplete(&format!(
                    "the sweep failed: {err}"
                ))));
            }
        };
        let score = HoldoutScore::of(&report);
        ledger.spend(&score.usage, score.cost_usd_micros);
        // A sweep that used its whole cap can hold an answer that the cap
        // cut short, so its score is not fair.
        let mean = if cap.is_some_and(|cap| score.usage.total() >= cap) {
            Err(HoldoutVerdict::BudgetExhausted)
        } else {
            fair_score(&report).map_err(|why| HoldoutVerdict::incomplete(&why))
        };
        Ok(Swept {
            score: Some(score),
            mean,
        })
    }
}

/// The run failure of a step of the check that failed with `err`.
fn stage_failure(err: &HarvestError) -> String {
    let err = RefineError::Stage(truncate(
        &format!("the held-out check failed: {err}"),
        MAX_REASON_CHARS,
    ));
    ActivityFailure::non_retryable(err.code(), err.to_string())
        .with_details(serde_json::to_value(&err).unwrap_or_default())
        .into_error_payload()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::skill::SkillText;
    use proptest::prelude::*;
    use serde_json::json;

    fn score(value: f64) -> FiniteF64 {
        FiniteF64::new(value).unwrap()
    }

    fn trial(base_prompt_bytes: u64, prompt_bytes: u64) -> Trial {
        Trial {
            version: OverlayVersion::new(1).unwrap(),
            base_prompt_bytes,
            prompt_bytes,
        }
    }

    #[test]
    fn a_higher_score_keeps_a_longer_prompt() {
        let verdict = verdict_of(score(0.5), score(0.6), &trial(10, 99));
        assert_eq!(verdict, HoldoutVerdict::Improved);
        assert!(verdict.keeps());
    }

    #[test]
    fn an_equal_score_keeps_only_a_shorter_prompt() {
        let equal = |bytes| verdict_of(score(0.5), score(0.5), &trial(10, bytes));
        assert_eq!(equal(9), HoldoutVerdict::Shorter);
        assert_eq!(equal(10), HoldoutVerdict::NotImproved);
        assert_eq!(equal(11), HoldoutVerdict::NotImproved);
        assert!(equal(9).keeps() && !equal(10).keeps());
    }

    #[test]
    fn a_lower_score_never_keeps_a_shorter_prompt() {
        let verdict = verdict_of(score(0.5), score(0.4), &trial(10, 1));
        assert_eq!(verdict, HoldoutVerdict::NotImproved);
    }

    #[test]
    fn the_prompt_size_counts_each_text_part() {
        let profile = AgentProfile::new("support")
            .system("abc")
            .tool_guidance("t", "de")
            .skill("s", SkillText::new("f", "gh"));
        assert_eq!(prompt_bytes(&profile), 3 + 3 + 4);
        assert_eq!(prompt_bytes(&AgentProfile::new("support")), 0);
    }

    fn sweep(rows: &serde_json::Value, stopped: &str) -> SweepReport {
        serde_json::from_value(json!({
            "kind": "support", "strategy": "single", "scorer": {"id": "exact_match"},
            "revision": 0, "concurrency": 1, "draw_concurrency": 1, "stopped": stopped,
            "rows": rows,
            "totals": {
                "items": 1, "run": 1, "accepted": 0, "not_run": 0, "failed": 0,
                "mean_score": 0.0, "usage": {"input_tokens": 1, "output_tokens": 0},
            },
        }))
        .unwrap()
    }

    #[test]
    fn a_faulted_item_has_no_fair_score() {
        let row = json!({
            "item": 0, "status": "completed", "verdict": {"reject": "no"},
            "accepted": false, "draws": 1, "usage": {"input_tokens": 1, "output_tokens": 0},
        });
        let fair = |row: &serde_json::Value, stopped| fair_score(&sweep(&json!([row]), stopped));
        assert_eq!(fair(&row, "completed"), Ok(score(0.0)), "a wrong answer");
        assert!(fair(&row, "config_changed").is_err());
        for (key, value) in [
            ("faulted", json!(true)),
            ("status", json!("failed")),
            ("verdict", json!(null)),
        ] {
            let mut bad = row.clone();
            bad[key] = value;
            assert!(fair(&bad, "completed").is_err(), "{key}");
        }
    }

    proptest! {
        /// The kernel agrees with the order of the scores and the sizes.
        #[test]
        fn the_kernel_keeps_a_gain_or_a_shorter_tie(
            base in -4_i32..4,
            candidate in -4_i32..4,
            base_len in 0_u64..4,
            candidate_len in 0_u64..4,
        ) {
            let (from, to) = (f64::from(base) / 3.0, f64::from(candidate) / 3.0);
            let kept = holdout_keeps(
                score(from).order_key(),
                score(to).order_key(),
                base_len,
                candidate_len,
            );
            prop_assert_eq!(kept, (to, base_len) > (from, candidate_len));
        }
    }
}
