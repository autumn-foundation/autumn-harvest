//! The recorded profile read of a durable agent (issue #2372).
//!
//! A run reads its profile once, through the activity `agent_profile`. A
//! `Control::ReloadProfile` reads it again, then ends the run. With
//! an overlay store, each op also reads the active overlay, through the
//! activity `agent_profile_overlay`. History records both results, so a
//! replay never reads the store. The design is in
//! `docs/design/DESIGN-2372.md`.

use serde::{Deserialize, Serialize};

use super::AgentProfile;
use super::overlay::{ProfileOverlay, apply};
use super::overlay_store::{OverlayStoreError, OverlayVersion};
use crate::harness::{AgentHarness, truncate};
use crate::mesh::MAX_NAME_LEN;
use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString};

/// One recorded profile read.
///
/// The profile fields sit at the top level, so a run result that an older
/// worker recorded still decodes. Such a result has no version and no
/// store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileRead {
    /// The profile. An op read holds the profile with the overlay applied.
    #[serde(flatten)]
    pub profile: AgentProfile,
    /// The overlay version that the profile holds. `None` is the bare
    /// profile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_version: Option<OverlayVersion>,
    /// Whether the harness has an overlay store. A run read sets it. Each
    /// op of the run then reads its overlay.
    #[serde(default, skip_serializing_if = "crate::types::is_false")]
    pub overlay_store: bool,
}

impl ProfileRead {
    /// A read of the bare `profile`.
    #[must_use]
    pub const fn bare(profile: AgentProfile) -> Self {
        Self {
            profile,
            overlay_version: None,
            overlay_store: false,
        }
    }
}

/// The input of the op read: the kind, and the profile of the run.
///
/// The read applies the overlay to the run profile. So a field that the
/// overlay does not set keeps its run value, also after a deploy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlayRead {
    /// The agent kind.
    pub kind: String,
    /// The profile that the run read recorded.
    pub profile: AgentProfile,
    /// The stored version to apply in place of the active one (issue
    /// #3099). `None` reads the active version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<OverlayVersion>,
}

/// The profile of one op: `base` with no version, or the applied profile
/// of the active version.
///
/// An active version that does not apply is an error that names the
/// version. So an op never runs on `base` while a version is active.
/// `formal/verus/src/agent_profile_read.rs` proves it.
pub(crate) fn op_profile<P, V, E>(
    base: P,
    active: Option<(V, Result<P, E>)>,
) -> Result<(P, Option<V>), (V, E)> {
    match active {
        None => Ok((base, None)),
        Some((version, Ok(applied))) => Ok((applied, Some(version))),
        Some((version, Err(err))) => Err((version, err)),
    }
}

/// The profile of the rest of a reload op, and the error of a failed read.
///
/// A good read replaces `current`, and the run then ends at a checkpoint. A
/// failed read keeps `current`, so a failed reload never drops a working
/// profile. The caller records the error.
/// `formal/verus/src/agent_profile_read.rs` proves it.
pub(crate) fn reloaded<R, E>(current: R, read: Result<R, E>) -> (R, Option<E>) {
    match read {
        Ok(next) => (next, None),
        Err(err) => (current, Some(err)),
    }
}

/// `run` with the fields that an overlay can set taken from `read`.
///
/// Every other field keeps its run value. So an op read never changes the
/// mandate, the peers or the heartbeat of a run.
pub(crate) fn overlaid(run: &AgentProfile, read: &AgentProfile) -> AgentProfile {
    // A new overlay field fails to compile here until this function reads it.
    let ProfileOverlay {
        system: _,
        guardrails: _,
        model: _,
        max_steps: _,
        max_total_tokens: _,
        max_output_tokens: _,
        read_only: _,
        tool_guidance: _,
        skills: _,
    } = ProfileOverlay::default();
    AgentProfile {
        system: read.system.clone(),
        model: read.model.clone(),
        max_steps: read.max_steps,
        max_total_tokens: read.max_total_tokens,
        max_output_tokens: read.max_output_tokens,
        read_only: read.read_only,
        tool_guidance: read.tool_guidance.clone(),
        skills: read.skills.clone(),
        ..run.clone()
    }
}

/// A non-retryable failure of an op read. A retry cannot fix it.
fn refused(class: &str, message: String) -> String {
    ActivityFailure::non_retryable(class, message).into_error_payload()
}

impl AgentHarness {
    /// The run read of `kind`: the bare profile, and whether an overlay
    /// store is installed.
    #[must_use]
    pub fn profile_read(&self, kind: &str) -> Option<ProfileRead> {
        self.agent_profile(kind).map(|profile| ProfileRead {
            overlay_store: self.overlays().is_some(),
            ..ProfileRead::bare(profile)
        })
    }

    /// The op read of `request`: the run profile with the active overlay
    /// applied, and its version (issue #2372).
    ///
    /// A request that names a version reads that version, active or not
    /// (issue #3099). It applies under the same checks.
    ///
    /// With no active version, it returns the run profile and no version.
    /// The version must validate under the harness profile of the kind, as
    /// [`OverlayValidator`](super::overlay_store::OverlayValidator) checks
    /// it. Then it applies to the run profile under the run ceilings. Both
    /// use the ceilings of the refine policy of the kind (issue #2394), with
    /// this harness as the registry. The read takes the policy in the same
    /// activity, so history records both. Under the default policy, a
    /// deploy that narrows a bound or removes a model refuses an old
    /// version. A deploy that changes the profile model refuses only a
    /// version that names a model.
    ///
    /// # Errors
    ///
    /// Returns a non-retryable activity error when the overlay does not
    /// apply. That error names the version. A kind with no harness profile,
    /// a named version that the kind does not have, and a corrupt row also
    /// give a non-retryable error. A store failure gives a retryable error.
    /// So does a worker with no store, because the run read found one.
    /// Another worker can then take the retry.
    pub async fn overlaid_profile(&self, request: &OverlayRead) -> Result<ProfileRead, String> {
        let kind = request.kind.as_str();
        let kind_name = truncate(kind, MAX_NAME_LEN);
        let current = self.agent_profile(kind).ok_or_else(|| {
            refused(
                "UnknownAgentKind",
                format!("no agent profile for the kind {kind_name:?}"),
            )
        })?;
        let Some(store) = self.overlays() else {
            return Err(format!(
                "the run of the kind {kind_name:?} reads overlays, and this worker has no overlay store"
            ));
        };
        let read = |err: OverlayStoreError| match err {
            OverlayStoreError::Backend { message } => {
                format!("the overlay store failed: {message}")
            }
            err => refused("OverlayReadFailed", err.to_string()),
        };
        let active = match request.version {
            None => store.active(kind).await.map_err(read)?,
            Some(version) => Some(
                store
                    .get(kind, version)
                    .await
                    .map_err(read)?
                    .ok_or_else(|| read(OverlayStoreError::UnknownVersion { version }))?,
            ),
        };
        let policy = match active {
            Some(_) => store.policy(kind).await.map_err(read)?.policy,
            None => crate::refine::policy::RefinePolicy::default(),
        };
        let run = &request.profile;
        let active = active.map(|stored| {
            // The version must still validate under this deploy, as a put
            // and an activation check it. Then it applies to the run
            // profile. Both use the policy ceilings of the kind. Under the
            // default policy, each bound is at most the run bound and the
            // deploy bound. A raised policy ceiling lets a bound go above
            // both, as the operator chose (issue #2394).
            let overlay = stored.overlay();
            let ceilings = &policy.ceilings;
            let applied = apply(&current, overlay, &ceilings.resolve(&current), self)
                .and_then(|_| apply(run, overlay, &ceilings.resolve(run), self));
            (stored.version(), applied)
        });
        match op_profile(run.clone(), active) {
            Ok((profile, overlay_version)) => Ok(ProfileRead {
                profile,
                overlay_version,
                overlay_store: true,
            }),
            Err((version, err)) => Err(refused(
                "OverlayRefused",
                format!("the overlay {version} of the kind {kind_name:?} does not apply: {err}"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::mesh::Mandate;
    use crate::skill::SkillText;
    use proptest::prelude::*;
    use serde_json::json;

    #[test]
    fn an_old_run_result_decodes_as_a_bare_read() {
        let profile = AgentProfile::new("support").system("Help.");
        let old = serde_json::to_value(&profile).unwrap();
        let read: ProfileRead = serde_json::from_value(old).unwrap();
        assert_eq!(read, ProfileRead::bare(profile));
    }

    #[test]
    fn a_bare_read_encodes_as_the_old_profile_bytes() {
        let profile = AgentProfile::new("support").max_steps(3);
        assert_eq!(
            serde_json::to_vec(&ProfileRead::bare(profile.clone())).unwrap(),
            serde_json::to_vec(&profile).unwrap(),
        );
    }

    #[test]
    fn a_read_with_a_version_round_trips() {
        let read = ProfileRead {
            profile: AgentProfile::new("support"),
            overlay_version: OverlayVersion::new(2),
            overlay_store: true,
        };
        let value = serde_json::to_value(&read).unwrap();
        assert_eq!(value["overlay_version"], json!(2));
        assert_eq!(value["overlay_store"], json!(true));
        assert_eq!(serde_json::from_value::<ProfileRead>(value).unwrap(), read);
    }

    #[test]
    fn an_old_worker_reads_a_new_result_as_its_profile() {
        let read = ProfileRead {
            profile: AgentProfile::new("support").system("Help."),
            overlay_version: OverlayVersion::new(1),
            overlay_store: true,
        };
        let value = serde_json::to_value(&read).unwrap();
        let old: AgentProfile = serde_json::from_value(value).unwrap();
        assert_eq!(old, read.profile);
    }

    #[test]
    fn the_projection_takes_only_the_overlay_fields() {
        let run = AgentProfile::new("support")
            .system("run")
            .mandate(Mandate::new("support").peers(["desk"]))
            .tenant("acme")
            .max_ops_per_run(5)
            .window(9);
        let mut read = AgentProfile::new("support")
            .system("read")
            .model("m2")
            .max_steps(3)
            .max_total_tokens(70)
            .read_only()
            .tool_guidance("lookup", "Look it up.")
            .skill("refund", SkillText::new("Pay.", "Check first."))
            .tenant("other")
            .window(1);
        read.max_output_tokens = Some(40);
        let out = overlaid(&run, &read);
        assert_eq!(out.system, read.system);
        assert_eq!(out.model, read.model);
        assert_eq!(out.max_steps, 3);
        assert_eq!(out.max_total_tokens, Some(70));
        assert_eq!(out.max_output_tokens, Some(40));
        assert!(out.read_only);
        assert_eq!(out.tool_guidance, read.tool_guidance);
        assert_eq!(out.skills, read.skills);
        assert_eq!(out.mandate, run.mandate);
        assert_eq!(out.tenant, run.tenant);
        assert_eq!(out.max_ops_per_run, run.max_ops_per_run);
        assert_eq!(out.window, run.window);
    }

    /// A model that no read calls.
    #[derive(Debug)]
    struct NoModel;

    impl crate::model::AgentModel for NoModel {
        fn chat<'a>(
            &'a self,
            _request: &'a crate::model::ChatRequest,
        ) -> crate::model::BoxFuture<'a, Result<crate::model::ChatResponse, crate::AgentError>>
        {
            Box::pin(async { Err(crate::AgentError::new(crate::ErrorKind::Provider, "unused")) })
        }
    }

    /// A validator that takes every overlay, so a test can store any one.
    struct TakeAll;

    impl crate::OverlayValidator for TakeAll {
        fn validate(
            &self,
            _kind: &str,
            _overlay: &ProfileOverlay,
            _policy: &crate::refine::policy::RefinePolicy,
        ) -> Result<(), OverlayStoreError> {
            Ok(())
        }
    }

    /// A harness with the profile `current`, and a store whose active
    /// version is `overlay`.
    async fn deployed(current: AgentProfile, overlay: &ProfileOverlay) -> AgentHarness {
        let store = crate::InMemoryOverlayStore::new(std::sync::Arc::new(TakeAll));
        let version = crate::ProfileOverlayStore::put(
            &store,
            "support",
            overlay,
            crate::Provenance::operator("ops"),
        )
        .await
        .unwrap();
        crate::ProfileOverlayStore::activate(
            &store,
            "support",
            version,
            None,
            crate::Provenance::operator("ops"),
        )
        .await
        .unwrap();
        AgentHarness::new(std::sync::Arc::new(NoModel))
            .agent(current)
            .overlay_store(std::sync::Arc::new(store))
    }

    fn request(profile: AgentProfile) -> OverlayRead {
        OverlayRead {
            kind: "support".to_owned(),
            profile,
            version: None,
        }
    }

    #[tokio::test]
    async fn a_worker_with_no_store_retries_and_never_runs_bare() {
        let profile = AgentProfile::new("support");
        let harness = AgentHarness::new(std::sync::Arc::new(NoModel)).agent(profile.clone());
        let err = harness
            .overlaid_profile(&request(profile))
            .await
            .unwrap_err();
        assert!(err.contains("no overlay store"), "{err}");
        assert!(
            !err.contains("non_retryable"),
            "a retry can reach another worker: {err}"
        );
    }

    #[tokio::test]
    async fn a_wider_deploy_never_widens_the_run_profile() {
        let run = AgentProfile::new("support").max_steps(20).read_only();
        let current = AgentProfile::new("support").max_steps(50);
        let guardrails = ProfileOverlay {
            guardrails: Some("Be brief.".to_owned()),
            ..ProfileOverlay::default()
        };
        let harness = deployed(current, &guardrails).await;
        let read = harness.overlaid_profile(&request(run)).await.unwrap();
        assert_eq!(read.overlay_version, OverlayVersion::new(1));
        assert_eq!(read.profile.max_steps, 20);
        assert!(read.profile.read_only);
        assert!(read.profile.system.unwrap().contains("Be brief."));
    }

    #[tokio::test]
    async fn a_narrower_deploy_refuses_an_old_version_by_name() {
        let run = AgentProfile::new("support").max_steps(50);
        let current = AgentProfile::new("support").max_steps(20);
        let steps = ProfileOverlay {
            max_steps: Some(40),
            ..ProfileOverlay::default()
        };
        let harness = deployed(current, &steps).await;
        let err = harness.overlaid_profile(&request(run)).await.unwrap_err();
        assert!(err.contains("v1") && err.contains("max_steps"), "{err}");
    }

    #[tokio::test]
    async fn a_model_deploy_keeps_a_version_that_names_no_model() {
        let run = AgentProfile::new("support").model("m1");
        let current = AgentProfile::new("support").model("m2");
        let guardrails = ProfileOverlay {
            guardrails: Some("Be brief.".to_owned()),
            ..ProfileOverlay::default()
        };
        let harness = deployed(current, &guardrails).await;
        let read = harness.overlaid_profile(&request(run)).await.unwrap();
        assert_eq!(read.overlay_version, OverlayVersion::new(1));
        assert_eq!(read.profile.model.as_deref(), Some("m1"), "the run model");
    }

    #[tokio::test]
    async fn a_version_that_clears_read_only_never_widens_the_run() {
        let run = AgentProfile::new("support").read_only();
        let writable = ProfileOverlay {
            read_only: Some(false),
            ..ProfileOverlay::default()
        };
        let harness = deployed(AgentProfile::new("support"), &writable).await;
        let err = harness.overlaid_profile(&request(run)).await.unwrap_err();
        assert!(err.contains("v1") && err.contains("read_only"), "{err}");
    }

    #[tokio::test]
    async fn a_named_version_applies_in_place_of_the_active_one() {
        let guarded = |text: &str| ProfileOverlay {
            guardrails: Some(text.to_owned()),
            ..ProfileOverlay::default()
        };
        let harness = deployed(AgentProfile::new("support"), &guarded("Active.")).await;
        let store = harness.overlays().unwrap();
        let candidate = store
            .put(
                "support",
                &guarded("Candidate."),
                crate::Provenance::operator("ops"),
            )
            .await
            .unwrap();
        let named = |version| OverlayRead {
            version,
            ..request(AgentProfile::new("support"))
        };
        let read = harness
            .overlaid_profile(&named(Some(candidate)))
            .await
            .unwrap();
        assert_eq!(read.overlay_version, Some(candidate));
        assert!(read.profile.system.unwrap().contains("Candidate."));
        let missing = named(OverlayVersion::new(9));
        let err = harness.overlaid_profile(&missing).await.unwrap_err();
        assert!(err.contains("no overlay version v9"), "{err}");
    }

    #[tokio::test]
    async fn a_named_version_applies_under_the_ceilings() {
        let steps = ProfileOverlay {
            max_steps: Some(40),
            ..ProfileOverlay::default()
        };
        let harness = deployed(AgentProfile::new("support").max_steps(20), &steps).await;
        let named = OverlayRead {
            version: OverlayVersion::new(1),
            ..request(AgentProfile::new("support").max_steps(20))
        };
        let err = harness.overlaid_profile(&named).await.unwrap_err();
        assert!(err.contains("v1") && err.contains("max_steps"), "{err}");
    }

    #[tokio::test]
    async fn no_active_version_reads_the_run_profile() {
        let run = AgentProfile::new("support").system("run");
        let store = crate::InMemoryOverlayStore::new(std::sync::Arc::new(TakeAll));
        let harness = AgentHarness::new(std::sync::Arc::new(NoModel))
            .agent(AgentProfile::new("support").system("current"))
            .overlay_store(std::sync::Arc::new(store));
        let read = harness
            .overlaid_profile(&request(run.clone()))
            .await
            .unwrap();
        assert_eq!(read.overlay_version, None);
        assert_eq!(read.profile, run);
    }

    #[test]
    fn a_good_reload_replaces_the_run() {
        assert_eq!(reloaded("old", Ok::<_, &str>("new")), ("new", None));
    }

    #[test]
    fn a_failed_reload_keeps_the_run_and_names_the_error() {
        assert_eq!(reloaded("old", Err("gone")), ("old", Some("gone")));
    }

    proptest! {
        /// The reload kernel agrees with the Verus spec on every input.
        #[test]
        fn the_reload_kernel_never_drops_the_run(
            current in any::<u8>(),
            read in any::<Result<u8, u8>>(),
        ) {
            let out = reloaded(current, read);
            match read {
                Ok(next) => prop_assert_eq!(out, (next, None)),
                Err(err) => prop_assert_eq!(out, (current, Some(err))),
            }
        }

        /// The engine kernel agrees with the Verus spec on every input.
        #[test]
        fn the_kernel_never_runs_bare_under_a_version(
            base in any::<u8>(),
            active in proptest::option::of((any::<u64>(), any::<Result<u8, u8>>())),
        ) {
            let out = op_profile(base, active);
            match active {
                None => prop_assert_eq!(out, Ok((base, None))),
                Some((version, Ok(applied))) => {
                    prop_assert_eq!(out, Ok((applied, Some(version))));
                }
                Some((version, Err(err))) => prop_assert_eq!(out, Err((version, err))),
            }
        }
    }
}
