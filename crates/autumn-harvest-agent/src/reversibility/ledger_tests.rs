//! The code tokens of the write ledger (issue #3071).
//!
//! Each test that lists the variants of an enum also matches on them with
//! no wildcard. So a new variant fails the build until it gets a code.

use std::collections::BTreeSet;

use autumn_harvest::write_ledger::{
    LedgerCode, LedgerTag, MAX_LEDGER_TAGS, OUTCOME_AWAITING_AUTHORIZATION, OUTCOME_EFFECT,
    OUTCOME_NO_EFFECT, OUTCOME_UNKNOWN,
};
use serde::Serialize;
use serde_json::{Value, json};

use super::ledger::{
    basis_code, cause_code, compensation_tag, effect_tag, effect_tags, ledger_class,
    ledger_unknown, outcome_code, residue_tag, residue_tags, reversibility_code, scope_code,
    violation_code, violation_codes, waiver_code,
};
use crate::reversibility::{
    Basis, CallClass, CompensationStatus, IrreversibleEffect, OutcomeKind, Residue, Reversibility,
    UnknownCause, UnknownOutcome, Violation, Waiver,
};
use crate::tool::ToolEffect;

/// The wire name of a unit variant, or the `kind` tag of a tagged one.
fn wire_name<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value).unwrap() {
        Value::String(text) => text,
        Value::Object(map) => map["kind"].as_str().unwrap().to_owned(),
        other => panic!("no wire name in {other}"),
    }
}

fn code(text: &str) -> LedgerCode {
    LedgerCode::new(text).unwrap()
}

fn scopes() -> Vec<ToolEffect> {
    let all = vec![
        ToolEffect::ReadOnly,
        ToolEffect::Internal,
        ToolEffect::Write,
        ToolEffect::External,
    ];
    for scope in &all {
        match scope {
            ToolEffect::ReadOnly
            | ToolEffect::Internal
            | ToolEffect::Write
            | ToolEffect::External => {}
        }
    }
    all
}

fn classes() -> Vec<Reversibility> {
    let all = vec![
        Reversibility::Clean,
        Reversibility::Residue,
        Reversibility::Irreversible,
        Reversibility::Unknown,
    ];
    for class in &all {
        match class {
            Reversibility::Clean
            | Reversibility::Residue
            | Reversibility::Irreversible
            | Reversibility::Unknown => {}
        }
    }
    all
}

fn bases() -> Vec<Basis> {
    let all = vec![
        Basis::HarnessVerified,
        Basis::CapabilityDerived,
        Basis::Probed {
            evidence: "probe.v1".to_owned(),
        },
        Basis::Declared,
        Basis::Unknown,
    ];
    for basis in &all {
        match basis {
            Basis::HarnessVerified
            | Basis::CapabilityDerived
            | Basis::Probed { .. }
            | Basis::Declared
            | Basis::Unknown => {}
        }
    }
    all
}

fn outcomes() -> Vec<OutcomeKind> {
    let all = vec![
        OutcomeKind::NoEffect,
        OutcomeKind::Effect,
        OutcomeKind::Unknown,
        OutcomeKind::AwaitingAuthorization,
        OutcomeKind::Other,
    ];
    for kind in &all {
        match kind {
            OutcomeKind::NoEffect
            | OutcomeKind::Effect
            | OutcomeKind::Unknown
            | OutcomeKind::AwaitingAuthorization
            | OutcomeKind::Other => {}
        }
    }
    all
}

fn causes() -> Vec<UnknownCause> {
    let all = vec![
        UnknownCause::Timeout,
        UnknownCause::ToolError,
        UnknownCause::Rerun,
        UnknownCause::Interrupted,
        UnknownCause::Other,
    ];
    for cause in &all {
        match cause {
            UnknownCause::Timeout
            | UnknownCause::ToolError
            | UnknownCause::Rerun
            | UnknownCause::Interrupted
            | UnknownCause::Other => {}
        }
    }
    all
}

fn violations() -> Vec<Violation> {
    let all = vec![
        Violation::PreconditionEcho,
        Violation::LateExpiry,
        Violation::TokenRefused,
        Violation::Unknown,
    ];
    for violation in &all {
        match violation {
            Violation::PreconditionEcho
            | Violation::LateExpiry
            | Violation::TokenRefused
            | Violation::Unknown => {}
        }
    }
    all
}

fn residues() -> Vec<Residue> {
    let code = || "swarm.lease".to_owned();
    let all = vec![
        Residue::Observation { code: code() },
        Residue::Interleaving { code: code() },
        Residue::Capture { code: code() },
        Residue::Capability { code: code() },
        Residue::SideChannel { code: code() },
        Residue::Unknown,
    ];
    for residue in &all {
        match residue {
            Residue::Observation { .. }
            | Residue::Interleaving { .. }
            | Residue::Capture { .. }
            | Residue::Capability { .. }
            | Residue::SideChannel { .. }
            | Residue::Unknown => {}
        }
    }
    all
}

fn effects() -> Vec<IrreversibleEffect> {
    let all = vec![
        IrreversibleEffect::Delivered {
            code: "smtp".to_owned(),
        },
        IrreversibleEffect::Unknown,
    ];
    for effect in &all {
        match effect {
            IrreversibleEffect::Delivered { .. } | IrreversibleEffect::Unknown => {}
        }
    }
    all
}

fn statuses() -> Vec<CompensationStatus> {
    let all = vec![
        CompensationStatus::Restored,
        CompensationStatus::AlreadyRestored,
        CompensationStatus::Fenced,
        CompensationStatus::NotLanded,
        CompensationStatus::Expired,
        CompensationStatus::Conflict,
        CompensationStatus::Erased,
        CompensationStatus::NeedsAuthorization,
        CompensationStatus::Refused {
            code: "durable_agent".to_owned(),
        },
        CompensationStatus::Unsupported,
        CompensationStatus::InDoubt,
        CompensationStatus::Unknown,
    ];
    for status in &all {
        match status {
            CompensationStatus::Restored
            | CompensationStatus::AlreadyRestored
            | CompensationStatus::Fenced
            | CompensationStatus::NotLanded
            | CompensationStatus::Expired
            | CompensationStatus::Conflict
            | CompensationStatus::Erased
            | CompensationStatus::NeedsAuthorization
            | CompensationStatus::Refused { .. }
            | CompensationStatus::Unsupported
            | CompensationStatus::InDoubt
            | CompensationStatus::Unknown => {}
        }
    }
    all
}

fn waivers() -> Vec<Waiver> {
    let native: Waiver = serde_json::from_value(json!({
        "kind": "native", "tool": "fs_write", "scope": "write", "class": "residue",
        "sources": ["run"], "expires_at": null
    }))
    .unwrap();
    let mcp: Waiver = serde_json::from_value(json!({
        "kind": "mcp", "server": "s", "tool": "t", "entry_digest": "sha256:00",
        "scope": "external", "class": "irreversible", "sources": ["run"], "expires_at": null
    }))
    .unwrap();
    let all = vec![native, mcp, Waiver::Unknown];
    for waiver in &all {
        match waiver {
            Waiver::Native { .. } | Waiver::Mcp { .. } | Waiver::Unknown => {}
        }
    }
    all
}

/// Check that `codes` are valid ledger codes, equal the wire names, and
/// differ from each other.
fn assert_codes(codes: &[(&str, String)]) {
    let mut seen = BTreeSet::new();
    for (code, wire) in codes {
        assert!(LedgerCode::new(code).is_ok(), "{code}");
        assert_eq!(*code, wire.as_str());
        assert!(seen.insert(*code), "duplicate code {code}");
    }
}

#[test]
fn every_agent_variant_maps_to_its_wire_name() {
    assert_codes(
        &scopes()
            .iter()
            .map(|scope| (scope_code(*scope).as_str(), wire_name(scope)))
            .collect::<Vec<_>>(),
    );
    let class_codes: Vec<_> = classes()
        .iter()
        .map(|class| (reversibility_code(*class), wire_name(class)))
        .collect();
    assert_codes(
        &class_codes
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    let basis_codes: Vec<_> = bases()
        .iter()
        .map(|basis| (basis_code(basis), wire_name(basis)))
        .collect();
    assert_codes(
        &basis_codes
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    let outcome_codes: Vec<_> = outcomes()
        .iter()
        .map(|kind| (outcome_code(*kind), wire_name(kind)))
        .collect();
    assert_codes(
        &outcome_codes
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    let cause_codes: Vec<_> = causes()
        .iter()
        .map(|cause| (cause_code(*cause), wire_name(cause)))
        .collect();
    assert_codes(
        &cause_codes
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    let violation_list: Vec<_> = violations()
        .iter()
        .map(|violation| (violation_code(*violation), wire_name(violation)))
        .collect();
    assert_codes(
        &violation_list
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    let waiver_list: Vec<_> = waivers()
        .iter()
        .map(|waiver| (waiver_code(waiver), wire_name(waiver)))
        .collect();
    assert_codes(
        &waiver_list
            .iter()
            .map(|(code, wire)| (code.as_str(), wire.clone()))
            .collect::<Vec<_>>(),
    );
    for residue in residues() {
        let tag = residue_tag(&residue);
        assert_eq!(tag.kind.as_str(), wire_name(&residue));
        assert_eq!(
            tag.code.as_ref().map(LedgerCode::as_str),
            residue.code(),
            "{residue:?}"
        );
    }
    for effect in effects() {
        let tag = effect_tag(&effect);
        assert_eq!(tag.kind.as_str(), wire_name(&effect));
        assert_eq!(tag.code.as_ref().map(LedgerCode::as_str), effect.code());
    }
    let mut status_kinds = BTreeSet::new();
    for status in statuses() {
        let tag = compensation_tag(&status);
        assert_eq!(tag.kind.as_str(), wire_name(&status));
        assert!(status_kinds.insert(tag.kind.clone()), "{status:?}");
        let expected = match &status {
            CompensationStatus::Refused { code } => Some(code.as_str()),
            _ => None,
        };
        assert_eq!(tag.code.as_ref().map(LedgerCode::as_str), expected);
    }
}

#[test]
fn the_outcome_codes_match_the_core_status_codes() {
    assert_eq!(outcome_code(OutcomeKind::Effect).as_str(), OUTCOME_EFFECT);
    assert_eq!(
        outcome_code(OutcomeKind::NoEffect).as_str(),
        OUTCOME_NO_EFFECT
    );
    assert_eq!(outcome_code(OutcomeKind::Unknown).as_str(), OUTCOME_UNKNOWN);
    assert_eq!(
        outcome_code(OutcomeKind::AwaitingAuthorization).as_str(),
        OUTCOME_AWAITING_AUTHORIZATION
    );
}

#[test]
fn a_call_class_maps_every_field_and_drops_the_probe_evidence() {
    let mut class = CallClass::new(
        ToolEffect::External,
        Reversibility::Residue,
        Basis::Probed {
            evidence: "alice@example.com".to_owned(),
        },
    );
    class.retriable = true;
    class.confined = true;
    class.declared = Some(Reversibility::Clean);
    let mapped = ledger_class(&class);
    assert_eq!(mapped.scope, code("external"));
    assert_eq!(mapped.class, code("residue"));
    assert_eq!(mapped.declared, Some(code("clean")));
    assert_eq!(mapped.basis, code("probed"));
    assert!(mapped.retriable);
    assert!(mapped.confined);
    let text = serde_json::to_string(&mapped).unwrap();
    assert!(!text.contains("alice"), "{text}");
    assert!(!text.contains("evidence"), "{text}");

    let plain = ledger_class(&CallClass::new(
        ToolEffect::Write,
        Reversibility::Clean,
        Basis::Declared,
    ));
    assert_eq!(plain.declared, None);
    assert!(!plain.retriable);
    assert!(!plain.confined);
}

#[test]
fn an_unknown_outcome_maps_every_field() {
    let facts = UnknownOutcome {
        cause: UnknownCause::Rerun,
        reconcilable: true,
        attempt: 4,
    };
    let mapped = ledger_unknown(&facts);
    assert_eq!(mapped.cause, code("rerun"));
    assert!(mapped.reconcilable);
    assert_eq!(mapped.attempt, 4);
}

#[test]
fn a_code_that_fails_the_check_keeps_its_kind() {
    for bad in ["Has Space", "a@example.com", "", &"x".repeat(65)] {
        let tag = residue_tag(&Residue::Observation {
            code: bad.to_owned(),
        });
        assert_eq!(tag, LedgerTag::new(code("observation"), None), "{bad:?}");
        let tag = effect_tag(&IrreversibleEffect::Delivered {
            code: bad.to_owned(),
        });
        assert_eq!(tag, LedgerTag::new(code("delivered"), None), "{bad:?}");
        let tag = compensation_tag(&CompensationStatus::Refused {
            code: bad.to_owned(),
        });
        assert_eq!(tag, LedgerTag::new(code("refused"), None), "{bad:?}");
    }
}

#[test]
fn a_list_over_the_cap_keeps_the_first_entries_and_marks_truncation() {
    let mut residue = Vec::new();
    for index in 0..=MAX_LEDGER_TAGS {
        residue.push(Residue::Capture {
            code: format!("c{index}"),
        });
    }
    let (tags, truncated) = residue_tags(&residue);
    assert!(truncated);
    assert_eq!(tags.as_slice().len(), MAX_LEDGER_TAGS);
    assert_eq!(tags.as_slice()[0].code, Some(code("c0")));
    let (tags, truncated) = residue_tags(&residue[..MAX_LEDGER_TAGS]);
    assert!(!truncated);
    assert_eq!(tags.as_slice().len(), MAX_LEDGER_TAGS);

    let effects = vec![IrreversibleEffect::Unknown; MAX_LEDGER_TAGS + 2];
    let (tags, truncated) = effect_tags(&effects);
    assert!(truncated);
    assert_eq!(tags.as_slice().len(), MAX_LEDGER_TAGS);

    let violations = vec![Violation::LateExpiry; MAX_LEDGER_TAGS + 1];
    let (codes, truncated) = violation_codes(&violations);
    assert!(truncated);
    assert_eq!(codes.as_slice().len(), MAX_LEDGER_TAGS);
    let (codes, truncated) = violation_codes(&[]);
    assert!(!truncated);
    assert_eq!(codes.as_slice(), &[] as &[LedgerCode]);
}

// ── Staging (issue #3073) ────────────────────────────────────────────────────

mod staging {
    use std::sync::Arc;

    use autumn_harvest::context::ActivityContext;
    use autumn_harvest::ledger_digest::LedgerRoot;
    use autumn_harvest::write_ledger::{LedgerId, LedgerStep, OUTCOME_UNKNOWN};
    use serde_json::json;

    use super::code;
    use crate::reversibility::ledger::{
        WRITE_PATH_ACTIVITIES, stage_call, stage_compensation, write_ledger_config,
    };
    use crate::reversibility::{
        CallRef, CompensateRequest, Compensated, CompensationStatus, OutcomeKind, Residue,
        UnknownCause, UnknownOutcome, Violation,
    };
    use crate::types::{ToolCallRequest, ToolOutcome};

    fn request() -> ToolCallRequest {
        serde_json::from_value(json!({
            "run_id": "run-1",
            "step": 3,
            "call": {"id": "toolu_01ABC", "name": "send_email", "arguments": {"to": "a"}},
        }))
        .expect("a request")
    }

    fn ctx(enabled: bool) -> ActivityContext {
        let config = write_ledger_config(code("root-1"), LedgerRoot::generate()).expect("config");
        let ctx = ActivityContext::new_test().with_activity_type("agent_tool_call");
        if enabled {
            ctx.with_write_ledger(Some(Arc::new(config)))
        } else {
            ctx
        }
    }

    #[test]
    fn the_config_names_each_write_path_activity() {
        let config = write_ledger_config(code("root-1"), LedgerRoot::generate()).expect("config");
        for name in WRITE_PATH_ACTIVITIES {
            assert!(config.is_write_activity(name), "{name}");
        }
        assert!(!config.is_write_activity("agent_model_turn"));
    }

    #[test]
    fn a_run_with_no_opt_in_stages_nothing() {
        let ctx = ctx(false);
        stage_call(&ctx, &request(), &ToolOutcome::ok("sent"), true);
        assert!(ctx.take_staged_writes().is_none());
    }

    #[test]
    fn a_call_stages_one_entry_with_every_outcome_field() {
        let ctx = ctx(true);
        let mut outcome = ToolOutcome::ok("sent");
        outcome.kind = Some(OutcomeKind::Unknown);
        outcome.unknown = Some(UnknownOutcome {
            cause: UnknownCause::Timeout,
            reconcilable: true,
            attempt: 1,
        });
        outcome.residue = vec![Residue::Unknown; 20];
        outcome.violations = vec![Violation::PreconditionEcho];
        stage_call(&ctx, &request(), &outcome, true);
        let staged = ctx.take_staged_writes().expect("one entry");
        assert_eq!(staged.len(), 1);
        assert!(staged.needs_key(), "a call digests its input and result");
        let entries = staged.into_entries(None);
        let entry = &entries[0];
        assert_eq!(entry.step, LedgerStep::Call);
        assert_eq!(entry.activity_type.as_str(), "agent_tool_call");
        let call = entry.call.as_ref().expect("a call ref");
        assert_eq!(call.execution_id, ctx.execution_id());
        assert_eq!(call.step, 3);
        assert_eq!(call.call_id.as_str(), "toolu_01ABC");
        assert_eq!(
            entry.tool.as_ref().map(LedgerId::as_str),
            Some("send_email")
        );
        assert_eq!(entry.outcome, Some(code(OUTCOME_UNKNOWN)));
        assert!(entry.unknown.is_some());
        assert_eq!(entry.residue.as_slice().len(), 16);
        assert_eq!(entry.violations.as_slice().len(), 1);
        assert!(entry.truncated, "20 residues fill 16 slots");
        assert!(entry.waiver.is_none(), "the activity input holds no waiver");
    }

    /// A model that the call path never asks.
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

    /// A harness with one tool, `send_email`.
    fn harness() -> crate::AgentHarness {
        let tool = crate::tool::FnTool::new("send_email", "send", json!({}), |_| async {
            Ok(json!("sent"))
        });
        crate::AgentHarness::new(Arc::new(NoModel)).tool(Arc::new(tool))
    }

    /// A name that the model makes up can hold personal data, and erasure
    /// never reaches a ledger row. So a call to an unknown tool records no
    /// tool name.
    #[tokio::test]
    async fn an_unknown_tool_name_is_never_recorded() {
        let ctx = ctx(true);
        let mut request = request();
        request.call.name = "Jane_Doe_DOB_1980-02-03".to_owned();
        crate::workflow::tool_call_in(&harness(), &ctx, request)
            .await
            .expect("an outcome");
        let entries = ctx.take_staged_writes().expect("staged").into_entries(None);
        assert_eq!(entries.len(), 1, "the resolved call still has its row");
        assert!(entries[0].tool.is_none(), "{:?}", entries[0].tool);
    }

    /// A call outside the mandate records no tool name either.
    #[tokio::test]
    async fn a_tool_outside_the_mandate_is_never_recorded() {
        let ctx = ctx(true);
        let mut request = request();
        request.allowed_tools = Some(std::collections::BTreeSet::new());
        crate::workflow::tool_call_in(&harness(), &ctx, request)
            .await
            .expect("an outcome");
        let entries = ctx.take_staged_writes().expect("staged").into_entries(None);
        assert!(entries[0].tool.is_none(), "{:?}", entries[0].tool);
    }

    /// A known tool keeps its name.
    #[tokio::test]
    async fn a_known_tool_name_is_recorded() {
        let ctx = ctx(true);
        crate::workflow::tool_call_in(&harness(), &ctx, request())
            .await
            .expect("an outcome");
        let entries = ctx.take_staged_writes().expect("staged").into_entries(None);
        assert_eq!(
            entries[0].tool.as_ref().map(LedgerId::as_str),
            Some("send_email")
        );
    }

    #[test]
    fn a_call_id_that_fails_the_check_keeps_the_rest_of_the_entry() {
        let ctx = ctx(true);
        let mut request = request();
        request.call.id = "id with spaces".to_owned();
        stage_call(&ctx, &request, &ToolOutcome::ok("sent"), true);
        let entries = ctx.take_staged_writes().expect("staged").into_entries(None);
        assert!(entries[0].call.is_none());
        assert_eq!(
            entries[0].tool.as_ref().map(LedgerId::as_str),
            Some("send_email")
        );
    }

    #[test]
    fn a_compensation_stages_refs_and_codes_only() {
        let ctx = ctx(true).with_activity_type("agent_tool_compensate");
        let exec = autumn_harvest::ExecutionId::new();
        let request = CompensateRequest::new(
            exec.to_string(),
            CallRef::new(exec.to_string(), 2, "toolu_09"),
        );
        stage_compensation(
            &ctx,
            &request,
            &Compensated::new(CompensationStatus::Restored),
        );
        let staged = ctx.take_staged_writes().expect("one entry");
        assert!(!staged.needs_key(), "a compensation creates no key");
        let entries = staged.into_entries(None);
        assert_eq!(entries[0].step, LedgerStep::Compensation);
        let call = entries[0].call.as_ref().expect("a call ref");
        assert_eq!(call.execution_id, exec);
        assert_eq!(call.step, 2);
        let tag = entries[0].compensation.as_ref().expect("a status");
        assert_eq!(tag.kind.as_str(), "restored");
    }
}
