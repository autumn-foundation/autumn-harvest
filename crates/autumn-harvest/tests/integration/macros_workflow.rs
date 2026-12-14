#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;

#[workflow]
async fn test_workflow(_ctx: &WorkflowContext, _input: String) -> Result<String, String> {
    Ok("done".into())
}

#[workflow(execution_timeout = "24h")]
async fn billing_reconciliation(_ctx: &WorkflowContext, _run_date: String) -> Result<(), String> {
    Ok(())
}

#[workflow(execution_timeout = "30m")]
async fn quick_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(concurrency(key = "input.doc_id", limit = 1, on_conflict = "cancel_running"))]
async fn latest_wins_workflow(_ctx: &WorkflowContext, _input: String) -> Result<String, String> {
    Ok(String::new())
}

#[workflow(concurrency(key = "input.doc_id", limit = 3, on_conflict = "defer"))]
async fn explicit_defer_workflow(_ctx: &WorkflowContext, _input: String) -> Result<String, String> {
    Ok(String::new())
}

#[workflow(concurrency(key = "input.tenant_id", limit = 10))]
async fn concurrency_workflow(_ctx: &WorkflowContext, _input: String) -> Result<String, String> {
    Ok("done".into())
}

// Issue #617: chain-scoped lifetime cap attribute + per-run execution_timeout.
#[workflow(execution_timeout = "30m", chain_execution_timeout = "7d")]
async fn long_poller(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[test]
fn workflow_chain_execution_timeout_attribute_parses(/* issue #617 */) {
    let info = __autumn_workflow_info_long_poller();
    assert_eq!(info.name, "long_poller");
    // The per-run and chain caps are independent.
    assert_eq!(
        info.execution_timeout,
        Some(std::time::Duration::from_mins(30)),
        "execution_timeout = '30m'"
    );
    let chain = info
        .chain_execution_timeout
        .expect("chain_execution_timeout = '7d' must produce Some(...)");
    assert_eq!(
        chain,
        std::time::Duration::from_hours(168),
        "7d = 604800 seconds"
    );
}

#[test]
fn workflow_without_chain_attribute_has_none() {
    let info = __autumn_workflow_info_test_workflow();
    assert!(
        info.chain_execution_timeout.is_none(),
        "no chain_execution_timeout attribute → None (issue #617)"
    );
}

#[test]
fn workflow_info_with_chain_execution_timeout_builder_sets_field() {
    // Issue #617: fluent builder parity with `with_execution_timeout`.
    let info = __autumn_workflow_info_test_workflow()
        .with_chain_execution_timeout(std::time::Duration::from_secs(3_600));
    assert_eq!(
        info.chain_execution_timeout,
        Some(std::time::Duration::from_secs(3_600))
    );
}

#[test]
fn workflow_companion_exists_and_returns_info() {
    let info = __autumn_workflow_info_test_workflow();
    assert_eq!(info.name, "test_workflow");
    assert!(
        info.execution_timeout.is_none(),
        "no execution_timeout attribute → None"
    );
    assert!(
        info.concurrency.is_none(),
        "plain workflow should have no concurrency policy"
    );
}

#[test]
fn workflow_execution_timeout_attribute_24h() {
    let info = __autumn_workflow_info_billing_reconciliation();
    assert_eq!(info.name, "billing_reconciliation");
    let timeout = info
        .execution_timeout
        .expect("execution_timeout = '24h' must produce Some(...)");
    assert_eq!(
        timeout,
        std::time::Duration::from_hours(24),
        "24h = 86400 seconds"
    );
}

#[test]
fn workflow_execution_timeout_attribute_30m() {
    let info = __autumn_workflow_info_quick_workflow();
    assert_eq!(info.name, "quick_workflow");
    let timeout = info
        .execution_timeout
        .expect("execution_timeout = '30m' must produce Some(...)");
    assert_eq!(
        timeout,
        std::time::Duration::from_mins(30),
        "30m = 1800 seconds"
    );
}

#[test]
fn workflow_concurrency_macro_sets_policy() {
    let info = __autumn_workflow_info_concurrency_workflow();
    assert_eq!(info.name, "concurrency_workflow");
    let policy = info
        .concurrency
        .expect("concurrency workflow must have a policy");
    assert_eq!(policy.key_expr, "input.tenant_id");
    assert_eq!(policy.limit, 10);
    // Issue #811 AC1: omitting `on_conflict` keeps today's defer behaviour.
    assert_eq!(
        policy.on_conflict,
        autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
        "a policy that omits on_conflict must default to Defer, so every \
         pre-#811 workflow is byte-for-byte unchanged"
    );
}

#[test]
fn workflow_concurrency_macro_parses_cancel_running() {
    // Issue #811 AC1: the attribute parses and attaches the latest-wins
    // strategy to the registered `WorkflowInfo`.
    let info = __autumn_workflow_info_latest_wins_workflow();
    assert_eq!(info.name, "latest_wins_workflow");
    let policy = info
        .concurrency
        .expect("latest-wins workflow must have a policy");
    assert_eq!(policy.key_expr, "input.doc_id");
    assert_eq!(policy.limit, 1);
    assert_eq!(
        policy.on_conflict,
        autumn_harvest::concurrency::ConcurrencyOnConflict::CancelRunning
    );
    assert!(policy.on_conflict.is_cancel_running());
}

#[test]
fn workflow_concurrency_macro_parses_explicit_defer() {
    // An explicit `on_conflict = "defer"` must resolve to the same policy as
    // omitting it. The attribute is additive. It never changes the meaning of
    // the other fields.
    let info = __autumn_workflow_info_explicit_defer_workflow();
    let policy = info
        .concurrency
        .expect("explicit-defer workflow must have a policy");
    assert_eq!(policy.key_expr, "input.doc_id");
    assert_eq!(policy.limit, 3);
    assert_eq!(
        policy.on_conflict,
        autumn_harvest::concurrency::ConcurrencyOnConflict::Defer
    );
    assert!(!policy.on_conflict.is_cancel_running());
}

#[workflow(
    owner = "billing",
    runbook = "https://wiki.acme.com/runbook",
    severity = "sev2"
)]
async fn metadata_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[test]
fn workflow_metadata_attributes() {
    let info = __autumn_workflow_info_metadata_workflow();
    assert_eq!(info.owner, Some("billing"));
    assert_eq!(info.runbook_url, Some("https://wiki.acme.com/runbook"));
    assert_eq!(info.severity, Some("sev2"));
}

// ── MCP tool exposure opt-in (issue #597) ─────────────────────────────────────

#[workflow(mcp)]
async fn mcp_bare_workflow(_ctx: &WorkflowContext, _input: String) -> Result<String, String> {
    Ok("done".into())
}

#[workflow(mcp = true)]
async fn mcp_eq_true_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(mcp = false)]
async fn mcp_eq_false_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(mcp, description = "an MCP-exposed workflow")]
async fn mcp_with_description_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[test]
fn workflow_mcp_bare_flag_sets_true() {
    let info = __autumn_workflow_info_mcp_bare_workflow();
    assert!(
        info.mcp,
        "#[workflow(mcp)] must set WorkflowInfo.mcp = true"
    );
}

#[test]
fn workflow_mcp_eq_true_sets_true() {
    let info = __autumn_workflow_info_mcp_eq_true_workflow();
    assert!(info.mcp, "#[workflow(mcp = true)] must set mcp = true");
}

#[test]
fn workflow_mcp_eq_false_sets_false() {
    let info = __autumn_workflow_info_mcp_eq_false_workflow();
    assert!(!info.mcp, "#[workflow(mcp = false)] must set mcp = false");
}

#[test]
fn workflow_mcp_defaults_to_false() {
    let info = __autumn_workflow_info_test_workflow();
    assert!(
        !info.mcp,
        "workflows without the mcp attribute must default to mcp = false"
    );
}

#[test]
fn workflow_mcp_composes_with_other_attributes() {
    let info = __autumn_workflow_info_mcp_with_description_workflow();
    assert!(info.mcp);
    assert_eq!(info.description, Some("an MCP-exposed workflow"));
}

// ── MCP export hints (issue #3064) ───────────────────────────────────────────

#[workflow(mcp, reversibility = "residue")]
async fn mcp_residue_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(reversibility = "clean", additive_only, idempotent = true, mcp)]
async fn mcp_all_hints_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(
    mcp,
    reversibility = "irreversible",
    additive_only = false,
    idempotent = false
)]
async fn mcp_explicit_false_hints_workflow(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[test]
fn workflow_mcp_hints_default_to_nothing() {
    for info in [
        __autumn_workflow_info_test_workflow(),
        __autumn_workflow_info_mcp_bare_workflow(),
        __autumn_workflow_info_mcp_eq_false_workflow(),
    ] {
        assert_eq!(
            info.mcp_hints,
            autumn_harvest::McpHints::DEFAULT,
            "{}",
            info.name
        );
        assert!(info.mcp_hints.is_default());
    }
}

#[test]
fn workflow_mcp_reversibility_sets_only_the_class() {
    let info = __autumn_workflow_info_mcp_residue_workflow();
    assert!(info.mcp);
    assert_eq!(
        info.mcp_hints.reversibility,
        Some(autumn_harvest::McpReversibility::Residue)
    );
    assert!(
        !info.mcp_hints.additive_only,
        "a class proves no additive-only start"
    );
    assert!(
        !info.mcp_hints.idempotent,
        "a class proves no idempotent start"
    );
}

#[test]
fn workflow_mcp_hints_compose_in_any_order() {
    let info = __autumn_workflow_info_mcp_all_hints_workflow();
    assert!(info.mcp);
    assert_eq!(
        info.mcp_hints,
        autumn_harvest::McpHints::DEFAULT
            .with_reversibility(autumn_harvest::McpReversibility::Clean)
            .with_additive_only(true)
            .with_idempotent(true)
    );

    let explicit = __autumn_workflow_info_mcp_explicit_false_hints_workflow();
    assert_eq!(
        explicit.mcp_hints.reversibility,
        Some(autumn_harvest::McpReversibility::Irreversible)
    );
    assert!(!explicit.mcp_hints.additive_only);
    assert!(!explicit.mcp_hints.idempotent);
}

#[test]
fn workflow_mcp_hints_builder_and_debug() {
    let hints = autumn_harvest::McpHints::DEFAULT.with_idempotent(true);
    let info = __autumn_workflow_info_test_workflow()
        .with_mcp()
        .with_mcp_hints(hints);
    assert_eq!(info.mcp_hints, hints);
    let debug = format!("{info:?}");
    assert!(
        debug.contains("mcp_hints"),
        "Debug must print the hints: {debug}"
    );
    assert!(debug.contains("idempotent: true"), "{debug}");
}

// ── typed workflow failures (issue #767) ──────────────────────────────────────

#[cfg(feature = "testing")]
#[workflow]
async fn wf_typed_fail(_ctx: &WorkflowContext, _in: ()) -> Result<(), WorkflowFailure> {
    Err(WorkflowFailure::new("ValidationRejected", "bad").non_retryable())
}

#[cfg(feature = "testing")]
#[workflow]
async fn wf_string_fail(_ctx: &WorkflowContext, _in: ()) -> Result<(), String> {
    Err("boom".into())
}

/// A custom error enum (AC1): a workflow returning `Result<_, MyErr>` must NOT
/// be false-detected as a `WorkflowFailure` — it routes through `.to_string()`
/// and stays untyped.
#[cfg(feature = "testing")]
#[derive(Debug)]
enum MyErr {
    Boom,
}

#[cfg(feature = "testing")]
impl std::fmt::Display for MyErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Boom => write!(f, "boom-enum"),
        }
    }
}

#[cfg(feature = "testing")]
#[workflow]
async fn wf_enum_fail(_ctx: &WorkflowContext, _in: ()) -> Result<(), MyErr> {
    Err(MyErr::Boom)
}

#[cfg(feature = "testing")]
#[test]
fn workflow_typed_failure_encodes_wire_envelope() {
    let info = __autumn_workflow_info_wf_typed_fail();
    let ctx = WorkflowContext::new_test();
    let result = futures::executor::block_on((info.handler)(
        &ctx,
        autumn_harvest::serde_json::Value::Null,
    ));
    let payload = result.expect_err("workflow returned Err");
    let decoded = autumn_harvest::failure::decode_workflow_failure(&payload);
    assert_eq!(decoded.error_type, Some("ValidationRejected".to_string()));
    assert_eq!(decoded.non_retryable, Some(true));
    assert_eq!(decoded.message, "bad");
}

#[cfg(feature = "testing")]
#[test]
fn workflow_string_failure_stays_untyped() {
    let info = __autumn_workflow_info_wf_string_fail();
    let ctx = WorkflowContext::new_test();
    let result = futures::executor::block_on((info.handler)(
        &ctx,
        autumn_harvest::serde_json::Value::Null,
    ));
    let payload = result.expect_err("workflow returned Err");
    assert_eq!(payload, "boom");
    let decoded = autumn_harvest::failure::decode_workflow_failure(&payload);
    assert!(decoded.error_type.is_none());
    assert_eq!(decoded.message, "boom");
}

#[cfg(feature = "testing")]
#[test]
fn workflow_custom_enum_failure_stays_untyped() {
    // AC1: an `Err(MyEnum)` must route through `.to_string()` and stay untyped —
    // the macro's `WorkflowFailure` detector must not false-positive on a custom
    // enum type.
    let info = __autumn_workflow_info_wf_enum_fail();
    let ctx = WorkflowContext::new_test();
    let result = futures::executor::block_on((info.handler)(
        &ctx,
        autumn_harvest::serde_json::Value::Null,
    ));
    let payload = result.expect_err("workflow returned Err");
    assert_eq!(payload, MyErr::Boom.to_string());
    assert!(
        autumn_harvest::failure::decode_workflow_failure(&payload)
            .error_type
            .is_none()
    );
}

// ── Issue #802 — opt-in declared activity/child dependencies ─────────────────
//
// The declaration is recorded verbatim as registration metadata. The
// *preflight* check (`check_catalog_consistency`) resolves each name against
// the registry. The macro deliberately does NOT resolve the listed
// identifiers to their `_info()` symbols. The compiler never resolves a bare
// ident in an attribute. So a typo stays a preflight failure, the failure
// mode AC2 specifies, and not a compile error. The author needs no extra
// `use`.

#[activity]
#[allow(clippy::unused_async)]
async fn dep_send_email(_ctx: &ActivityContext, addr: String) -> Result<String, String> {
    Ok(addr)
}

#[workflow]
#[allow(clippy::unused_async)]
async fn dep_generate_report(_ctx: &WorkflowContext, _input: ()) -> Result<(), String> {
    Ok(())
}

#[workflow(
    activities = [dep_send_email, charge_card],
    children = [dep_generate_report]
)]
#[allow(clippy::unused_async)]
async fn onboarding_declared(_ctx: &WorkflowContext, _input: String) -> Result<(), String> {
    Ok(())
}

// Every path qualifier form must parse. `crate` / `self` / `super` are
// KEYWORDS, not `Ident`s. A peek-based guard would reject them before
// `syn::Path` saw the token, so each one is covered here.
#[workflow(activities = [
    crate::billing::charge_card,
    self::sibling_activity,
    super::parent_activity,
    ::root_crate::rooted_activity,
    bare_ident_activity,
    "raw_dispatched_name",
])]
#[allow(clippy::unused_async)]
async fn path_and_literal_declared(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[workflow(activities = [], children = [])]
#[allow(clippy::unused_async)]
async fn explicitly_declares_nothing(_ctx: &WorkflowContext) -> Result<(), String> {
    Ok(())
}

#[test]
fn workflow_declared_dependencies_attribute_parses(/* issue #802 AC1 */) {
    let info = __autumn_workflow_info_onboarding_declared();
    assert_eq!(info.name, "onboarding_declared");
    assert_eq!(
        info.declared_activities,
        Some(["dep_send_email", "charge_card"].as_slice()),
        "activities = [..] must be recorded in declaration order"
    );
    assert_eq!(
        info.declared_children,
        Some(["dep_generate_report"].as_slice()),
        "children = [..] must be recorded in declaration order"
    );
}

#[test]
fn workflow_declared_dependencies_accept_paths_and_string_literals() {
    // A path records its LAST segment. The registered name is always the fn
    // ident, because neither macro has a `name = "..."` rename attribute.
    // A string literal is accepted verbatim. So a raw-dispatched name
    // (`ctx.execute_activity_raw("raw_dispatched_name", ..)`) can be declared
    // although it is not an identifier in scope.
    let info = __autumn_workflow_info_path_and_literal_declared();
    assert_eq!(
        info.declared_activities,
        Some(
            [
                "charge_card",         // crate::billing::charge_card
                "sibling_activity",    // self::sibling_activity
                "parent_activity",     // super::parent_activity
                "rooted_activity",     // ::root_crate::rooted_activity
                "bare_ident_activity", // bare ident
                "raw_dispatched_name", // string literal
            ]
            .as_slice()
        ),
        "every path qualifier form must reduce to its last segment, and a \
         string literal must pass through verbatim"
    );
    assert!(info.declared_children.is_none());
}

#[test]
fn workflow_without_dependency_attributes_has_none(/* issue #802 AC4 */) {
    // The zero-false-positive guarantee is structural: a workflow that never
    // opts in carries `None`, which preflight skips entirely.
    let info = __autumn_workflow_info_test_workflow();
    assert!(info.declared_activities.is_none());
    assert!(info.declared_children.is_none());
}

#[test]
fn workflow_empty_declaration_is_opt_in_not_absent() {
    // `Some(&[])` ("I depend on nothing") is a deliberately different state
    // from `None` ("I did not opt in"), so an author can assert emptiness.
    let info = __autumn_workflow_info_explicitly_declares_nothing();
    assert_eq!(info.declared_activities, Some([].as_slice()));
    assert_eq!(info.declared_children, Some([].as_slice()));
}

#[test]
fn workflow_info_declared_dependency_builders_set_fields() {
    // Fluent parity for programmatic (non-macro) registration.
    let info = __autumn_workflow_info_test_workflow()
        .with_declared_activities(&["send_email"])
        .with_declared_children(&["generate_report"]);
    assert_eq!(info.declared_activities, Some(["send_email"].as_slice()));
    assert_eq!(info.declared_children, Some(["generate_report"].as_slice()));
}

// Issue #1997: the LLM budget keys of `quota(...)`.
#[workflow(quota(
    key = "input.tenant",
    max_run_llm_tokens = 20000,
    max_run_llm_cost_usd_micros = 500000,
    max_tenant_llm_tokens = 1000000,
    max_tenant_llm_cost_usd_micros = 25000000,
    tenant_llm_window_secs = 3600
))]
async fn llm_budget_workflow(_ctx: &WorkflowContext, _input: String) -> Result<(), String> {
    Ok(())
}

#[workflow(quota(key = "input.tenant", max_tenant_llm_tokens = 10))]
async fn llm_tenant_only_workflow(_ctx: &WorkflowContext, _input: String) -> Result<(), String> {
    Ok(())
}

#[test]
fn quota_llm_keys_set_the_llm_caps() {
    let policy = __autumn_workflow_info_llm_budget_workflow()
        .quota
        .expect("quota is declared");
    assert_eq!(policy.max_run_llm_tokens, Some(20_000));
    assert_eq!(policy.max_run_llm_cost_usd_micros, Some(500_000));
    assert_eq!(policy.max_tenant_llm_tokens, Some(1_000_000));
    assert_eq!(policy.max_tenant_llm_cost_usd_micros, Some(25_000_000));
    assert_eq!(policy.tenant_llm_window_secs, 3_600);
    assert!(policy.has_llm_budget());
    assert!(!policy.has_any_cap());
}

#[test]
fn an_omitted_llm_window_keeps_the_default() {
    let policy = __autumn_workflow_info_llm_tenant_only_workflow()
        .quota
        .expect("quota is declared");
    assert_eq!(policy.max_tenant_llm_tokens, Some(10));
    assert_eq!(policy.max_run_llm_tokens, None);
    assert_eq!(
        policy.tenant_llm_window_secs,
        autumn_harvest::llm_budget::DEFAULT_TENANT_LLM_WINDOW_SECS
    );
}
