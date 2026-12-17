//! MCP tool exposure for `#[workflow(mcp)]` workflows (issue #597).
//!
//! Maps each mcp-flagged workflow onto a set of MCP tools served by
//! autumn-web's MCP layer (autumn#1117/#1118):
//!
//! - `start_{wf}` returns a durable handle immediately.
//! - `{wf}_status` reads state and progress by handle.
//! - `signal_{wf}` delivers a signal by handle.
//! - `{wf}_watch` streams progress over MCP `notifications/progress`.
//! - `{wf}_update_{name}` is one synchronous tool per
//!   `#[update(workflow = "…", mcp)]` handler.
//!
//! Architecture: autumn-web derives MCP tools **only** from typed routes
//! registered via `AppBuilder::routes(...)`. The tool catalog does not see
//! the harvest management API, which is mounted via `nest()`. This module
//! therefore generates dedicated per-workflow [`autumn_web::Route`] values at
//! `Plugin::build()` time, split into three layers:
//!
//! 1. a **pure descriptor layer** ([`collect_descriptors`],
//!    [`tool_route_specs`]) that is unit-testable without axum or a database;
//! 2. a **global schema map** feeding autumn-web's `ApiDoc.register_schemas`
//!    hook. Each `start_{wf}` tool's `inputSchema` comes from the workflow's
//!    published `WorkflowInfo::input_schema` (issue #373), not a second schema;
//! 3. a **route/handler layer** ([`build_mcp_tool_routes`]) whose thin axum
//!    handlers delegate to the same start/signal/update primitives the
//!    management API uses.
//!
//! Determinism: everything here runs at the HTTP edge. No `WorkflowEvent`
//! variant, no migration, no replay surface — the `mcp` flag is never
//! consulted by core execution.

use std::collections::{HashMap, HashSet};

use autumn_harvest::{DagInfo, McpHints, UpdateHandlerInfo, WorkflowInfo};
use autumn_web::reexports::axum;
use axum::extract::{Path, Query};
use axum::{Extension, Json};

/// Default mount prefix for the generated tool routes when the plugin has no
/// management-API path configured.
pub const DEFAULT_MCP_TOOLS_PREFIX_BASE: &str = "/api/harvest";

/// Component-schema name for the shared start-tool response.
pub const START_RESULT_SCHEMA: &str = "HarvestMcpStartResult";
/// Component-schema name for the shared status-tool response.
pub const STATUS_RESULT_SCHEMA: &str = "HarvestMcpStatusResult";
/// Component-schema name for the permissive signal payload body.
pub const SIGNAL_PAYLOAD_SCHEMA: &str = "HarvestMcpSignalPayload";
/// Component-schema name for the shared signal-tool response.
pub const SIGNAL_ACK_SCHEMA: &str = "HarvestMcpSignalAck";
/// Component-schema name for the shared update-tool response.
pub const UPDATE_RESULT_SCHEMA: &str = "HarvestMcpUpdateResult";

/// One mcp-flagged update attached to an MCP-exposed workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpUpdateDescriptor {
    /// The update name (`UpdateHandlerInfo::name`).
    pub name: String,
    /// Best-effort Rust type name of the update input, surfaced in the tool
    /// description (updates have no published JSON schema yet).
    pub input_type_hint: String,
    /// Best-effort Rust type name of the update output.
    pub output_type_hint: String,
}

/// A workflow selected for MCP exposure, with everything the route layer
/// needs, materialised out of `WorkflowInfo` (schema fns already invoked).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpWorkflowDescriptor {
    /// Workflow type name.
    pub name: String,
    /// Optional human-readable description (`#[workflow(description = "…")]`).
    pub description: Option<String>,
    /// Materialised input schema from `WorkflowInfo::input_schema` (issue
    /// #373). `None` = no published schema; the tool falls back to a
    /// permissive object schema.
    pub input_schema: Option<serde_json::Value>,
    /// The mcp-flagged updates belonging to this workflow, sorted by name.
    /// Always empty when `is_dag` is `true` -- unified DAGs have no update
    /// handlers.
    pub updates: Vec<McpUpdateDescriptor>,
    /// `true` when this workflow is the auto-registered shadow `WorkflowInfo`
    /// of a unified DAG (`#[dag(mcp)]` / `DagInfo::with_mcp()`), as opposed
    /// to an ordinary `#[workflow(mcp)]` workflow. Then `start_{wf}` routes
    /// through the DAG trigger contract (admission gates, `max_active_runs`),
    /// not generic workflow start. Also, `signal_{wf}` is omitted **unless the
    /// DAG consumes signals** (see [`Self::consumes_signals`]).
    pub is_dag: bool,
    /// `true` when this DAG contains at least one signal-gate node (issue
    /// #746) — sourced from [`DagInfo::consumes_signals`]. Only meaningful
    /// when `is_dag` is `true`; always `false` for an ordinary workflow (whose
    /// `signal_{wf}` tool is governed by `!is_dag` instead). A signal-capable
    /// DAG regains its `signal_{dag}` tool so an agent can unblock a gate; an
    /// activity-only DAG suppresses it.
    pub consumes_signals: bool,
    /// The MCP export hints of the workflow, from `WorkflowInfo::mcp_hints`
    /// (issue #3065). Only the MCP Tasks route publishes them. A DAG always
    /// carries [`McpHints::DEFAULT`], so its start shows only the defaults.
    /// The workflow-tool route publishes what autumn-web emits, so it
    /// ignores this field. Section 5.2 of `docs/design/DESIGN-2972-4-mcp.md`
    /// holds the rules.
    pub mcp_hints: McpHints,
}

/// Which member of the per-workflow tool set a [`ToolRouteSpec`] describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    /// `start_{wf}` — POST, returns the durable handle immediately.
    Start,
    /// `start_{dag}` — POST, routes through the DAG trigger contract
    /// (admission gates, `max_active_runs`) rather than generic workflow
    /// start. Returns the durable handle immediately, same as [`Self::Start`].
    DagStart,
    /// `{wf}_status` — GET, reads state/progress by handle.
    Status,
    /// `signal_{wf}` — POST, delivers a signal by handle.
    Signal,
    /// `{wf}_update_{name}` — POST, synchronous update by handle.
    Update,
    /// `{wf}_watch` — GET, streaming progress (MCP `notifications/progress`).
    Watch,
}

impl ToolKind {
    /// Whether this tool mutates workflow state. `Start`/`DagStart` (start a
    /// run, with `terminate_if_running` destructive-start semantics),
    /// `Signal`, and `Update` are mutations; `Status`/`Watch` are reads.
    ///
    /// The read-only operator role (issue #776) uses it to gate the generated
    /// MCP tool routes. They are registered app-level, outside the nested
    /// router that the `enforce_read_only_class` layer wraps. So a read-only
    /// principal cannot start, signal or update a workflow through an MCP tool.
    /// That holds for the direct HTTP path and the `/mcp` JSON-RPC envelope,
    /// which re-dispatches through the same route.
    #[must_use]
    pub const fn is_mutation(self) -> bool {
        matches!(
            self,
            Self::Start | Self::DagStart | Self::Signal | Self::Update
        )
    }
}

/// Transport-agnostic description of one generated tool route. Consumed by
/// the route layer and asserted directly in unit tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolRouteSpec {
    /// Which tool this is.
    pub kind: ToolKind,
    /// HTTP method (uppercase, e.g. `"POST"`).
    pub method: &'static str,
    /// Route path with `{param}` placeholders, absolute (starts with the
    /// prefix passed to [`tool_route_specs`]).
    pub path: String,
    /// MCP tool name (= `ApiDoc::operation_id`).
    pub operation_id: String,
    /// One-line human summary (tool `annotations.title`).
    pub summary: String,
    /// Longer description surfaced as the tool `description`.
    pub description: String,
    /// Path parameter names, in path order.
    pub path_params: Vec<&'static str>,
    /// Component-schema name for the JSON request body, when the tool takes
    /// one.
    pub body_component: Option<String>,
    /// Component-schema name for the JSON success response. `None` only for
    /// the streaming watch tool (exempt from the JSON-out eligibility gate).
    pub response_component: Option<&'static str>,
    /// `true` for the SSE-backed streaming watch tool (`ApiDoc::mcp_stream`).
    pub stream: bool,
    /// Owning workflow name.
    pub workflow: String,
    /// Update name, for `ToolKind::Update` specs.
    pub update: Option<String>,
}

/// Component-schema name carrying the typed input of one workflow's start
/// tool.
#[must_use]
pub fn input_schema_component(workflow: &str) -> String {
    format!("HarvestMcpInput_{workflow}")
}

/// Component-schema name carrying the (hint-only) input of one update tool.
#[must_use]
pub fn update_input_schema_component(workflow: &str, update: &str) -> String {
    format!("HarvestMcpUpdateInput_{workflow}_{update}")
}

/// Select the mcp-flagged workflows and attach their mcp-flagged updates.
///
/// Pure: no I/O, no state. Workflows are returned sorted by name. An update
/// whose `workflow` matches no mcp-enabled workflow is ignored. It can belong
/// to a non-exposed workflow, which is not an error.
///
/// `dags` (e.g. from `HarvestBuilder::dag_infos()`) sets
/// [`McpWorkflowDescriptor::is_dag`]. A unified DAG's `builder.dags()` call
/// auto-registers a shadow `WorkflowInfo` into the same `workflows` slice.
/// `is_dag` is the only signal that tells it from an ordinary workflow. A DAG
/// descriptor never gets updates, because unified DAGs have no update handlers.
///
/// **Only DAGs with `workflow_handler.is_some()` count as a DAG name.** A
/// classic (pre-unified) `DagInfo` has `workflow_handler: None`. Its
/// `DagInfo::as_workflow_info()` returns `None`, so it never enters
/// `workflows`. Treating its name as a DAG name would mark an unrelated
/// `#[workflow(mcp)]` workflow of the same name as `is_dag`. Its start tool
/// would then route through the DAG trigger contract, and its signal tool
/// would be dropped. `HarvestBuilder`'s `validate_dag_workflow_name_collisions`
/// does *not* catch this collision. It only cross-checks
/// `auto_registered_dag_workflows`, which holds only DAGs with a shadow
/// `WorkflowInfo`. So this filter is the only guard.
///
/// **Duplicate workflow-name resolution matches the runtime exactly.**
/// `HandlerRegistry::with_state_and_telemetry` collapses the builder's
/// `Vec<WorkflowInfo>` into a `HashMap<String, WorkflowInfo>` via
/// `.collect()`. So `start_workflow` executes the *last* registration of a
/// repeated name. A first-wins filter on `mcp` entries would break this.
/// `.workflows([foo.with_mcp(), foo])` would expose `foo` with the first
/// entry's schema, but the runtime executes the second, non-`mcp` entry. So
/// this function applies the same last-wins collapse *before* it filters by
/// `mcp`. Tool exposure and schema derivation then read the `WorkflowInfo`
/// that the runtime executes.
#[must_use]
pub fn collect_descriptors(
    workflows: &[WorkflowInfo],
    updates: &[UpdateHandlerInfo],
    dags: &[DagInfo],
) -> Vec<McpWorkflowDescriptor> {
    collect_descriptors_by(workflows, updates, dags, tool_operation_ids)
}

/// Like [`collect_descriptors`], for the MCP Tasks route (issue #2005).
///
/// That route exposes only `start_{wf}`. A collision among the other tool
/// names of `/mcp` must not drop a workflow from it, so only the start
/// names are checked here.
#[must_use]
pub fn collect_task_descriptors(
    workflows: &[WorkflowInfo],
    updates: &[UpdateHandlerInfo],
    dags: &[DagInfo],
) -> Vec<McpWorkflowDescriptor> {
    collect_descriptors_by(workflows, updates, dags, |d| {
        vec![format!("start_{}", d.name)]
    })
}

/// The body of [`collect_descriptors`]. `operation_ids` names the tools
/// that one descriptor registers, for the collision check.
#[allow(clippy::too_many_lines)]
fn collect_descriptors_by(
    workflows: &[WorkflowInfo],
    updates: &[UpdateHandlerInfo],
    dags: &[DagInfo],
    operation_ids: fn(&McpWorkflowDescriptor) -> Vec<String>,
) -> Vec<McpWorkflowDescriptor> {
    let dag_names: HashSet<&str> = dags
        .iter()
        .filter(|d| d.workflow_handler.is_some())
        .map(|d| d.name)
        .collect();
    // DAGs that contain at least one signal-gate node (issue #746) keep their
    // `signal_{dag}` tool, unlike an activity-only DAG which suppresses it.
    let signal_dag_names: HashSet<&str> = dags
        .iter()
        .filter(|d| d.workflow_handler.is_some() && d.consumes_signals())
        .map(|d| d.name)
        .collect();
    let mut name_counts: HashMap<&str, u32> = HashMap::new();
    let mut effective: HashMap<&str, &WorkflowInfo> = HashMap::new();
    // Index of the registration that `effective` holds for this name: the
    // LAST occurrence so far. It is updated in lockstep with `effective`.
    let mut effective_index: HashMap<&str, usize> = HashMap::new();
    for (idx, w) in workflows.iter().enumerate() {
        *name_counts.entry(w.name).or_insert(0) += 1;
        // Last-wins, mirroring `workflows.into_iter().map(|w| (w.name,
        // w)).collect::<HashMap<_, _>>()` in `HandlerRegistry`.
        effective.insert(w.name, w);
        effective_index.insert(w.name, idx);
    }
    for (name, count) in &name_counts {
        if *count > 1 {
            tracing::warn!(
                workflow = %name,
                registrations = count,
                "workflow name registered more than once; the runtime executes the LAST \
                 registration (HashMap last-wins) and mcp tool exposure resolves to that \
                 same effective WorkflowInfo"
            );
        }
    }
    // Process unique names in *effective-registration* order (PR #908). That
    // is the index of the occurrence `effective` actually resolved to (its
    // last occurrence), not the index of the first mention of the name. The
    // operation-id collision check below is documented and tested as
    // "first-registered wins". When a name is registered more than once, the
    // registration that matters is the one that `effective` (and thus the
    // runtime) uses. A superseded registration of that name makes no claim
    // on "registered first." Example: `[invoice_status(non-mcp),
    // start_invoice(mcp), invoice_status(mcp)]`. The *effective* registration
    // of `invoice_status` is the third entry. It comes after the only (and
    // thus effective) registration of `start_invoice`. Ordering by first
    // mention processes `invoice_status` first, because its superseded mention
    // is earliest. That incorrectly lets it win the `start_invoice_status`
    // collision over `start_invoice`. Among the registrations that matter,
    // `start_invoice` is first. Sorting by `effective_index` fixes this.
    // Registration order still beats alphabetical order, because the two
    // orders coincide whenever no name repeats. The returned `Vec` is still
    // sorted by name below.
    let mut names: Vec<&str> = effective.keys().copied().collect();
    names.sort_by_key(|name| effective_index[name]);

    // Duplicate `(workflow, update_name)` resolution matches the runtime
    // exactly, like the workflow-name rule above. `admit_update` and
    // `update_with_start_workflow_execution` find the handler via
    // `registry.update_handlers.iter().find(|h| h.workflow == workflow_name
    // && h.name == update_name)`. `Iterator::find` is first-wins. A filter on
    // `mcp` before dedup would break this. The first registration of a pair
    // can lack `mcp` while a later duplicate has it. The tool would then show
    // the later schema, but the runtime admits against the earlier one. So
    // first-wins runs across the unfiltered list *before* the `mcp` filter.
    let mut update_key_counts: HashMap<(&str, &str), u32> = HashMap::new();
    let mut effective_updates: HashMap<(&str, &str), &UpdateHandlerInfo> = HashMap::new();
    for u in updates {
        let key = (u.workflow, u.name);
        *update_key_counts.entry(key).or_insert(0) += 1;
        // First-wins, mirroring `Iterator::find`'s semantics.
        effective_updates.entry(key).or_insert(u);
    }
    for ((workflow, name), count) in &update_key_counts {
        if *count > 1 {
            tracing::warn!(
                workflow = %workflow,
                update = %name,
                registrations = count,
                "update handler registered more than once for this workflow; the runtime \
                 validates/admits via the FIRST registration (Iterator::find) and mcp tool \
                 exposure resolves to that same effective UpdateHandlerInfo"
            );
        }
    }

    let mut descriptors: Vec<McpWorkflowDescriptor> = Vec::new();
    let mut seen_operation_ids: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    for info in names
        .into_iter()
        .map(|name| effective[name])
        .filter(|w| w.mcp)
    {
        // A debounced or batched start defers admission to the scanner. It
        // returns 202 Accepted with no execution_id yet. But start_{wf}
        // promises a durable handle immediately, and every other tool needs
        // one. Excluding the workflow keeps "the handle is the correlation
        // token" true for every exposed workflow.
        if info.debounce.is_some() || info.batch.is_some() {
            tracing::warn!(
                workflow = info.name,
                "workflow has a debounce or batch policy configured; excluding it from \
                 mcp_tools() exposure, since a deferred start cannot return the durable \
                 handle every generated tool promises immediately"
            );
            continue;
        }
        // A reserved type starts only through its own route (issue #2972). A
        // start tool of it would be a generic start ingress, so no tool of
        // the type is exposed.
        if autumn_harvest_agent::is_reserved_workflow_type(info.name) {
            tracing::warn!(
                workflow = info.name,
                "workflow type is reserved for the agent runtime; excluding it from \
                 mcp_tools() exposure, since no generic ingress may start it"
            );
            continue;
        }
        let is_dag = dag_names.contains(info.name);
        // Unified DAGs have no update handlers.
        let mut wf_updates: Vec<McpUpdateDescriptor> = if is_dag {
            Vec::new()
        } else {
            effective_updates
                .values()
                .filter(|u| u.workflow == info.name && u.mcp)
                .map(|u| McpUpdateDescriptor {
                    name: u.name.to_string(),
                    input_type_hint: u.input_type_hint.to_string(),
                    output_type_hint: u.output_type_hint.to_string(),
                })
                .collect()
        };
        wf_updates.sort_by(|a, b| a.name.cmp(&b.name));
        let candidate = McpWorkflowDescriptor {
            name: info.name.to_string(),
            description: info.description.map(ToString::to_string),
            input_schema: info.input_schema.map(|f| f()),
            updates: wf_updates,
            is_dag,
            consumes_signals: signal_dag_names.contains(info.name),
            // A DAG start has no declared hints. The shadow `WorkflowInfo`
            // already holds the default. The check also covers a hand-built
            // `WorkflowInfo` that shares a DAG name.
            mcp_hints: if is_dag {
                McpHints::DEFAULT
            } else {
                info.mcp_hints
            },
        };
        // Two differently-named workflows, or a workflow and a sibling's
        // update, can generate the SAME operation id. Example: the start tool
        // of "invoice_status" and the status tool of "start_invoice" are both
        // start_invoice_status. autumn-web's tool derivation keeps only the
        // first registration and drops later duplicates. An unchecked
        // collision would hide a tool from tools/list and tools/call, while
        // its direct HTTP route still exists. So the colliding workflow is
        // excluded entirely, first-seen wins, not shipped with a partial set.
        if let Some(colliding_id) = operation_ids(&candidate)
            .into_iter()
            .find(|id| seen_operation_ids.contains(id))
        {
            tracing::warn!(
                workflow = info.name,
                operation_id = %colliding_id,
                "generated mcp tool name collides with an already-registered tool; excluding \
                 this workflow from mcp_tools() exposure (rename the workflow or update to \
                 avoid the naming collision)"
            );
            continue;
        }
        seen_operation_ids.extend(operation_ids(&candidate));
        descriptors.push(candidate);
    }
    descriptors.sort_by(|a, b| a.name.cmp(&b.name));
    descriptors
}

/// The MCP operation ids that one workflow descriptor's tool set registers.
///
/// Operation ids do not depend on the mount prefix, so no [`ToolRouteSpec`]
/// list is built. Keep it in sync by hand with the `operation_id` fields that
/// [`tool_route_specs`] assigns. [`collect_descriptors`] uses it for its
/// name-collision check, before any specs are built.
fn tool_operation_ids(descriptor: &McpWorkflowDescriptor) -> Vec<String> {
    let wf = &descriptor.name;
    let mut ids = vec![format!("start_{wf}"), format!("{wf}_status")];
    // An activity-only DAG has no signal_{wf} id (and, by construction in
    // `collect_descriptors`, no update ids either -- DAGs have no update
    // handlers). A DAG with signal-gate nodes (issue #746) keeps signal_{wf},
    // matching the finer suppression in `tool_route_specs`.
    if !descriptor.is_dag || descriptor.consumes_signals {
        ids.push(format!("signal_{wf}"));
    }
    ids.extend(
        descriptor
            .updates
            .iter()
            .map(|u| format!("{wf}_update_{}", u.name)),
    );
    ids.push(format!("{wf}_watch"));
    ids
}

/// Expand one workflow descriptor into its full tool-route spec set:
/// start, status, signal, one update spec per attached update, and watch.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn tool_route_specs(prefix: &str, descriptor: &McpWorkflowDescriptor) -> Vec<ToolRouteSpec> {
    let wf = &descriptor.name;
    let about = descriptor
        .description
        .as_deref()
        .map_or_else(String::new, |d| format!(" {d}"));

    // The DAG-vs-workflow behavioral difference lives right here: which
    // handler the start tool routes to (and how it is described). A DAG start
    // always routes through the DAG trigger contract (admission gates,
    // max_active_runs), regardless of whether the DAG consumes signals.
    let (start_kind, start_description) = if descriptor.is_dag {
        (
            ToolKind::DagStart,
            format!(
                "Start a durable '{wf}' DAG run.{about} Returns a workflow handle \
                 immediately without blocking to completion; the work survives \
                 daemon restarts and does not require the caller to stay connected. \
                 Correlate follow-up calls ({wf}_status, {wf}_watch) with the \
                 returned execution_id handle."
            ),
        )
    } else {
        (
            ToolKind::Start,
            format!(
                "Start a durable '{wf}' workflow execution.{about} Returns a workflow \
                 handle immediately without blocking to completion; the work survives \
                 daemon restarts and does not require the caller to stay connected. \
                 Correlate follow-up calls ({wf}_status, signal_{wf}, {wf}_watch) \
                 with the returned execution_id handle."
            ),
        )
    };

    // The signal tool exists for an ordinary workflow, and for a DAG that
    // consumes signals (issue #746 gate nodes). It is suppressed only for an
    // activity-only DAG, which never consumes a signal -- a no-op tool there
    // would mislead an agent.
    let include_signal = !descriptor.is_dag || descriptor.consumes_signals;
    let signal_spec = include_signal.then(|| ToolRouteSpec {
        kind: ToolKind::Signal,
        method: "POST",
        path: format!("{prefix}/workflows/{wf}/{{handle}}/signal/{{signal_name}}"),
        operation_id: format!("signal_{wf}"),
        summary: format!("Send a signal to a '{wf}' workflow execution"),
        description: format!(
            "Deliver an asynchronous signal to a running '{wf}' execution by \
             handle, unblocking any wait_for_signal/receive_signal (or DAG \
             signal gate) in the workflow body. The JSON body is the signal \
             payload."
        ),
        path_params: vec!["handle", "signal_name"],
        body_component: Some(SIGNAL_PAYLOAD_SCHEMA.to_string()),
        response_component: Some(SIGNAL_ACK_SCHEMA),
        stream: false,
        workflow: wf.clone(),
        update: None,
    });

    let mut specs = vec![
        ToolRouteSpec {
            kind: start_kind,
            method: "POST",
            path: format!("{prefix}/workflows/{wf}/start"),
            operation_id: format!("start_{wf}"),
            summary: format!("Start the '{wf}' workflow"),
            description: start_description,
            path_params: vec![],
            body_component: Some(input_schema_component(wf)),
            response_component: Some(START_RESULT_SCHEMA),
            stream: false,
            workflow: wf.clone(),
            update: None,
        },
        ToolRouteSpec {
            kind: ToolKind::Status,
            method: "GET",
            path: format!("{prefix}/workflows/{wf}/{{handle}}/status"),
            operation_id: format!("{wf}_status"),
            summary: format!("Read the status of a '{wf}' workflow execution"),
            description: format!(
                "Read the durable state of a '{wf}' execution by handle: lifecycle \
                 state, human-readable progress (current_details), output or error \
                 when terminal."
            ),
            path_params: vec!["handle"],
            body_component: None,
            response_component: Some(STATUS_RESULT_SCHEMA),
            stream: false,
            workflow: wf.clone(),
            update: None,
        },
    ];
    specs.extend(signal_spec);

    for u in &descriptor.updates {
        specs.push(ToolRouteSpec {
            kind: ToolKind::Update,
            method: "POST",
            path: format!("{prefix}/workflows/{wf}/{{handle}}/update/{}", u.name),
            operation_id: format!("{wf}_update_{}", u.name),
            summary: format!("Execute the '{}' update on a '{wf}' execution", u.name),
            description: format!(
                "Synchronously execute the '{}' update on a running '{wf}' execution \
                 by handle and return its result (input type: {}, output type: {}). \
                 Unlike a signal, an update is request/response: it is validated, \
                 admitted to durable history, executed by the workflow, and its \
                 outcome returned in this call.",
                u.name, u.input_type_hint, u.output_type_hint
            ),
            path_params: vec!["handle"],
            body_component: Some(update_input_schema_component(wf, &u.name)),
            response_component: Some(UPDATE_RESULT_SCHEMA),
            stream: false,
            workflow: wf.clone(),
            update: Some(u.name.clone()),
        });
    }

    specs.push(ToolRouteSpec {
        kind: ToolKind::Watch,
        method: "GET",
        path: format!("{prefix}/workflows/{wf}/{{handle}}/watch"),
        operation_id: format!("{wf}_watch"),
        summary: format!("Stream live progress of a '{wf}' workflow execution"),
        description: format!(
            "Subscribe to live progress of a '{wf}' execution by handle over \
             streaming MCP (notifications/progress) instead of polling \
             {wf}_status. Emits a progress frame per durable workflow event \
             (message = current_details when set) and terminates with the final \
             state when the execution reaches a terminal state."
        ),
        path_params: vec!["handle"],
        body_component: None,
        response_component: None,
        stream: true,
        workflow: wf.clone(),
        update: None,
    });

    specs
}

/// Derive the route prefix for the generated tools.
///
/// `prefix_override` wins when set; otherwise `{api_path}/mcp`, falling back
/// to `/api/harvest/mcp` when the plugin has no management API mounted.
#[must_use]
pub fn tools_prefix(api_path: Option<&str>, prefix_override: Option<&str>) -> String {
    prefix_override.map_or_else(
        || {
            let base = api_path
                .unwrap_or(DEFAULT_MCP_TOOLS_PREFIX_BASE)
                .trim_end_matches('/');
            format!("{base}/mcp")
        },
        |p| p.trim_end_matches('/').to_string(),
    )
}

// ── Global schema map (layer 2) ──────────────────────────────────────────────
//
// autumn-web resolves `SchemaEntry::Ref` component names against the schemas
// registered during spec generation. `ApiDoc.register_schemas` is a plain fn
// pointer with no closure. Per-workflow schemas are known only at plugin build
// time. So a process-global map stages them, and the static hook drains it.
// Mirrors the `GLOBAL_WORKFLOW_METADATA` precedent in `autumn_harvest::worker`.

static MCP_SCHEMAS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, serde_json::Value>>> =
    std::sync::OnceLock::new();

fn schema_map() -> &'static std::sync::Mutex<HashMap<String, serde_json::Value>> {
    MCP_SCHEMAS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// The static `ApiDoc::register_schemas` hook attached to every generated
/// tool route. Inserts everything staged by [`record_schemas`].
fn register_harvest_mcp_schemas(registry: &mut autumn_web::openapi::SchemaRegistry) {
    let map = schema_map()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (name, schema) in map.iter() {
        registry.insert(name.clone(), schema.clone());
    }
}

/// Permissive schema used when a workflow (or update) publishes no
/// `input_schema`.
///
/// It carries **no** `"type"` constraint. See the "Multi-param dispatch packs
/// into JSON array" convention in `docs/architecture.md`. An unpublished
/// workflow can expect a JSON object (single struct param), an array
/// (multi-param, positional) or a bare scalar (single non-object param). With
/// `"type": "object"`, a validating MCP client would reject valid array or
/// scalar input before `start_tool`'s own schema check. Mirrors
/// [`SIGNAL_PAYLOAD_SCHEMA`], the existing "arbitrary JSON" fallback.
fn permissive_object_schema(description: &str) -> serde_json::Value {
    serde_json::json!({ "description": description })
}

/// Record the descriptors' schemas into the process-global schema map.
///
/// Covers each workflow's input schema plus the fixed response/payload
/// schemas, consumed by [`register_harvest_mcp_schemas`]. Idempotent,
/// name-keyed: re-recording the same workflow overwrites with identical
/// content.
pub fn record_schemas(descriptors: &[McpWorkflowDescriptor]) {
    let mut map = schema_map()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    map.insert(
        START_RESULT_SCHEMA.to_string(),
        serde_json::json!({
            "type": "object",
            "description": "Durable workflow handle returned immediately by a start tool.",
            "properties": {
                "execution_id": {
                    "type": "string",
                    "description": "The workflow handle. Pass it to the status/signal/update/watch tools."
                },
                "workflow_name": { "type": "string" },
                "workflow_id": { "type": "string" },
                "state": { "type": "string" }
            },
            "required": ["execution_id", "workflow_name", "workflow_id", "state"]
        }),
    );
    map.insert(
        STATUS_RESULT_SCHEMA.to_string(),
        serde_json::json!({
            "type": "object",
            "description": "Durable state snapshot of one workflow execution.",
            "properties": {
                "execution_id": { "type": "string" },
                "workflow_name": { "type": "string" },
                "workflow_id": { "type": "string" },
                "state": { "type": "string" },
                "is_terminal": { "type": "boolean" },
                "current_details": {
                    "type": ["string", "null"],
                    "description": "Author-published progress breadcrumb (ctx.set_current_details)."
                },
                "output": { "description": "Workflow output when state = COMPLETED." },
                "error": { "type": ["string", "null"] },
                "started_at": { "type": "string", "format": "date-time" },
                "completed_at": { "type": ["string", "null"], "format": "date-time" }
            },
            "required": ["execution_id", "workflow_name", "workflow_id", "state", "is_terminal"]
        }),
    );
    map.insert(
        SIGNAL_PAYLOAD_SCHEMA.to_string(),
        serde_json::json!({
            "description": "Arbitrary JSON signal payload delivered to the workflow."
        }),
    );
    map.insert(
        SIGNAL_ACK_SCHEMA.to_string(),
        serde_json::json!({
            "type": "object",
            "properties": {
                "ok": { "type": "boolean" },
                "signal_delivered": {
                    "type": "boolean",
                    "description": "false when an idempotency key deduplicated the delivery."
                }
            },
            "required": ["ok"]
        }),
    );
    map.insert(
        UPDATE_RESULT_SCHEMA.to_string(),
        serde_json::json!({
            "type": "object",
            "description": "Synchronous update outcome.",
            "properties": {
                "update_id": { "type": "string" },
                "output": { "description": "Handler result when the update completed." },
                "error": { "type": ["string", "null"] }
            },
            "required": ["update_id"]
        }),
    );

    for d in descriptors {
        insert_schema_warn_on_divergence(
            &mut map,
            input_schema_component(&d.name),
            d.input_schema.clone().unwrap_or_else(|| {
                permissive_object_schema(&format!(
                    "Input for the '{}' workflow (no published schema; see issue #373 \
                     to publish one)",
                    d.name
                ))
            }),
        );
        for u in &d.updates {
            insert_schema_warn_on_divergence(
                &mut map,
                update_input_schema_component(&d.name, &u.name),
                permissive_object_schema(&format!(
                    "Input for the '{}' update (Rust type: {})",
                    u.name, u.input_type_hint
                )),
            );
        }
    }
    drop(map);
}

/// Insert into the process-global schema map, logging a loud warning first
/// when an existing entry with the same name carries genuinely different
/// content.
///
/// `MCP_SCHEMAS` has no per-`HarvestPlugin`-instance scoping. It cannot
/// have one: autumn-web's `ApiDoc::register_schemas` hook is a bare fn
/// pointer with no captured state (see the section comment above `MCP_SCHEMAS`).
/// Two `HarvestPlugin::mcp_tools()` builds in one process (parallel tests,
/// or a multi-tenant embedder) can register a same-named workflow with
/// different schemas. The schema of the later build still wins. Only an
/// upstream autumn-web change can fix that, but the collision is no longer
/// silent.
fn insert_schema_warn_on_divergence(
    map: &mut HashMap<String, serde_json::Value>,
    name: String,
    schema: serde_json::Value,
) {
    if let Some(existing) = map.get(&name)
        && *existing != schema
    {
        tracing::warn!(
            schema_name = %name,
            "mcp tool schema '{name}' was already registered with different content by \
             another HarvestPlugin build in this process; the two builds' advertised \
             inputSchema will clobber each other (process-global schema map, no \
             per-instance scoping — see MCP_SCHEMAS doc comment)"
        );
    }
    map.insert(name, schema);
}

// ── Route/handler layer (layer 3) ────────────────────────────────────────────

/// Leak a string into a `&'static str` for `ApiDoc`/`Route` fields. Bounded:
/// a handful of strings per mcp workflow, once per plugin build.
fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

/// Build the typed autumn-web routes for every descriptor's tool set.
///
/// Each route carries an `ApiDoc` with `mcp_tool: true`, and watch also sets
/// `mcp_stream`. So autumn-web's `mount_mcp` projects it into the tool catalog.
/// The handlers delegate to the same primitives as the management API. They
/// read runtime state from the given [`HarvestApiState`]. Before `on_startup`
/// installs the runtime, they fail closed with 503.
///
/// When `role_auth_enabled` (issue #776), every mutating tool route
/// ([`ToolKind::is_mutation`]) also gets the
/// [`crate::api::enforce_read_only_mcp_mutation`] gate. A read-only principal
/// then receives `403` on it. These routes are registered app-level, outside
/// the `enforce_read_only_class` layer on the nested management router.
/// Without the gate, that would leave a write bypass.
#[must_use]
pub fn build_mcp_tool_routes(
    prefix: &str,
    descriptors: &[McpWorkflowDescriptor],
    api_state: &crate::api::HarvestApiState,
    tool_middleware: Option<&crate::plugin::McpToolMiddlewareFn>,
    role_auth_enabled: bool,
) -> Vec<autumn_web::Route> {
    let mut routes = Vec::new();
    for descriptor in descriptors {
        for spec in tool_route_specs(prefix, descriptor) {
            routes.push(build_tool_route(
                &spec,
                api_state.clone(),
                tool_middleware,
                role_auth_enabled,
            ));
        }
    }
    routes
}

/// Build the `OpenAPI` descriptor for one generated MCP tool route.
fn build_tool_api_doc(
    spec: &ToolRouteSpec,
    path: &'static str,
    operation_id: &'static str,
) -> autumn_web::openapi::ApiDoc {
    autumn_web::openapi::ApiDoc {
        method: spec.method,
        path,
        operation_id,
        summary: Some(leak(spec.summary.clone())),
        description: Some(leak(spec.description.clone())),
        path_params: Box::leak(spec.path_params.clone().into_boxed_slice()),
        request_body: spec
            .body_component
            .clone()
            .map(|name| autumn_web::openapi::SchemaEntry {
                name: leak(name),
                kind: autumn_web::openapi::SchemaKind::Ref,
                // Legacy short-name ref (no globally-unique identity); autumn-web 0.6.
                identity: None,
            }),
        response: spec
            .response_component
            .map(|name| autumn_web::openapi::SchemaEntry {
                name,
                kind: autumn_web::openapi::SchemaKind::Ref,
                // Legacy short-name ref (no globally-unique identity); autumn-web 0.6.
                identity: None,
            }),
        success_status: 200,
        register_schemas: Some(register_harvest_mcp_schemas),
        mcp_tool: true,
        mcp_stream: spec.stream,
        ..Default::default()
    }
}

fn build_tool_route(
    spec: &ToolRouteSpec,
    api_state: crate::api::HarvestApiState,
    tool_middleware: Option<&crate::plugin::McpToolMiddlewareFn>,
    role_auth_enabled: bool,
) -> autumn_web::Route {
    use axum::routing::MethodRouter;

    let path: &'static str = leak(spec.path.clone());
    let operation_id: &'static str = leak(spec.operation_id.clone());
    let workflow: &'static str = leak(spec.workflow.clone());
    let gate_state = api_state.clone();

    let handler: MethodRouter<autumn_web::AppState> = match spec.kind {
        ToolKind::Start => axum::routing::post(
            move |headers: axum::http::HeaderMap, Json(body): Json<serde_json::Value>| {
                let api_state = api_state.clone();
                // Boxed: the delegated start handler's future is large
                // (clippy::large_futures) and this is a cold edge path.
                async move { Box::pin(start_tool(api_state, workflow, headers, body)).await }
            },
        ),
        ToolKind::DagStart => axum::routing::post(
            move |headers: axum::http::HeaderMap, Json(body): Json<serde_json::Value>| {
                let api_state = api_state.clone();
                // Boxed: mirrors ToolKind::Start (large delegated future).
                async move { Box::pin(start_dag_tool(api_state, workflow, headers, body)).await }
            },
        ),
        ToolKind::Status => axum::routing::get(move |Path(handle): Path<String>| {
            let api_state = api_state.clone();
            async move { status_tool(api_state, workflow, &handle).await }
        }),
        ToolKind::Signal => axum::routing::post(
            move |Path((handle, signal_name)): Path<(String, String)>,
                  headers: axum::http::HeaderMap,
                  Json(payload): Json<serde_json::Value>| {
                let api_state = api_state.clone();
                async move {
                    signal_tool(api_state, workflow, handle, signal_name, headers, payload).await
                }
            },
        ),
        ToolKind::Update => {
            #[expect(clippy::expect_used, reason = "an update spec always names its update")]
            let update: &'static str = leak(
                spec.update
                    .clone()
                    .expect("Update spec always carries the update name"),
            );
            axum::routing::post(
                move |Path(handle): Path<String>, Json(body): Json<serde_json::Value>| {
                    let api_state = api_state.clone();
                    async move { update_tool(api_state, workflow, update, handle, body).await }
                },
            )
        }
        ToolKind::Watch => axum::routing::get(move |Path(handle): Path<String>| {
            let api_state = api_state.clone();
            async move { watch_tool(api_state, workflow, &handle).await }
        }),
    };
    let handler = layer_tool_route(
        handler,
        &gate_state,
        spec.kind.is_mutation(),
        tool_middleware,
        role_auth_enabled,
    );

    let api_doc = build_tool_api_doc(spec, path, operation_id);

    autumn_web::Route {
        method: method_for(spec.method),
        path,
        handler,
        name: operation_id,
        api_doc,
        api_version: None,
        sunset_opt_out: false,
        repository: None,
        idempotency: autumn_web::RouteIdempotency::Direct,
        // Inherit the global request-timeout deadline (autumn-web 0.6).
        timeout: autumn_web::RouteTimeout::Inherit,
        // The class that a route macro sets when it names none (since autumn-web 0.9).
        criticality: autumn_web::Criticality::Default,
        // Generated API routes carry no SEO meta (since autumn-web 0.7): EMPTY is
        // what a route attribute without `seo(...)` produces.
        seo: autumn_web::SeoRouteDefaults::EMPTY,
        // The group of the plugin that registers the route (since autumn-web 0.10).
        group: None,
    }
}

/// Apply the auth layers of a generated tool route to `handler`.
///
/// The MCP Tasks route (issue #2005) takes the same stack as a mutating tool,
/// so both routes share this function.
pub(crate) fn layer_tool_route(
    handler: axum::routing::MethodRouter<autumn_web::AppState>,
    api_state: &crate::api::HarvestApiState,
    is_mutation: bool,
    tool_middleware: Option<&crate::plugin::McpToolMiddlewareFn>,
    role_auth_enabled: bool,
) -> axum::routing::MethodRouter<autumn_web::AppState> {
    // Issue #776: under the read-only operator role, a mutating tool must
    // 403 a read-only principal. These routes are app-level (outside the
    // `enforce_read_only_class` layer on the nested management router), so they
    // carry their own class gate. It is applied FIRST (inner). The auth
    // middleware below wraps it (outer) and sets the `Session` extension
    // *before* this gate reads it. The management router uses the same order:
    // `enforce_read_only_class` inner, embedder auth outer. One gate on the
    // route closes both invocation paths: the direct HTTP path AND the `/mcp`
    // JSON-RPC `tools/call` envelope. That envelope re-dispatches through this
    // route with the caller's forwarded credential.
    let handler = if role_auth_enabled && is_mutation {
        handler.layer(axum::middleware::from_fn(
            crate::api::enforce_read_only_mcp_mutation,
        ))
    } else {
        handler
    };
    // Issue #1802: outside `dev`, this gate refuses a mutating tool call with
    // no credential. A declared boundary, an admin session or the opt-out
    // admits it. It sits inside the auth middleware below, so it reads the
    // `Session` that middleware sets.
    let handler = if is_mutation {
        handler.layer(axum::middleware::from_fn_with_state(
            api_state.clone(),
            crate::api::require_mutation_auth_by_method,
        ))
    } else {
        handler
    };
    // Issue #1977: a tool starts or reads a run with no tenant check, so a
    // tenant-bound caller never reaches one. This gate sits inside the auth
    // middleware below, so it sees the `VerifiedTenant` that middleware sets.
    let handler = handler.layer(axum::middleware::from_fn(
        crate::tenant::refuse_tenant_bound_mcp_tool,
    ));
    // Issue #597 hardening: these routes are registered via
    // `AppBuilder::routes(...)`, not `nest()`. So the management API's auth
    // layer, which wraps only the nested router, never sees them. Neither does
    // autumn-web's `secure_mcp`, which gates only the `/mcp` envelope. So the
    // layer from `HarvestPlugin::api_with_auth` wraps this handler directly.
    // The route then requires the same credential either way.
    match tool_middleware {
        Some(mw) => mw(handler),
        None => handler,
    }
}

fn method_for(method: &str) -> axum::http::Method {
    match method {
        "GET" => axum::http::Method::GET,
        "POST" => axum::http::Method::POST,
        other => unreachable!("unsupported MCP tool method {other}"),
    }
}

// ── Tool handlers ────────────────────────────────────────────────────────────

/// Parse the handle, route to the owning shard, load the execution row, and
/// verify it belongs to `workflow`. A mismatching handle returns the same 404
/// an unknown handle does, so one workflow's tools cannot be used as an
/// existence oracle for another's executions.
#[allow(clippy::result_large_err)]
async fn load_owned_execution(
    api_state: &crate::api::HarvestApiState,
    workflow: &str,
    handle: &str,
) -> Result<autumn_harvest::models::WorkflowExecution, axum::response::Response> {
    use axum::response::IntoResponse;

    let exec_id = crate::api::parse_execution_id(handle).map_err(IntoResponse::into_response)?;
    let mut conn = crate::api::db_conn_for_execution(api_state, exec_id)
        .await
        .map_err(IntoResponse::into_response)?;
    let execution = crate::api::load_execution(&mut conn, exec_id)
        .await
        .map_err(|e| crate::api::map_error(e).into_response())?;
    if execution.workflow_name != workflow {
        return Err(autumn_web::error::AutumnError::not_found_msg(format!(
            "workflow execution {handle}"
        ))
        .into_response());
    }
    Ok(execution)
}

/// `start_{wf}` — delegate straight to the management API's start handler
/// with only the input set (server-generated `workflow_id`).
///
/// Input-schema validation is intentionally *not* duplicated here. The
/// delegated `start_workflow` validates against the workflow's published
/// `WorkflowInfo::input_schema` (issue #373). It reads the live runtime
/// registry, not a schema snapshot captured at `Plugin::build()` time. It
/// also writes the audit record for a rejected request. A second check here
/// fails no earlier, because both checks are pure and in-memory. It would add
/// a second source of truth for the schema. A rejected MCP attempt would also
/// leave no audit trail.
pub(crate) async fn start_tool(
    api_state: crate::api::HarvestApiState,
    workflow: &'static str,
    headers: axum::http::HeaderMap,
    body: serde_json::Value,
) -> axum::response::Response {
    // A SQLite app starts through its handle (issue #2471).
    #[cfg(feature = "sqlite")]
    if let Some(sqlite) = api_state.sqlite_files() {
        return match sqlite {
            Ok(files) => {
                crate::sqlite::mcp::start_tool(files, &api_state, workflow, headers, body).await
            }
            Err(error) => axum::response::IntoResponse::into_response(error),
        };
    }
    Box::pin(crate::api::start_workflow(
        Extension(api_state),
        Path(workflow.to_string()),
        None,
        None,
        headers,
        Ok(Json(crate::api::StartWorkflowRequest::from_input(body))),
    ))
    .await
}

/// `start_{dag}` — delegate to the real DAG trigger pipeline
/// (`trigger_dag_run_inner`, shared with `POST /dags/{name}/trigger`), *not*
/// the generic `start_workflow` path.
///
/// A unified DAG's shadow `WorkflowInfo` would let `start_workflow` admit a
/// run directly. That would bypass the DAG admission gates (issue #377). It
/// would also bypass the `max_active_runs` and paused checks that
/// `trigger_dag_run_inner` -> `trigger_unified_dag` applies. An MCP call could
/// then start more concurrent DAG runs than the operator policy allows. The
/// shared inner implementation keeps admission identical to the HTTP route.
///
/// It passes its own `route` label, not `trigger_dag_run`'s
/// `"POST /dags/{dag_name}/trigger"` string. So the audit trail names the MCP
/// tool that the trigger came through, not the classic HTTP route.
///
/// The request body, if any, becomes the DAG's `conf`, as in the
/// `{"conf": ...}` shape of `DagTriggerRequest`. A `null` or absent body means
/// no `conf` override, which is the HTTP route's own default.
async fn start_dag_tool(
    api_state: crate::api::HarvestApiState,
    dag_name: &'static str,
    headers: axum::http::HeaderMap,
    body: serde_json::Value,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    // A SQLite app triggers through its handle (issue #2934).
    #[cfg(feature = "sqlite")]
    if let Some(sqlite) = api_state.sqlite_files() {
        return match sqlite {
            Ok(files) => {
                crate::sqlite::dags::start_tool(files, &api_state, dag_name, headers, body).await
            }
            Err(error) => error.into_response(),
        };
    }
    let conf = if body.is_null() { None } else { Some(body) };
    Box::pin(crate::api::trigger_dag_run_inner(
        &api_state,
        dag_name.to_string(),
        &headers,
        crate::api::DagTriggerRequest::from_conf(conf),
        "MCP tool: start_{dag}",
    ))
    .await
    .into_response()
}

/// Response body of `{wf}_status` — a compact durable-state snapshot.
#[derive(Debug, serde::Serialize)]
struct McpStatusResponse {
    execution_id: String,
    workflow_name: String,
    workflow_id: String,
    state: String,
    is_terminal: bool,
    current_details: Option<String>,
    output: Option<serde_json::Value>,
    error: Option<String>,
    started_at: jiff::Timestamp,
    completed_at: Option<jiff::Timestamp>,
}

impl McpStatusResponse {
    fn from_execution(execution: autumn_harvest::models::WorkflowExecution) -> Self {
        let is_terminal = crate::api::is_terminal_state(&execution.state);
        Self {
            execution_id: execution.id.to_string(),
            workflow_name: execution.workflow_name,
            workflow_id: execution.workflow_id,
            state: execution.state,
            is_terminal,
            current_details: execution.current_details,
            output: execution.output,
            error: execution.error,
            started_at: execution.started_at,
            completed_at: execution.completed_at,
        }
    }
}

/// `{wf}_status` — read the durable execution row.
///
/// A `FAILED` or `CONTINUED_AS_NEW` row follows the retry and continue-as-new
/// chain, as the `/result` HTTP endpoint does (issue #527). So a
/// continued-as-new run reports its successor's real state, output and error.
/// It does not report a dead-end sentinel with null output. Other states need
/// no extra lookup.
async fn status_tool(
    api_state: crate::api::HarvestApiState,
    workflow: &'static str,
    handle: &str,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    #[cfg(feature = "sqlite")]
    if let Some(files) = api_state.sqlite_files() {
        return match crate::sqlite::mcp::exec_handle(files, handle).await {
            Ok(handle_) => crate::sqlite::mcp::status_tool(handle_, workflow, handle).await,
            Err(error) => axum::response::IntoResponse::into_response(error),
        };
    }
    let execution = match load_owned_execution(&api_state, workflow, handle).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    let execution = match resolve_if_chained(&api_state, execution).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    Json(McpStatusResponse::from_execution(execution)).into_response()
}

/// Follow the retry/continue-as-new chain when `execution` is a dead-end
/// (`FAILED` or `CONTINUED_AS_NEW`) row.
///
/// Other rows return unchanged. `load_owned_execution` already loaded them,
/// so a second reload is not necessary.
#[allow(clippy::result_large_err)]
pub(crate) async fn resolve_if_chained(
    api_state: &crate::api::HarvestApiState,
    execution: autumn_harvest::models::WorkflowExecution,
) -> Result<autumn_harvest::models::WorkflowExecution, axum::response::Response> {
    if !matches!(execution.state.as_str(), "FAILED" | "CONTINUED_AS_NEW") {
        return Ok(execution);
    }
    let exec_id = autumn_harvest::ExecutionId::from_uuid(execution.id);
    crate::api::resolve_terminal_workflow_execution(api_state, exec_id)
        .await
        .map_err(autumn_web::prelude::IntoResponse::into_response)
}

/// The audit route of a `signal_{wf}` refusal.
pub const SIGNAL_TOOL_ROUTE: &str = "MCP tool: signal_{wf}";

/// Refuse a reserved signal name on `signal_{wf}` (issue #2972).
///
/// The tool checks first, before the ownership check and the chain walk. So
/// a forge gets `403` for any handle, as on the by-id signal route. The row
/// takes the operation `workflow.signal`, as the generic signal route does.
async fn refuse_reserved_signal_tool(
    api_state: &crate::api::HarvestApiState,
    handle: &str,
    signal_name: &str,
    headers: &axum::http::HeaderMap,
) -> Option<axum::response::Response> {
    let (actor, source, request_id) = crate::api::audit_context(headers, api_state);
    let audit = crate::api::RefusalAudit {
        request_id: request_id.as_deref(),
        ..crate::api::RefusalAudit::workflow(
            &actor,
            autumn_harvest::audit::OP_WORKFLOW_SIGNAL,
            Some(handle),
            SIGNAL_TOOL_ROUTE,
            &source,
        )
    };
    crate::api::refuse_reserved_signal(
        api_state,
        signal_name,
        crate::api::AnswerRouteForm::Execution,
        &audit,
    )
    .await
}

/// `signal_{wf}` — ownership check, then delegate to the standalone signal
/// handler (inherits Idempotency-Key header support).
///
/// A reserved signal name gets `403` on both backends, before any read.
async fn signal_tool(
    api_state: crate::api::HarvestApiState,
    workflow: &'static str,
    handle: String,
    signal_name: String,
    headers: axum::http::HeaderMap,
    payload: serde_json::Value,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    if let Some(response) =
        refuse_reserved_signal_tool(&api_state, &handle, &signal_name, &headers).await
    {
        return response;
    }
    #[cfg(feature = "sqlite")]
    if let Some(files) = api_state.sqlite_files() {
        return match crate::sqlite::mcp::exec_handle(files, &handle).await {
            Ok(handle_) => {
                crate::sqlite::mcp::signal_tool(
                    handle_,
                    &api_state,
                    workflow,
                    &handle,
                    signal_name,
                    headers,
                    payload,
                )
                .await
            }
            Err(error) => axum::response::IntoResponse::into_response(error),
        };
    }
    let execution = match load_owned_execution(&api_state, workflow, &handle).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    // The handle can name a predecessor that has since continued-as-new. The
    // signal path rejects a terminal execution, so the stale id would fail.
    // But status_ and watch_ follow the chain and report the run as live. So
    // resolve to the live successor first.
    let execution = match resolve_if_chained(&api_state, execution).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    crate::api::signal_workflow(
        Extension(api_state),
        Path((execution.id.to_string(), signal_name)),
        Query(crate::api::SignalQuery::default()),
        headers,
        Json(payload),
    )
    .await
    .into_response()
}

/// `{wf}_update_{name}` — ownership check, then delegate to the update-admit
/// handler with its synchronous default (`wait=completed`, 30 s timeout).
async fn update_tool(
    api_state: crate::api::HarvestApiState,
    workflow: &'static str,
    update: &'static str,
    handle: String,
    body: serde_json::Value,
) -> axum::response::Response {
    #[cfg(feature = "sqlite")]
    if let Some(files) = api_state.sqlite_files() {
        return match crate::sqlite::mcp::exec_handle(files, &handle).await {
            Ok(handle_) => {
                crate::sqlite::mcp::update_tool(
                    handle_, &api_state, workflow, update, &handle, body,
                )
                .await
            }
            Err(error) => axum::response::IntoResponse::into_response(error),
        };
    }
    let execution = match load_owned_execution(&api_state, workflow, &handle).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    // Same chain resolution as signal_tool. An update against a sealed
    // predecessor id would fail, although the successor is still live.
    let execution = match resolve_if_chained(&api_state, execution).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    crate::api::admit_update(
        Extension(api_state),
        Path((execution.id.to_string(), update.to_string())),
        Query(crate::api::AdmitUpdateQuery::default()),
        Json(crate::api::AdmitUpdateRequest::new(body)),
    )
    .await
}

/// `{wf}_watch` — SSE stream of progress frames driven by the shard's
/// LISTEN/NOTIFY `harvest_events` channel (no polling). autumn-web's MCP layer
/// projects each frame as a `notifications/progress` message; the terminal
/// `event: result` frame becomes the final `tools/call` result.
///
/// Frame contract:
/// - progress frames: `{"progress": <n>, "message": <current_details|state>}`
///   (numeric `progress` opts into structured MCP progress forwarding);
/// - terminal frame: `event: result`, data `{"state", "output", "error"}`;
/// - lost-listener frame: `event: error`, data `{"error": <message>}`, sent
///   only if the stream's underlying LISTEN/NOTIFY connection is lost before
///   a terminal state is observed (see below).
///
/// Modeled on the management API's `stream_execution_events` (listener
/// connected *before* the snapshot read so no event is missed; bounded
/// channel; pooled connection released while idle). A `FAILED`-with-retry or
/// `CONTINUED_AS_NEW` row follows the same chain as `{wf}_status` (issue
/// #527). That happens at subscribe time and at each mid-watch
/// continue-as-new. So the terminal frame reports the successor's real
/// outcome, not a dead-end sentinel.
#[allow(clippy::too_many_lines)]
async fn watch_tool(
    api_state: crate::api::HarvestApiState,
    workflow: &'static str,
    handle: &str,
) -> axum::response::Response {
    use autumn_harvest::notify::{WorkflowEventListener, WorkflowEventWaitOutcome};
    use axum::response::IntoResponse as _;
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures::SinkExt as _;

    // SQLite has no `LISTEN`, so its watch polls the file (issue #2471).
    #[cfg(feature = "sqlite")]
    if let Some(files) = api_state.sqlite_files() {
        return match crate::sqlite::mcp::exec_handle(files, handle).await {
            Ok(handle_) => {
                crate::sqlite::mcp::watch_tool(
                    handle_,
                    workflow,
                    handle,
                    api_state.sse_keepalive_interval(),
                    api_state.sse_buffer_depth(),
                )
                .await
            }
            Err(error) => axum::response::IntoResponse::into_response(error),
        };
    }

    let exec_id = match crate::api::parse_execution_id(handle) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };

    // LISTEN before the snapshot read: an event committed between the two is
    // caught by the first notification instead of being lost. Continue-as-new
    // successors always live on the same shard, so one listener connection
    // covers the whole chain, also after a jump to a successor's exec_id.
    //
    // Resolved through the forwarding pointer, not `exec_id.shard()` (issue
    // #1317). A rebalanced execution's origin shard is not where
    // `load_owned_execution` below actually finds it. This LISTEN
    // connection must open against the same database, or every
    // notification for the chain is missed.
    let Some(shard) = crate::api::resolve_shard_best_effort(&api_state, exec_id).await else {
        return crate::api::map_error(autumn_harvest::error::HarvestError::ShardUnavailable {
            shard_id: exec_id.shard().as_i32(),
            reason: format!("could not resolve the current shard for {exec_id}"),
        })
        .into_response();
    };
    let notification_url = match api_state.sse_notification_url(shard) {
        Ok(url) => url,
        Err(e) => return crate::api::map_error(e).into_response(),
    };
    let listener = match WorkflowEventListener::connect(&notification_url).await {
        Ok(l) => l,
        Err(e) => return crate::api::map_error(e).into_response(),
    };

    let execution = match load_owned_execution(&api_state, workflow, handle).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    // Jump straight to the active successor if the handle already names a
    // dead-end row (matches `{wf}_status`'s chain-following).
    let execution = match resolve_if_chained(&api_state, execution).await {
        Ok(execution) => execution,
        Err(response) => return response,
    };
    let exec_id = autumn_harvest::ExecutionId::from_uuid(execution.id);

    let keepalive_interval = api_state.sse_keepalive_interval();
    let buffer_depth = api_state.sse_buffer_depth();
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Event, std::convert::Infallible>>(
        buffer_depth.max(1),
    );

    let api_clone = api_state.clone();
    tokio::spawn(async move {
        let result_frame = |execution: &autumn_harvest::models::WorkflowExecution| {
            Event::default().event("result").data(
                serde_json::json!({
                    "state": execution.state,
                    "output": execution.output,
                    "error": execution.error,
                })
                .to_string(),
            )
        };
        let progress_frame = |n: u64, execution: &autumn_harvest::models::WorkflowExecution| {
            let message = execution
                .current_details
                .clone()
                .unwrap_or_else(|| execution.state.clone());
            Event::default()
                .data(serde_json::json!({ "progress": n, "message": message }).to_string())
        };

        if crate::api::is_terminal_state(&execution.state) {
            let _ = tx.send(Ok(result_frame(&execution))).await;
            return;
        }

        // Initial snapshot frame so the subscriber sees progress immediately.
        let mut progress: u64 = 1;
        if tx
            .send(Ok(progress_frame(progress, &execution)))
            .await
            .is_err()
        {
            return;
        }

        let mut listener = listener;
        let mut listener_shard = shard;
        let mut exec_id = exec_id;
        loop {
            // Shard-residence rebind (issue #1317).
            // The doc comment above guarantees a continue-as-new successor
            // stays on the same shard, so tracking `exec_id` alone covers
            // that case. It says nothing about a shard-rebalance migration,
            // which is a different mechanism. The listener would stay
            // bound to the shard it first resolved. Once the watched
            // execution migrates, that silently degrades wakeups from
            // event-driven to poll-only cadence (bounded by `wait_timeout`
            // below).
            if let Ok(pool) = api_clone.storage_pool()
                && let Ok(current_shard) = autumn_harvest::shard_rebalance::resolve_execution_shard(
                    pool.sharded_pool(),
                    exec_id,
                )
                .await
                && current_shard != listener_shard
                && let Ok(url) = api_clone.sse_notification_url(current_shard)
                && let Ok(l) = WorkflowEventListener::connect(&url).await
            {
                listener = l;
                listener_shard = current_shard;
            }

            // 2x keepalive so the KeepAlive wrapper pings between wakeups; a
            // TimedOut wakeup re-checks terminal state as a missed-NOTIFY
            // safety net without emitting a progress frame.
            let wait_timeout = keepalive_interval.saturating_mul(2);
            let emit_progress = match listener.wait_for_notification_timeout(wait_timeout).await {
                Ok(WorkflowEventWaitOutcome::Notification(payload)) => {
                    if payload.workflow_exec_id != exec_id.as_uuid() {
                        continue;
                    }
                    true
                }
                Ok(WorkflowEventWaitOutcome::TimedOut) => false,
                Ok(WorkflowEventWaitOutcome::ChannelClosed) | Err(_) => {
                    // The listener connection is gone. A silent stream end
                    // would look like "workflow still running, nothing to
                    // report yet". So say so explicitly.
                    let _ = tx
                        .send(Ok(Event::default().event("error").data(
                            serde_json::json!({
                                "error": "watch stream lost its event listener connection \
                                          before the execution reached a terminal state"
                            })
                            .to_string(),
                        )))
                        .await;
                    break;
                }
            };
            // `tx.send` below runs only when there is a frame to emit. So a
            // client that drops during a quiet (TimedOut) stretch goes
            // unnoticed. This task and its DB polling would then leak until
            // the watched execution terminates.
            if tx.is_closed() {
                break;
            }

            let refreshed = match crate::api::db_conn_for_execution(&api_clone, exec_id).await {
                Ok(mut conn) => match crate::api::load_execution(&mut conn, exec_id).await {
                    Ok(execution) => execution,
                    Err(_) => continue,
                },
                Err(_) => continue,
            };
            // A chain resolution error (e.g. a transient DB error) counts as
            // no update this tick. The next wakeup retries; the stream stays.
            let Ok(refreshed) = resolve_if_chained(&api_clone, refreshed).await else {
                continue;
            };
            if refreshed.id != exec_id.as_uuid() {
                // Continue-as-new happened mid-watch: track the successor
                // going forward so subsequent NOTIFY filtering and polling
                // target the execution that is actually still active.
                exec_id = autumn_harvest::ExecutionId::from_uuid(refreshed.id);
            }

            if crate::api::is_terminal_state(&refreshed.state) {
                let _ = tx.send(Ok(result_frame(&refreshed))).await;
                break;
            }
            if emit_progress {
                progress += 1;
                if tx
                    .send(Ok(progress_frame(progress, &refreshed)))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    });

    Sse::new(rx)
        .keep_alive(KeepAlive::new().interval(keepalive_interval))
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wf(name: &'static str, mcp: bool) -> WorkflowInfo {
        WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            name,
            module: "tests",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: None,
            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
            mcp,
        }
    }

    fn upd(name: &'static str, workflow: &'static str, mcp: bool) -> UpdateHandlerInfo {
        UpdateHandlerInfo {
            name,
            workflow,
            module: "tests",
            input_type_hint: "ApproveRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp,
            description: None,
            arg_schema: None,
            response_schema: None,
        }
    }

    /// `has_shadow_workflow = true` mirrors a unified DAG (macro emits
    /// `workflow_handler: Some(...)`); `false` mirrors a classic
    /// (pre-unified) DAG, which never produces a shadow `WorkflowInfo`.
    fn dag_info(name: &'static str, has_shadow_workflow: bool) -> DagInfo {
        DagInfo {
            name,
            module: "tests",
            schedule: None,
            catchup: false,
            max_active_runs: 1,
            default_queue: None,
            builder: |_| {},
            workflow_handler: has_shadow_workflow
                .then_some(|_ctx, input| Box::pin(async move { Ok(input) })),
            jitter: std::time::Duration::ZERO,
            overlap_policy: autumn_harvest::policy::OverlapPolicy::Skip,
            buffer_all_max: 100,
            owner: None,
            runbook_url: None,
            severity: None,
            mcp: false,
            execution_timeout: None,
            sla: None,
        }
    }

    /// A unified DAG containing a signal-gate node (issue #746). Its builder
    /// registers an `approval` gate, so `DagInfo::consumes_signals()` is true
    /// and the DAG regains its `signal_{dag}` MCP tool.
    fn dag_info_with_gate(name: &'static str) -> DagInfo {
        DagInfo {
            builder: |dag| {
                let _ = dag.signal_gate("approval");
            },
            // `execution_timeout`/`sla` (issue #743) come from the
            // `..dag_info(name, true)` base below. `..base` must be the last
            // item in a struct literal, so they are NOT re-listed here.
            ..dag_info(name, true)
        }
    }

    fn order_input_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": { "order_id": {"type": "string"}, "amount": {"type": "integer"} },
            "required": ["order_id"]
        })
    }

    #[test]
    fn tool_kind_is_mutation_classifies_the_read_only_boundary() {
        // Issue #776 (F1): the read-only role gates a tool by this predicate.
        // Mutations (start/dag-start/signal/update) must be true; reads
        // (status/watch) false, or a read-only principal would be wrongly
        // denied a read tool / wrongly allowed a write tool.
        assert!(ToolKind::Start.is_mutation());
        assert!(ToolKind::DagStart.is_mutation());
        assert!(ToolKind::Signal.is_mutation());
        assert!(ToolKind::Update.is_mutation());
        assert!(!ToolKind::Status.is_mutation());
        assert!(!ToolKind::Watch.is_mutation());
    }

    #[test]
    fn collect_descriptors_filters_non_mcp_workflows() {
        let descriptors = collect_descriptors(&[wf("plain", false), wf("exposed", true)], &[], &[]);
        assert_eq!(descriptors.len(), 1);
        assert_eq!(descriptors[0].name, "exposed");
        assert_eq!(
            descriptors[0].updates,
            [] as [crate::mcp_tools::McpUpdateDescriptor; 0]
        );
    }

    /// A reserved workflow type gets no MCP tool, on either the tool route or
    /// the task route (issue #2972). A start tool of it would be a generic
    /// start ingress.
    #[test]
    fn collect_descriptors_excludes_each_reserved_workflow_type() {
        for reserved in autumn_harvest_agent::RESERVED_WORKFLOW_TYPES {
            let workflows = [wf(reserved, true), wf("plain_flow", true)];
            for descriptors in [
                collect_descriptors(&workflows, &[], &[]),
                collect_task_descriptors(&workflows, &[], &[]),
            ] {
                let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
                assert_eq!(names, vec!["plain_flow"], "{reserved} must get no tool");
            }
        }
    }

    /// Regression test (issue #597, PR #908). A debounced or batched start
    /// defers admission and can return 202 Accepted with no `execution_id`.
    /// That breaks the "durable handle immediately" contract of every tool.
    /// Such workflows must never be exposed.
    #[test]
    fn collect_descriptors_excludes_debounced_and_batched_workflows() {
        let debounced =
            wf("debounced_flow", true).with_debounce(autumn_harvest::debounce::DebouncePolicy {
                key_expr: "tenant_id",
                window: std::time::Duration::from_secs(30),
                max_wait: None,
            });
        let batched =
            wf("batched_flow", true).with_batch(autumn_harvest::event_batch::BatchPolicy {
                key_expr: "tenant_id".to_string(),
                max_size: 10,
                max_wait: std::time::Duration::from_secs(10),
            });
        let plain = wf("plain_flow", true);

        let descriptors = collect_descriptors(&[debounced, batched, plain], &[], &[]);

        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["plain_flow"],
            "debounced/batched workflows must be excluded, plain ones kept"
        );
    }

    /// Regression test (issue #597, PR #908). Two differently named workflows
    /// can generate the same MCP operation id. `invoice_status`'s start tool
    /// (`start_invoice_status`) collides with `start_invoice`'s status tool.
    /// autumn-web's tool derivation keeps only the first registration and
    /// drops the rest. So an unchecked collision would hide a tool of one
    /// exposed workflow. The first-seen workflow must be kept in full. The
    /// colliding one must be excluded entirely, not exposed with a missing tool.
    #[test]
    fn collect_descriptors_excludes_workflows_with_colliding_generated_tool_names() {
        let descriptors = collect_descriptors(
            &[wf("invoice_status", true), wf("start_invoice", true)],
            &[],
            &[],
        );

        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["invoice_status"],
            "the first-registered workflow must be kept; the colliding one excluded entirely"
        );
    }

    /// Regression test (issue #597, PR #908): the collision tie-break must
    /// follow *registration* order, not alphabetical order.
    /// Registering `start_invoice` (which sorts *after* `invoice_status`
    /// alphabetically) FIRST must keep `start_invoice`, not silently flip
    /// the winner to whichever name sorts first.
    #[test]
    fn collect_descriptors_collision_tie_break_follows_registration_order_not_alphabetical() {
        let descriptors = collect_descriptors(
            &[wf("start_invoice", true), wf("invoice_status", true)],
            &[],
            &[],
        );

        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["start_invoice"],
            "start_invoice was registered first and must win the collision, regardless of \
             alphabetical order"
        );
    }

    /// Regression test for the collision order (issue #597, PR #908). When a
    /// name is registered more than once, the registration that determines
    /// "registered first" for collision purposes must be the
    /// *effective* (last, runtime-executed) registration. It must not be the
    /// first, possibly-superseded mention of the name.
    /// `invoice_status`'s effective registration (the third entry) comes
    /// after `start_invoice`'s only registration (the second entry). So
    /// `start_invoice` must win the `start_invoice_status` collision. That
    /// holds although `invoice_status` was *mentioned* first, as a
    /// superseded, non-mcp registration.
    #[test]
    fn collect_descriptors_collision_order_uses_effective_registration_not_first_mention() {
        let descriptors = collect_descriptors(
            &[
                wf("invoice_status", false), // superseded, non-mcp
                wf("start_invoice", true),
                wf("invoice_status", true), // effective registration
            ],
            &[],
            &[],
        );

        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["start_invoice"],
            "start_invoice's only (and thus effective) registration precedes \
             invoice_status's effective (third-entry) registration, so start_invoice must win \
             the collision, got: {names:?}"
        );
    }

    /// A workflow whose own update-derived operation id collides with
    /// another workflow's core tool name must also be excluded, not just
    /// workflow-vs-workflow collisions.
    #[test]
    fn collect_descriptors_excludes_workflows_whose_update_id_collides() {
        // Workflow "a" with an update named "watch" generates the operation
        // id "a_update_watch". Workflow "a_update" generates the same id for
        // its own watch tool ("{wf}_watch" = "a_update_watch").
        let descriptors = collect_descriptors(
            &[wf("a", true), wf("a_update", true)],
            &[upd("watch", "a", true)],
            &[],
        );

        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["a"],
            "the first-registered workflow (with its update) must be kept; the colliding \
             sibling excluded entirely"
        );
    }

    /// Regression test (issue #597, PR #908): duplicate workflow-name
    /// resolution must match `HandlerRegistry`'s runtime
    /// `HashMap<String, WorkflowInfo>` last-wins collapse. A workflow
    /// registered first with `mcp` and again *without* `mcp` must NOT be
    /// exposed. The runtime executes the later, non-mcp registration. Tools
    /// from the first would advertise a workflow that the runtime does not run.
    #[test]
    fn collect_descriptors_resolves_duplicate_names_last_wins_like_the_runtime_hashmap() {
        let descriptors = collect_descriptors(&[wf("foo", true), wf("foo", false)], &[], &[]);
        assert!(
            descriptors.is_empty(),
            "the runtime's last-wins HashMap resolves 'foo' to the non-mcp registration; \
             mcp tools must not be exposed for it, got: {descriptors:?}"
        );
    }

    /// The reverse direction: a workflow registered first without `mcp`,
    /// then again with `mcp` and a schema. The last registration wins at
    /// runtime, so the tools must use its schema and description.
    #[test]
    fn collect_descriptors_duplicate_last_registration_with_mcp_and_schema_is_exposed() {
        let descriptors = collect_descriptors(
            &[
                wf("foo", false),
                wf("foo", true)
                    .with_description("second registration")
                    .with_input_schema_fn(order_input_schema),
            ],
            &[],
            &[],
        );
        assert_eq!(descriptors.len(), 1);
        assert_eq!(descriptors[0].name, "foo");
        assert_eq!(
            descriptors[0].description.as_deref(),
            Some("second registration"),
            "must reflect the LAST registration's WorkflowInfo, matching runtime resolution"
        );
        assert_eq!(descriptors[0].input_schema, Some(order_input_schema()));
    }

    #[test]
    fn collect_descriptors_materialises_schema_and_description() {
        let info = wf("order_flow", true)
            .with_description("Processes an order")
            .with_input_schema_fn(order_input_schema);
        let descriptors = collect_descriptors(&[info], &[], &[]);
        assert_eq!(
            descriptors[0].description.as_deref(),
            Some("Processes an order")
        );
        assert_eq!(descriptors[0].input_schema, Some(order_input_schema()));
    }

    #[test]
    fn collect_descriptors_attaches_only_matching_mcp_updates() {
        let descriptors = collect_descriptors(
            &[wf("order_flow", true), wf("hidden_flow", false)],
            &[
                upd("approve", "order_flow", true),
                upd("reject", "order_flow", false), // not mcp-flagged
                upd("orphan", "hidden_flow", true), // workflow not exposed
                upd("other", "missing_flow", true), // workflow not registered
            ],
            &[],
        );
        assert_eq!(descriptors.len(), 1);
        let updates: Vec<&str> = descriptors[0]
            .updates
            .iter()
            .map(|u| u.name.as_str())
            .collect();
        assert_eq!(updates, vec!["approve"]);
        assert_eq!(descriptors[0].updates[0].input_type_hint, "ApproveRequest");
    }

    #[test]
    fn collect_descriptors_dedupes_workflows_and_updates_and_sorts() {
        let descriptors = collect_descriptors(
            &[wf("b_flow", true), wf("a_flow", true), wf("b_flow", true)],
            &[
                upd("approve", "a_flow", true),
                upd("approve", "a_flow", true),
                upd("zz", "a_flow", true),
            ],
            &[],
        );
        let names: Vec<&str> = descriptors.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, vec!["a_flow", "b_flow"], "sorted, deduped");
        let updates: Vec<&str> = descriptors[0]
            .updates
            .iter()
            .map(|u| u.name.as_str())
            .collect();
        assert_eq!(updates, vec!["approve", "zz"], "sorted, deduped");
    }

    /// Regression test (issue #597, PR #908): duplicate
    /// `(workflow, update_name)` resolution must match the runtime's own
    /// `admit_update`/`update_with_start` lookup, which is first-wins
    /// (`Iterator::find`). The first registration here is NOT `mcp`-flagged,
    /// and a later duplicate IS. That update must NOT be exposed. The runtime
    /// admits against the first, non-mcp registration. A tool from the second
    /// would advertise an update that the runtime does not run.
    #[test]
    fn collect_descriptors_update_resolves_duplicates_first_wins_like_the_runtime_find() {
        let first_non_mcp = UpdateHandlerInfo {
            name: "approve",
            workflow: "order_flow",
            module: "tests",
            input_type_hint: "FirstRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: false,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let second_mcp = UpdateHandlerInfo {
            name: "approve",
            workflow: "order_flow",
            module: "tests",
            input_type_hint: "SecondRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: true,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let descriptors =
            collect_descriptors(&[wf("order_flow", true)], &[first_non_mcp, second_mcp], &[]);
        assert_eq!(
            descriptors[0].updates.len(),
            0,
            "the runtime resolves 'approve' to the first (non-mcp) registration via \
             Iterator::find; a later mcp-flagged duplicate must not surface a tool, got: {:?}",
            descriptors[0].updates
        );
    }

    /// The reverse direction: the first registration IS `mcp`-flagged. So
    /// its schema/hint is what is advertised, even if a later duplicate for
    /// the same `(workflow, name)` differs.
    #[test]
    fn collect_descriptors_update_first_mcp_registration_wins_over_later_duplicate() {
        let first_mcp = UpdateHandlerInfo {
            name: "approve",
            workflow: "order_flow",
            module: "tests",
            input_type_hint: "FirstRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: true,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let second_mcp = UpdateHandlerInfo {
            name: "approve",
            workflow: "order_flow",
            module: "tests",
            input_type_hint: "SecondRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: true,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let descriptors =
            collect_descriptors(&[wf("order_flow", true)], &[first_mcp, second_mcp], &[]);
        assert_eq!(descriptors[0].updates.len(), 1);
        assert_eq!(
            descriptors[0].updates[0].input_type_hint, "FirstRequest",
            "must reflect the FIRST registration's hint, matching Iterator::find resolution"
        );
    }

    #[test]
    fn tool_route_specs_emit_the_full_tool_set() {
        let descriptor = McpWorkflowDescriptor {
            name: "order_flow".into(),
            description: Some("Processes an order".into()),
            input_schema: Some(order_input_schema()),
            updates: vec![McpUpdateDescriptor {
                name: "approve".into(),
                input_type_hint: "ApproveRequest".into(),
                output_type_hint: "bool".into(),
            }],
            is_dag: false,
            consumes_signals: false,
            mcp_hints: McpHints::DEFAULT,
        };
        let specs = tool_route_specs("/api/harvest/mcp", &descriptor);

        let ids: Vec<&str> = specs.iter().map(|s| s.operation_id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "start_order_flow",
                "order_flow_status",
                "signal_order_flow",
                "order_flow_update_approve",
                "order_flow_watch",
            ]
        );

        let start = &specs[0];
        assert_eq!(start.kind, ToolKind::Start);
        assert_eq!(start.method, "POST");
        assert_eq!(start.path, "/api/harvest/mcp/workflows/order_flow/start");
        assert_eq!(start.path_params, [] as [&str; 0]);
        assert_eq!(
            start.body_component.as_deref(),
            Some("HarvestMcpInput_order_flow")
        );
        assert_eq!(start.response_component, Some(START_RESULT_SCHEMA));
        assert!(!start.stream);

        let status = &specs[1];
        assert_eq!(status.method, "GET");
        assert_eq!(
            status.path,
            "/api/harvest/mcp/workflows/order_flow/{handle}/status"
        );
        assert_eq!(status.path_params, vec!["handle"]);
        assert!(status.body_component.is_none());
        assert_eq!(status.response_component, Some(STATUS_RESULT_SCHEMA));

        let signal = &specs[2];
        assert_eq!(signal.method, "POST");
        assert_eq!(
            signal.path,
            "/api/harvest/mcp/workflows/order_flow/{handle}/signal/{signal_name}"
        );
        assert_eq!(signal.path_params, vec!["handle", "signal_name"]);
        assert_eq!(
            signal.body_component.as_deref(),
            Some(SIGNAL_PAYLOAD_SCHEMA)
        );

        let update = &specs[3];
        assert_eq!(update.kind, ToolKind::Update);
        assert_eq!(update.method, "POST");
        assert_eq!(
            update.path,
            "/api/harvest/mcp/workflows/order_flow/{handle}/update/approve"
        );
        assert_eq!(update.path_params, vec!["handle"]);
        assert_eq!(
            update.body_component.as_deref(),
            Some("HarvestMcpUpdateInput_order_flow_approve")
        );
        assert_eq!(update.update.as_deref(), Some("approve"));
        assert!(
            update.description.contains("ApproveRequest"),
            "update tool description must carry the input type hint; got: {}",
            update.description
        );

        let watch = &specs[4];
        assert_eq!(watch.kind, ToolKind::Watch);
        assert_eq!(watch.method, "GET");
        assert_eq!(
            watch.path,
            "/api/harvest/mcp/workflows/order_flow/{handle}/watch"
        );
        assert!(watch.stream, "watch must be a streaming (mcp_stream) tool");
        assert!(watch.response_component.is_none());

        for spec in &specs {
            assert_eq!(spec.workflow, "order_flow");
        }
    }

    #[test]
    fn tool_route_specs_description_falls_back_when_absent() {
        let descriptor = McpWorkflowDescriptor {
            name: "bare".into(),
            description: None,
            input_schema: None,
            updates: vec![],
            is_dag: false,
            consumes_signals: false,
            mcp_hints: McpHints::DEFAULT,
        };
        let specs = tool_route_specs("/x", &descriptor);
        assert_eq!(specs.len(), 4, "start/status/signal/watch — no updates");
        assert!(specs.iter().all(|s| !s.description.is_empty()));
    }

    #[test]
    fn tool_route_specs_dag_emits_start_status_watch_only() {
        let descriptor = McpWorkflowDescriptor {
            name: "daily_etl".into(),
            description: Some("Runs the daily ETL DAG".into()),
            input_schema: None,
            updates: vec![],
            is_dag: true,
            consumes_signals: false,
            mcp_hints: McpHints::DEFAULT,
        };
        let specs = tool_route_specs("/api/harvest/mcp", &descriptor);

        let ids: Vec<&str> = specs.iter().map(|s| s.operation_id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["start_daily_etl", "daily_etl_status", "daily_etl_watch"],
            "a DAG must not surface signal_{{dag}} or any update tool"
        );

        let start = &specs[0];
        assert_eq!(
            start.kind,
            ToolKind::DagStart,
            "a DAG's start tool must route through the DAG trigger contract"
        );
        assert_eq!(start.method, "POST");
        assert_eq!(start.path, "/api/harvest/mcp/workflows/daily_etl/start");
        assert_eq!(start.response_component, Some(START_RESULT_SCHEMA));

        assert_eq!(specs[1].kind, ToolKind::Status);
        assert_eq!(specs[2].kind, ToolKind::Watch);
    }

    #[test]
    fn tool_operation_ids_dag_excludes_signal() {
        let descriptor = McpWorkflowDescriptor {
            name: "daily_etl".into(),
            description: None,
            input_schema: None,
            updates: vec![],
            is_dag: true,
            consumes_signals: false,
            mcp_hints: McpHints::DEFAULT,
        };
        assert_eq!(
            tool_operation_ids(&descriptor),
            vec!["start_daily_etl", "daily_etl_status", "daily_etl_watch"]
        );
    }

    #[test]
    fn collect_descriptors_marks_registered_dag_names_as_is_dag() {
        let descriptors = collect_descriptors(
            &[wf("daily_etl", true), wf("order_flow", true)],
            &[],
            &[dag_info("daily_etl", true)],
        );

        let dag = descriptors
            .iter()
            .find(|d| d.name == "daily_etl")
            .expect("daily_etl must be exposed");
        assert!(dag.is_dag);
        assert!(
            dag.updates.is_empty(),
            "a DAG must never have updates attached, even if one is registered for its name"
        );

        let workflow = descriptors
            .iter()
            .find(|d| d.name == "order_flow")
            .expect("order_flow must be exposed");
        assert!(!workflow.is_dag);
    }

    /// Issue #3065: the descriptor carries the export hints of a workflow. A
    /// DAG start keeps the default, even when its `WorkflowInfo` has hints.
    #[test]
    fn collect_descriptors_carries_the_mcp_hints_and_not_for_a_dag() {
        let hints = McpHints::DEFAULT
            .with_reversibility(autumn_harvest::McpReversibility::Residue)
            .with_additive_only(true)
            .with_idempotent(true);
        let descriptors = collect_descriptors(
            &[
                wf("daily_etl", true).with_mcp_hints(hints),
                wf("order_flow", true).with_mcp_hints(hints),
                wf("plain_flow", true),
            ],
            &[],
            &[dag_info("daily_etl", true)],
        );
        let by_name = |name: &str| {
            descriptors
                .iter()
                .find(|d| d.name == name)
                .map(|d| d.mcp_hints)
        };
        assert_eq!(by_name("order_flow"), Some(hints));
        assert_eq!(by_name("plain_flow"), Some(McpHints::DEFAULT));
        assert_eq!(by_name("daily_etl"), Some(McpHints::DEFAULT));
    }

    /// Issue #746: a DAG with at least one signal-gate node regains its
    /// `signal_{dag}` MCP tool, so an agent can unblock a gate. An
    /// activity-only DAG still suppresses it.
    #[test]
    fn collect_descriptors_signal_capable_dag_keeps_its_signal_tool() {
        let descriptors = collect_descriptors(
            &[wf("gated_pipeline", true), wf("plain_etl", true)],
            &[],
            &[
                dag_info_with_gate("gated_pipeline"),
                dag_info("plain_etl", true),
            ],
        );

        let gated = descriptors
            .iter()
            .find(|d| d.name == "gated_pipeline")
            .expect("gated_pipeline must be exposed");
        assert!(gated.is_dag, "gated_pipeline is a unified DAG");
        assert!(
            gated.consumes_signals,
            "a DAG with a signal-gate node must be marked consumes_signals"
        );
        let gated_ids = tool_operation_ids(gated);
        assert!(
            gated_ids.contains(&"signal_gated_pipeline".to_string()),
            "a signal-capable DAG must keep its signal_{{dag}} tool; got: {gated_ids:?}"
        );
        assert!(
            tool_route_specs("/api/harvest/mcp", gated)
                .iter()
                .any(|s| s.kind == ToolKind::Signal),
            "tool_route_specs must emit a Signal spec for a signal-capable DAG"
        );

        let plain = descriptors
            .iter()
            .find(|d| d.name == "plain_etl")
            .expect("plain_etl must be exposed");
        assert!(plain.is_dag);
        assert!(
            !plain.consumes_signals,
            "an activity-only DAG must not be marked consumes_signals"
        );
        assert!(
            !tool_operation_ids(plain).contains(&"signal_plain_etl".to_string()),
            "an activity-only DAG must still suppress its signal tool"
        );
        assert!(
            tool_route_specs("/api/harvest/mcp", plain)
                .iter()
                .all(|s| s.kind != ToolKind::Signal),
            "tool_route_specs must not emit a Signal spec for an activity-only DAG"
        );
    }

    #[test]
    fn collect_descriptors_dag_ignores_updates_registered_under_its_name() {
        let descriptors = collect_descriptors(
            &[wf("daily_etl", true)],
            &[upd("some_update", "daily_etl", true)],
            &[dag_info("daily_etl", true)],
        );
        assert_eq!(descriptors.len(), 1);
        assert!(
            descriptors[0].updates.is_empty(),
            "unified DAGs have no update handlers; a stray UpdateHandlerInfo \
             registered under the DAG's name must not be attached"
        );
    }

    /// Regression test: a classic (pre-unified) DAG has `workflow_handler:
    /// None` and no shadow `WorkflowInfo`. It must NOT mark an unrelated
    /// `#[workflow(mcp)]` workflow of the same name as `is_dag`. A DAG-name
    /// set built from *every* registered `DagInfo` would do that. The
    /// workflow's start tool would then route through `trigger_dag_run`, and
    /// its signal tool would be dropped.
    #[test]
    fn collect_descriptors_classic_dag_does_not_mistag_a_same_named_workflow() {
        let descriptors = collect_descriptors(
            &[wf("reconcile_inventory", true)],
            &[],
            &[dag_info("reconcile_inventory", false)],
        );

        let workflow = descriptors
            .iter()
            .find(|d| d.name == "reconcile_inventory")
            .expect("reconcile_inventory must be exposed");
        assert!(
            !workflow.is_dag,
            "a classic DAG (workflow_handler: None) has no shadow WorkflowInfo, \
             so it must never cause a same-named ordinary workflow to be \
             mistaken for a DAG"
        );
    }

    #[test]
    fn tools_prefix_derivation() {
        assert_eq!(tools_prefix(None, None), "/api/harvest/mcp");
        assert_eq!(tools_prefix(Some("/api/harvest"), None), "/api/harvest/mcp");
        assert_eq!(tools_prefix(Some("/custom"), None), "/custom/mcp");
        assert_eq!(
            tools_prefix(Some("/custom/"), None),
            "/custom/mcp",
            "trailing slash trimmed"
        );
        assert_eq!(
            tools_prefix(Some("/x"), Some("/tools")),
            "/tools",
            "override wins"
        );
        assert_eq!(
            tools_prefix(None, Some("/tools/")),
            "/tools",
            "override trailing slash trimmed"
        );
    }

    /// Regression test (issue #597): the fallback schema must not assert
    /// `"type": "object"`. Otherwise a multi-param (array-input) or
    /// scalar-input workflow with no published schema would advertise an
    /// `inputSchema` that rejects its own valid input.
    #[test]
    fn permissive_object_schema_carries_no_type_constraint() {
        let schema = permissive_object_schema("some description");
        assert!(
            schema.get("type").is_none(),
            "fallback schema must not assert a type, got: {schema}"
        );
        assert_eq!(schema["description"], "some description");
    }

    /// Regression test (issue #597): `record_schemas` runs once per
    /// `Plugin::build()`. Re-recording a workflow with identical content must
    /// stay a no-op. Re-recording with *different* content must resolve to
    /// the latest schema (last-write-wins), with no panic or stale entry.
    ///
    /// It uses a workflow name that no other test in this module shares.
    /// `MCP_SCHEMAS` is a process-global map, and `cargo test` runs tests in
    /// parallel. A shared name such as the common `"order_flow"` fixture
    /// would cause a cross-test race.
    #[test]
    fn record_schemas_is_idempotent_and_last_write_wins_on_divergence() {
        let first = collect_descriptors(&[wf("review_fix_schema_probe", true)], &[], &[]);
        record_schemas(&first);
        record_schemas(&first); // identical re-registration: must not panic

        let diverged = collect_descriptors(
            &[wf("review_fix_schema_probe", true).with_input_schema_fn(order_input_schema)],
            &[],
            &[],
        );
        record_schemas(&diverged); // divergent re-registration: must not panic

        let recorded = schema_map()
            .lock()
            .unwrap()
            .get(&input_schema_component("review_fix_schema_probe"))
            .cloned();
        assert_eq!(
            recorded,
            Some(order_input_schema()),
            "the latest build's schema must win"
        );
    }

    /// Regression test for the auth bypass of issue #597. MCP tool routes are
    /// registered via `AppBuilder::routes(...)`, not `nest()`. Without an
    /// explicit applier, `HarvestPlugin::api_with_auth`'s middleware never
    /// sees them. This proves that a supplied `tool_middleware` wraps every
    /// generated route's handler.
    #[tokio::test]
    async fn mcp_tool_routes_apply_the_configured_middleware() {
        use axum::response::IntoResponse as _;

        async fn deny_all(
            _req: axum::extract::Request,
            _next: axum::middleware::Next,
        ) -> axum::response::Response {
            axum::http::StatusCode::UNAUTHORIZED.into_response()
        }

        let deny_layer = axum::middleware::from_fn(deny_all);
        let tool_middleware: crate::plugin::McpToolMiddlewareFn =
            std::sync::Arc::new(move |mr| mr.layer(deny_layer.clone()));

        let descriptors = collect_descriptors(&[wf("order_flow", true)], &[], &[]);
        record_schemas(&descriptors);
        // Issue #1802: `api_with_auth` declares a boundary, which opens the
        // mutation gate. So the 401 comes from the configured middleware alone.
        let api_state = crate::api::HarvestApiState::new();
        api_state.set_admin_auth_boundary(true);
        let routes = build_mcp_tool_routes(
            "/api/harvest/mcp",
            &descriptors,
            &api_state,
            Some(&tool_middleware),
            false,
        );

        let client = autumn_web::test::TestApp::new().routes(routes).build();

        let resp = client
            .post("/api/harvest/mcp/workflows/order_flow/start")
            .json(&serde_json::json!({}))
            .send()
            .await;
        resp.assert_status(401);

        let resp = client
            .get("/api/harvest/mcp/workflows/order_flow/some-handle/status")
            .send()
            .await;
        resp.assert_status(401);
    }

    /// Without a configured middleware (`None`), a request must still reach
    /// the real handler. This pins that the module's hardening does not gate
    /// requests when the embedder never opted into `api_with_auth`. The issue #1802 gate is a
    /// separate check, so this test opens it.
    #[tokio::test]
    async fn mcp_tool_routes_are_unwrapped_when_no_middleware_is_configured() {
        let descriptors = collect_descriptors(&[wf("order_flow", true)], &[], &[]);
        record_schemas(&descriptors);
        // Issue #1802: the opt-out opens the mutation gate, so this test sees
        // the absent middleware and not the gate.
        let api_state = crate::api::HarvestApiState::new();
        api_state.set_allow_unauthenticated_mutations(true);
        let routes =
            build_mcp_tool_routes("/api/harvest/mcp", &descriptors, &api_state, None, false);

        let client = autumn_web::test::TestApp::new().routes(routes).build();

        let resp = client
            .post("/api/harvest/mcp/workflows/order_flow/start")
            .json(&serde_json::json!({}))
            .send()
            .await;
        // No middleware rejects the request with 401. The real handler fails
        // closed with a "harvest runtime is not started" 400, because this
        // no-DB test installs no runtime. So no auth layer rejected it.
        let resp = resp.assert_status(400);
        assert!(
            resp.text().contains("harvest runtime is not started"),
            "expected the real handler's fail-closed error, got: {}",
            resp.text()
        );
    }
}
