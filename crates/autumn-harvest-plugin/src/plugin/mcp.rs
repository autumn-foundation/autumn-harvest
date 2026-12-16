//! The MCP tool and task routes (issues #597 and #2005).

use std::sync::Arc;

use crate::api::HarvestApiState;
use autumn_harvest::builder::HarvestBuilder;

use super::McpToolMiddlewareFn;

/// Whether the generated MCP tool routes are about to be registered with no
/// route-level auth applied (issue #597, PR #908 hardening). Pure so the
/// decision is unit-testable without capturing `tracing` output.
#[cfg(feature = "mcp")]
pub(super) const fn mcp_tools_unprotected(
    mcp_tools_enabled: bool,
    has_tool_middleware: bool,
) -> bool {
    mcp_tools_enabled && !has_tool_middleware
}

/// The MCP settings of a plugin (issues #597, #2005 and #2471).
#[cfg(feature = "mcp")]
pub struct McpMount {
    pub tools: bool,
    pub tasks: bool,
    pub middleware: Option<McpToolMiddlewareFn>,
    pub tools_prefix: Option<String>,
    pub tasks_path: Option<String>,
    pub roles: Option<crate::roles::HarvestRoles>,
    #[cfg(feature = "oidc")]
    pub oidc: Option<crate::oidc::OidcLogin>,
    pub api_path: Option<String>,
    pub role_auth_enabled: bool,
}

/// Build the MCP tool and task routes, or `None` when both are off.
///
/// Both backends call it, so a route keeps one shape and one auth stack.
/// The routes are app-level typed routes (`AppBuilder::routes`, not
/// `nest`), so autumn-web's `mount_mcp` can project them into the tool
/// catalog. A handler fails closed until `on_startup` installs the backend.
#[cfg(feature = "mcp")]
pub fn build_mcp_routes(
    mount: McpMount,
    builder: &HarvestBuilder,
    api_state: &HarvestApiState,
) -> Option<Vec<autumn_web::Route>> {
    let McpMount {
        tools: mcp_tools_enabled,
        tasks: mcp_tasks_enabled,
        middleware: mcp_tool_middleware,
        tools_prefix: mcp_tools_prefix,
        tasks_path: mcp_tasks_path,
        roles,
        #[cfg(feature = "oidc")]
        oidc,
        api_path,
        role_auth_enabled,
    } = mount;
    if !(mcp_tools_enabled || mcp_tasks_enabled) {
        return None;
    }
    // PR #908: `HarvestPlugin` cannot detect or intercept
    // `AppBuilder::secure_mcp(...)`. That is configured on the outer app
    // builder, after this `Plugin::build` call returns. So there is no
    // way to *guarantee* these routes are protected. `secure_mcp` only gates the `/mcp` JSON-RPC
    // envelope, not a generated tool route's own direct HTTP path
    // (these are registered via `AppBuilder::routes`, not `nest`).
    // Surface the gap loudly at startup instead of leaving it silent.
    // Issue #1978: custom roles also gate the tool routes. The role
    // gate sits inside the host auth layer, which sets the roles. An
    // OIDC mount has its own tool gate, which checks the session too.
    #[cfg(feature = "oidc")]
    let mcp_tool_middleware = oidc.as_ref().map_or_else(
        || with_mcp_tool_roles(mcp_tool_middleware, roles, api_state),
        |login| Some(oidc_mcp_tool_gate(api_state.clone(), login.clone())),
    );
    #[cfg(not(feature = "oidc"))]
    let mcp_tool_middleware = with_mcp_tool_roles(mcp_tool_middleware, roles, api_state);
    if mcp_tools_unprotected(mcp_tools_enabled, mcp_tool_middleware.is_some()) {
        tracing::warn!(
            "HarvestPlugin::mcp_tools() is enabled with no HarvestPlugin::api_with_auth(..) \
             configured. autumn-web's secure_mcp(...) gates only the /mcp JSON-RPC \
             envelope, not the direct HTTP paths of the generated tool routes. Outside the \
             dev profile, the start_/signal_/update_ tool routes answer 401 to a caller \
             with no admin session (issue #1802). In the dev profile, or with \
             allow_unauthenticated_mutations(), they are reachable UNAUTHENTICATED. \
             Configure HarvestPlugin::api_with_auth(path, mw) to protect them."
        );
    }
    // Issue #2005: `secure_mcp` never covers the task route either.
    if mcp_tools_unprotected(mcp_tasks_enabled, mcp_tool_middleware.is_some()) {
        tracing::warn!(
            "HarvestPlugin::mcp_tasks() is enabled with no HarvestPlugin::api_with_auth(..) \
             configured. Outside the dev profile the task route answers 401 to a caller \
             with no admin session. Configure api_with_auth(path, mw) to protect it."
        );
    }
    let prefix = crate::mcp_tools::tools_prefix(api_path.as_deref(), mcp_tools_prefix.as_deref());
    // `.dags(...)` registers a unified DAG's shadow `WorkflowInfo` in
    // `builder.workflow_infos()`, beside ordinary workflows.
    // `collect_descriptors` reads `builder.dag_infos()` to tell them apart.
    // A DAG's start tool then goes through the DAG trigger contract, and
    // it gets no signal tool (issue #601 follow-up).
    let descriptors = crate::mcp_tools::collect_descriptors(
        builder.workflow_infos(),
        builder.update_handlers(),
        builder.dag_infos(),
    );
    let mut routes = if mcp_tools_enabled {
        crate::mcp_tools::record_schemas(&descriptors);
        crate::mcp_tools::build_mcp_tool_routes(
            &prefix,
            &descriptors,
            api_state,
            mcp_tool_middleware.as_ref(),
            // Issue #776: gate mutating MCP tools for read-only
            // principals. These routes are app-level (outside the
            // `enforce_read_only_class` layer on the nested management
            // router), so the read-only class boundary is applied here too.
            role_auth_enabled,
        )
    } else {
        Vec::new()
    };
    if mcp_tasks_enabled {
        let path = mcp_tasks_path.unwrap_or_else(|| crate::mcp_tasks::tasks_path(&prefix));
        // The task route exposes only `start_{wf}`, so a collision
        // among the other `/mcp` tool names must not drop a workflow.
        let task_descriptors = crate::mcp_tools::collect_task_descriptors(
            builder.workflow_infos(),
            builder.update_handlers(),
            builder.dag_infos(),
        );
        routes.push(crate::mcp_tasks::build_mcp_task_route(
            &path,
            &task_descriptors,
            api_state,
            mcp_tool_middleware.as_ref(),
            role_auth_enabled,
        ));
    }
    Some(routes)
}

/// Put the custom-role gate inside the tool-route auth layer (issue #1978).
///
/// `outer` is the host auth layer, if any. It runs first and sets the roles.
/// With no roles, `outer` is returned unchanged.
#[cfg(feature = "mcp")]
pub(super) fn with_mcp_tool_roles(
    outer: Option<McpToolMiddlewareFn>,
    roles: Option<crate::roles::HarvestRoles>,
    api_state: &HarvestApiState,
) -> Option<McpToolMiddlewareFn> {
    let Some(roles) = roles else {
        return outer;
    };
    let api_state = api_state.clone();
    let composed: McpToolMiddlewareFn = Arc::new(move |method_router| {
        let gated =
            method_router.layer(autumn_web::reexports::axum::middleware::from_fn_with_state(
                (api_state.clone(), roles.clone()),
                crate::roles::enforce_mcp_tool_roles,
            ));
        let Some(outer) = &outer else {
            return gated;
        };
        outer(gated)
    });
    Some(composed)
}

/// The OIDC session and role gate on each tool route (issue #1978).
#[cfg(all(feature = "mcp", feature = "oidc"))]
pub(super) fn oidc_mcp_tool_gate(
    api_state: HarvestApiState,
    login: crate::oidc::OidcLogin,
) -> McpToolMiddlewareFn {
    Arc::new(move |method_router| {
        method_router.layer(autumn_web::reexports::axum::middleware::from_fn_with_state(
            (api_state.clone(), login.clone()),
            crate::oidc::gate_mcp_tool,
        ))
    })
}
