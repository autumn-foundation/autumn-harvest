//! `GET ui/build-routing` and its four forms.
//!
//! The page merges the routing state of each file through the reads of the
//! JSON routes. It renders with the Postgres page builder. Each form writes
//! each file through the writes of the JSON routes. Each form then goes back
//! to the page with the Postgres flash or form echo.
//!
//! A form write always writes one audit row with the actor and the source
//! `ui`, as on Postgres. A write that a file refused records `failed`.

use autumn_harvest::audit::{OP_BUILD_COMPAT_DECLARE, OP_BUILD_COMPAT_REVOKE, OP_BUILD_POLICY_SET};
use autumn_harvest::types::ShardId;
use autumn_web::error::AutumnError;
use autumn_web::extract::Query;
use autumn_web::reexports::axum;
use axum::Form;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Redirect;
use maud::Markup;
use serde_json::Value;

use super::super::api::ApiState;
use super::super::build_routing::{
    Caller, Written, audit, compat_read, retire_check, routing_read, write_each,
};
use crate::ui::{
    BuildRoutingCompatForm, BuildRoutingListParams, BuildRoutingRetireForm,
    BuildRoutingSetPolicyForm, BuildRoutingView, CompatRequest, SetPolicyRequest,
};

/// The shard and the text of one failed read. A read with no shard, such
/// as the worker registry read, names the first shard.
fn shard_error(error: &Value) -> (ShardId, String) {
    let shard = error["shard_id"]
        .as_i64()
        .and_then(|id| i32::try_from(id).ok())
        .unwrap_or_default();
    let text = error["error"].as_str().unwrap_or_default().to_owned();
    (ShardId::new(shard), text)
}

/// Each line of a write that a file did not take: the failures, then the
/// conflicts.
fn write_errors<T>(written: &mut Written<T>) -> Vec<String> {
    let mut errors = std::mem::take(&mut written.errors);
    errors.append(&mut written.conflicts);
    errors
}

/// `GET ui/build-routing`: the policies, the reachability and the compat
/// pairs of each file.
pub(super) async fn page(
    State(state): State<ApiState>,
    Query(params): Query<BuildRoutingListParams>,
) -> Markup {
    let routing = routing_read(&state).await;
    let compat = compat_read(&state).await;
    let errors: Vec<(ShardId, String)> = routing
        .shard_errors
        .iter()
        .chain(&compat.shard_errors)
        .map(shard_error)
        .collect();
    let error_refs: Vec<(ShardId, &str)> = errors
        .iter()
        .map(|(shard, text)| (*shard, text.as_str()))
        .collect();
    let diverged_pairs: Vec<String> = compat
        .diverged_pairs
        .iter()
        .map(|(build, with)| format!("{build} \u{2192} {with}"))
        .collect();
    let view = BuildRoutingView {
        policies: routing.policies,
        compat: compat.entries,
        reachability: routing.reachability,
        shard_errors: &error_refs,
        diverged_queues: &routing.diverged_queues,
        diverged_compat_pairs: &diverged_pairs,
        is_multi_shard: super::super::fanout::expected(&state).len() > 1,
    };
    crate::ui::build_routing_page(view, &params)
}

/// `POST ui/build-routing/set-policy`. Admin only.
pub(super) async fn set_policy(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Form(form): Form<BuildRoutingSetPolicyForm>,
) -> Redirect {
    let request = match SetPolicyRequest::from_form(form) {
        Ok(request) => request,
        Err(redirect) => return Redirect::to(&redirect),
    };
    let (queue_name, build_id) = (request.queue_name.as_str(), request.build_id.as_str());
    let (deployment, ramp_id) = (request.deployment_name(), request.ramp_id());
    let mut written = write_each(&state, |handle| async move {
        handle
            .set_build_policy(queue_name, build_id, deployment, ramp_id)
            .await
    })
    .await;
    let errors = write_errors(&mut written);
    audit(
        &state,
        &headers,
        OP_BUILD_POLICY_SET,
        queue_name,
        crate::ui::BUILD_POLICY_SET_UI_ROUTE,
        &errors,
        Caller::Ui,
    )
    .await;
    Redirect::to(&request.done_redirect(written.applied.last(), &errors))
}

/// `POST ui/build-routing/declare-compat`. Admin only.
pub(super) async fn declare_compat(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Form(form): Form<BuildRoutingCompatForm>,
) -> Redirect {
    let request = CompatRequest::from_form(&form);
    if let Some(redirect) = request.empty_redirect() {
        return Redirect::to(&redirect);
    }
    let (build, with) = (request.build_id.as_str(), request.compatible_with.as_str());
    let mut written = write_each(&state, |handle| async move {
        handle.declare_build_compat(build, with).await
    })
    .await;
    let errors = write_errors(&mut written);
    audit(
        &state,
        &headers,
        OP_BUILD_COMPAT_DECLARE,
        &request.target(),
        crate::ui::BUILD_COMPAT_DECLARE_UI_ROUTE,
        &errors,
        Caller::Ui,
    )
    .await;
    Redirect::to(&request.declared_redirect(written.applied.last(), &errors))
}

/// `POST ui/build-routing/revoke-compat`. Admin only.
pub(super) async fn revoke_compat(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Form(form): Form<BuildRoutingCompatForm>,
) -> Redirect {
    let request = CompatRequest::from_form(&form);
    let (build, with) = (request.build_id.as_str(), request.compatible_with.as_str());
    let mut written = write_each(&state, |handle| async move {
        handle.revoke_build_compat(build, with).await
    })
    .await;
    let errors = write_errors(&mut written);
    audit(
        &state,
        &headers,
        OP_BUILD_COMPAT_REVOKE,
        &request.target(),
        crate::ui::BUILD_COMPAT_REVOKE_UI_ROUTE,
        &errors,
        Caller::Ui,
    )
    .await;
    let revoked = written.applied.iter().any(|removed| *removed);
    Redirect::to(&crate::ui::revoked_redirect(&form, revoked, &errors))
}

/// `POST ui/build-routing/retire`. Admin only. It writes nothing.
///
/// A file that fails the read fails the page, as a failed Postgres shard
/// does. A missed file could hide an open run.
pub(super) async fn retire(
    State(state): State<ApiState>,
    Form(form): Form<BuildRoutingRetireForm>,
) -> Result<Redirect, AutumnError> {
    let build_id = form.build_id.trim();
    if build_id.is_empty() {
        let redirect = crate::ui::build_routing_flash_redirect("build_id must not be empty");
        return Ok(Redirect::to(&redirect));
    }
    let reach = retire_check(&state, build_id)
        .await
        .map_err(AutumnError::service_unavailable_msg)?;
    Ok(Redirect::to(&crate::ui::retire_redirect(
        &form,
        Some(&reach),
    )))
}
