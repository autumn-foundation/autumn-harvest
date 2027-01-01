# Harvest Management API Security Posture

This document defines the supported security postures for the Harvest management
API, explains how to mount it safely in an Autumn application, and provides a
production-readiness checklist.

Harvest does not ship its own identity provider or session store. By default,
authentication and authorization are **delegated to the host Autumn application**,
exactly as Oban Web and Sidekiq Web are mounted behind Plug/Rack authentication
in their respective ecosystems. Built-in opt-in layers include
[OIDC login with custom roles](#sso-and-custom-roles-issue-1978) and
[scoped API tokens](#scoped-api-tokens-built-in-opt-in--issue-942). The
responsibility of this document is to make the API surface explicit so
embedders can make informed decisions and verify their posture before
deployment.

---

## Route classification

Every route in `harvest_api_router` belongs to exactly one of three security
classes, declared in `autumn_harvest::audit::CLASSIFIED_ROUTES`:

| Class | Description | Examples |
|---|---|---|
| `PublicSafe` | Always safe to expose without authentication | `GET /health` |
| `ReadOnly` | Reads operator state, no workflow side effects | `GET /workflows`, `GET /admin/audit` |
| `Mutating` | Modifies workflow execution or system configuration | `POST /workflows/{name}/start`, `POST /dead-letters/replay` |

### Mutating routes (must be protected in production)

The following categories carry production risk and **must** be behind
authentication middleware in any non-local deployment. Outside the `dev`
profile, Harvest refuses them with `401` when the mount declares no auth layer.
See [Fail-closed mutations](#fail-closed-mutations-issue-1802).

- **Workflow lifecycle** — `start`, `signal`, `cancel`, `reset`
- **DLQ replay/discard** — single and bulk
- **Schedule mutation** — create, pause, resume, delete
- **Batch operations** — submit fleet-wide cancel/signal jobs
- **Retention** — `run-now` forces immediate data deletion
- **External activity callbacks** — `complete`, `fail`
- **Worker drain** — triggers graceful shutdown on a live worker process

### PublicSafe routes

The `PublicSafe` routes are `GET /health`, `GET /health/live`,
`GET /health/ready` and `GET /openapi.json`. Kubernetes probes and
load-balancer health checks must reach the health paths without credentials.
Exposing them is an explicit product decision. Put all other routes behind
your authentication boundary in production.

The `/health/live` and `/health/ready` bodies hold only booleans, the shard
verdict and reason codes. Under `require_shard_readiness`, `GET /health` also
returns the full shard report, which includes database error text. See
[`operations/kubernetes-probes.md`](operations/kubernetes-probes.md).

---

## Supported postures

### Local / development (no auth)

Mount the API without middleware **and run under `AUTUMN_PROFILE=dev`**. All
routes — including every `/admin` route, every mutating route and the Vantage
dashboard — are then reachable by any caller that can open a socket to the
process, with no session, cookie or token. Suitable for local development and CI environments where the
network boundary already limits access.

```rust
HarvestPlugin::new()
    .api("/api/harvest")
```

Both halves are load-bearing (issue #1284). The admin gate
(`has_harvest_admin_access`) admits an unauthenticated caller **only** when the
deployment profile is exactly `dev` *and* no auth boundary was declared. Under
any other profile — including the default `unknown` a standalone integration
gets when it never sets one — the same mount is fail-closed and every `/admin`
route and every mutating route answers `401`, which is why `harvest preflight` against a non-dev
deployment needs a [scoped token](#scoped-api-tokens-built-in-opt-in--issue-942)
or an admin session.

A process in this posture says so, twice, so it is never a silent surprise:

- a `tracing::warn!` at startup naming the two ways to close it
  (`HarvestPlugin::api_with_auth(..)`, or a non-dev profile);
- `unauthenticated_access: true` on the `admin_auth_boundary` check in
  `GET /admin/preflight`, so a release script can gate on the field rather than
  parse a message.

A caller that *does* present an established (cookie-backed) session is still
judged by `admin_auth_session_key` even in `dev` — so an embedder running its
own auth middleware without going through `api_with_auth` keeps that gate.

### Fail-closed mutations (issue #1802)

Outside the `dev` profile, a mount with no declared auth boundary refuses
every `Mutating` route with `401`. Before this change, only the admin-gated
routes did. Workflow start, signal and update (with the with-start variants),
reset, DAG trigger, patch and retry, schedule changes, external-activity
callbacks, worker drain, Vantage form posts and MCP tool mutations were open
to any caller.

The gate covers three surfaces:

- every `Mutating` route of `harvest_api_router`, by its
  `CLASSIFIED_ROUTES` class (an unclassified route counts as `Mutating`, and
  an `OPTIONS` preflight passes);
- every Vantage `/ui` route, for any method except `GET`, `HEAD` and
  `OPTIONS`;
- every mutating MCP tool route (`start_{wf}`, `start_{dag}`, `signal_{wf}`
  and `{wf}_update_{name}`).

A request passes the gate when one of these is true:

| Condition | How to set it |
|---|---|
| The profile is `dev` | `AUTUMN_PROFILE=dev` |
| An auth boundary is declared | `HarvestPlugin::api_with_auth`, `api_with_role_auth`, or `StandaloneAdminAuth::with_admin_auth_boundary` |
| The request carries a verified scoped token | [`enable_api_tokens`](#scoped-api-tokens-built-in-opt-in--issue-942) or `StandaloneAdminAuth::with_api_tokens`, and a `mutate` token. Tokens do not cover the MCP tool routes. |
| The session carries an admin marker | the same markers the `/admin` gate reads |
| The opt-out is set | see below |

Read routes do not change. A route that already had an admin gate keeps it.
The gate runs on a matched route only, so an unknown path still answers `404`.

**Which profile is `dev`.** autumn-web reads `AUTUMN_ENV`, then
`AUTUMN_PROFILE`, then `--profile`. With none of them, a release build from
`#[autumn_web::main]` resolves to `prod`, and any other build resolves to
`dev`. So a debug build with no profile set runs with the gate open. Set the
profile explicitly in every deployment. `HarvestEmbedding` and a raw router
default to `unknown`, which is not `dev`.

**The opt-out.** `HarvestPlugin::allow_unauthenticated_mutations()`,
`StandaloneAdminAuth::allow_unauthenticated_mutations()` or
`HarvestApiState::set_allow_unauthenticated_mutations(true)` restores the
pre-#1802 posture. Outside `dev`, `HarvestPlugin` and `HarvestEmbedding` then
log a `tracing::warn!` at startup that names the open routes. A raw router
mount logs nothing. `StandaloneAdminAuth::mount` sets the state from its own
declaration, so a mount without the opt-out clears it. Use the opt-out only
while you add an auth layer.

**Visibility.** The `admin_auth_boundary` check in `GET /admin/preflight`
reports `unauthenticated_mutations: true` whenever a caller with no credential
can reach a mutating route. That is the `dev` profile, or the opt-out, with no
declared boundary. When the opt-out opens the routes outside `dev`, the check
fails and names the opt-out.

**Remote callers.** External-activity callbacks (`complete`, `fail`,
`heartbeat`) are mutating routes. Outside `dev`, a remote worker needs a
credential. A `mutate` token also admits every admin route, so prefer an auth
layer that admits the worker to the callback routes only.

**MCP callers.** A `tools/call` through `secure_mcp` replays against the tool
route with the caller's headers. Outside `dev`, a mutating tool then needs
`api_with_auth` or an admin session. A scoped token does not authorize these
routes, because the token layer wraps only the nested management router.

**Not covered.** A raw `harvest_api_router` mount has no startup hook, so it
logs no warning. Its gate still fails closed.

### Read-only operator tier (least-privilege triage)

For a support/on-call/status-dashboard principal that should **read but not
mutate**, mount with `api_with_role_auth` instead of `api_with_auth` — a single
call that adds a class-aware enforcement layer giving `403 Forbidden` on every
mutating management route (and every mutating [MCP tool](./mcp-tools.md), when
`mcp_tools()` is enabled, and the whole [MCP Tasks route](./mcp-tools.md#mcp-tasks-issue-2005)
when `mcp_tasks()` is enabled) to any principal your middleware marks read-only,
while leaving 100% of the read surface reachable. See **[the read-only operator
role guide](./operator-role.md)** for the Session claim contract, the
fail-closed guarantee, the MCP-tool coverage, and the `/ui` limitation.

### Production (host-app authentication)

Mount the API with the host application's authentication middleware. The
`api_with_auth` method applies any Tower middleware layer to the **entire**
router — every management API route, the embedded Vantage UI (`/ui/*`), and
all CLI-compatible endpoints are wrapped together because `harvest_ui_router` is
nested into the same Axum router before the middleware layer is added (see
`HarvestPlugin::build` in the plugin source). The same layer is also applied to
every generated MCP tool route.

Pass any Tower `Layer`-compatible middleware. Two common shapes are shown below.

**Session-based (web UI users)**

`autumn_web::auth::RequireAuth` checks for a named key in the session cookie.
It does **not** read the `Authorization` header and will not admit CLI bearer
tokens.

```rust
use autumn_web::auth::RequireAuth;

HarvestPlugin::new()
    // Rejects requests whose session does not contain "harvest-admin"
    .api_with_auth("/api/harvest", RequireAuth::new("harvest-admin"))
```

**Bearer-token (CLI / API clients)**

The Harvest CLI sends `Authorization: Bearer <token>` (via `--token` /
`HARVEST_TOKEN`). To validate that header, supply a Tower middleware that reads
`Authorization` rather than the session:

```rust
use axum::{extract::Request, middleware::Next, response::IntoResponse, response::Response};
use http::StatusCode;

async fn bearer_auth(req: Request, next: Next) -> Response {
    let token = req
        .headers()
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));

    // Fail closed: reject if the env var is unset or empty, or if the token
    // doesn't match. unwrap_or_default() would make "" a valid token.
    let expected = std::env::var("HARVEST_ADMIN_TOKEN").unwrap_or_default();
    if expected.is_empty() || token != Some(expected.as_str()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}

HarvestPlugin::new()
    .api_with_auth("/api/harvest", axum::middleware::from_fn(bearer_auth))
```

Replace the static token comparison with your actual validation logic (JWT
verification, database lookup, etc.).

**Unauthenticated health paths for probe traffic**

The health handlers are internal to the plugin and cannot be re-mounted
separately. To let probes reach them without credentials, use a selective
middleware that skips auth for those exact paths. `api_with_auth` applies
the layer inside the nest, so the layer sees the path without the mount
prefix:

```rust
async fn harvest_auth(req: Request, next: Next) -> Response {
    // Exact match — ends_with("/health") would also bypass /workers/health,
    // which is ReadOnly, not PublicSafe. The path has no mount prefix here.
    if matches!(
        req.uri().path(),
        "/health" | "/health/live" | "/health/ready"
    ) {
        return next.run(req).await;  // allow probe traffic through
    }
    // your bearer or session check here
    // ...
    StatusCode::UNAUTHORIZED.into_response()
}

HarvestPlugin::new()
    .api_with_auth("/api/harvest", axum::middleware::from_fn(harvest_auth))
```

Alternatively, configure your reverse proxy or ingress controller to bypass
authentication for the three health paths at the infrastructure layer.

---

## Scoped API tokens (built-in, opt-in — issue #942)

The postures above delegate authentication entirely to the host application. As
an alternative or complement, Harvest ships a first-class, least-privilege token
layer for the management API: create / list / revoke scoped, optionally-expiring,
individually-revocable API tokens, with every mutating operation attributable to
a named actor. It is a `autumn-harvest-plugin` auth layer plus two additive
config-table migrations (`20260713000000_harvest_api_tokens`,
`20261002033903_harvest_api_token_admin_scope`) — no new
`WorkflowEvent` variant, no change to `harvest_events`, no replay-determinism
impact. The deterministic execution core is untouched.

### Enabling it

Token auth is **off by default** (byte-for-byte identical to today) and turned on
with a single builder call:

```rust
let plugin = HarvestPlugin::new(/* … */)
    .enable_api_tokens();
```

This installs a token verification + scope-enforcement layer on the nested
`harvest_api_router`.

### Composed vs. standalone mode

- **Composed** — layer tokens *on top of* your existing `api_with_auth` admin
  boundary. An already-admin caller mints the first token normally through the
  API. Token auth **composes with**, never replaces, `api_with_auth`.
- **Standalone (tokens-only)** — scoped API tokens are the *only* auth, with no
  embedder admin boundary. See "First-token bootstrap" below for the
  chicken-and-egg case.

### Auth ordering

The layer inspects the `Authorization: Bearer` value:

- A bearer that **begins with `hvst_`** is treated as a Harvest token and
  verified (hash the presented secret, one indexed `SELECT`). A claimed `hvst_`
  bearer that cannot be verified because the store is unavailable is rejected
  `503` — never trusted unverified.
- A bearer that **does not begin with `hvst_`** (or an absent bearer) is passed
  through untouched, so `api_with_auth` still runs. Token auth composes with the
  embedder's own middleware rather than short-circuiting it.

### Scopes (read / mutate / admin)

A token carries `read`, `mutate` or `admin`. Each scope includes the one before
it.

| Scope | Reaches | Denied (`403`) |
|---|---|---|
| `read` | Every `ReadOnly` and `PublicSafe` route. | Every mutating route. |
| `mutate` | Every route except the admin-only ones. | `POST /admin/tokens`, `DELETE /admin/tokens/{id}`, the agent answer routes `POST .../agent-answers/{approval,authorization,demotion,reconcile,undo}/{signal_name}`, and `POST /workflows/{id}/agent-compensation`. |
| `admin` | Every route. | Nothing. |

The `read` gate uses the same `audit::CLASSIFIED_ROUTES` taxonomy as the
read-only operator tier. It **fails closed**: an unclassified path resolves to
`Mutating`, so a `read` token gets `403`.

The admin-only routes are `audit::ADMIN_SCOPE_ROUTES` (issue #1803), plus
any mutation under `/admin/tokens`, `/admin/modules` or `/modules`. Token
management is there because a token that mints tokens can copy itself. No
management route publishes a workflow module today. A future publish route
runs code, so it goes in the same list. A guard test fails if a mutating
`/admin/tokens` or `/modules` route is missing from it.

The agent answer routes are there for a second reason (issue #2972). An
answer releases a gated tool call, and an approval `Edit` runs it with new
arguments. So the answer grant is the `admin` scope, or a
[custom role](#custom-roles) that names the route of the kind. A guard test
fails if an `/agent-answers/` route is missing from the list. Each generic
signal ingress refuses a reserved answer name with `403`
`reserved_signal_namespace`, so the `mutate` scope cannot answer there
either. A token has no role, so a token relay needs an `admin` token. A
relay that needs a narrow grant signs in through the role layer. See
[the upgrade note](upgrading/agent-answer-routes.md#3-the-answer-grant).
The compensation route `POST /workflows/{id}/agent-compensation` (issue
#3049) runs the undo of a run tree, so it takes the same grant.

Every scope deny writes an `authz.deny` audit row. See
[Deny audit](#deny-audit-issue-1803).

### Routes (admin-gated, audited)

| Route | Method | Effect |
|---|---|---|
| `/api/harvest/admin/tokens` | `POST` | Create a token → `201`, audited `token.create`. A token caller needs `admin` scope. The plaintext secret is returned **exactly once** and never persists. |
| `/api/harvest/admin/tokens` | `GET` | List tokens (metadata-only DTO — structurally cannot hold the hash/secret). |
| `/api/harvest/admin/tokens/{id}` | `DELETE` | Revoke a token → audited `token.revoke`. A token caller needs `admin` scope. |

Wire format: a secret is opaque `hvst_<base64url(32 random bytes)>`. Only
`token_hash = hex(SHA256(secret))` is stored (UNIQUE-indexed).

### First-token bootstrap (standalone mode)

In pure standalone mode there is a chicken-and-egg gap: `POST /admin/tokens` is
an admin-gated mutation, so minting a token requires a previously-minted token.
`harvest token bootstrap` closes it — an **offline seed** CLI that opens no DB
connection and issues no HTTP request. It prints a fresh secret **once** and the
exact `INSERT INTO harvest_api_tokens (...)` statement (embedding only the hash,
never the secret) for the operator — who already holds DB access, the trust
anchor — to run out-of-band. It defaults `--scope` to `admin` so the seed token
can mint the rest through the API. Among tokens, only an `admin` token can
mint (issue #1803). A bootstrap-seeded token authenticates byte-for-byte
identically to a route-minted one (shared core hashing helper).

### Rotation, expiry, and actor attribution

- Optional `expires_at`; an expired or revoked token is rejected `401` on the
  **next request** (there is no grant cache — every request re-queries the
  table). Rotate by create-replacement → cut over → revoke old.
- On a verified token, the layer strips any inbound `x-harvest-actor` and injects
  `token:{id}`, so every audited mutation is attributed to the token (never the
  secret/hash) and a caller cannot spoof a different actor. The `token:` actor
  namespace is reserved.

### Operational caveats

- **Standalone-token mode needs a rate limit on token lookups.** With
  `enable_api_tokens()` as the only auth, any `hvst_` bearer triggers one indexed
  lookup before authentication (inherent to any bearer scheme). Turn on the
  built-in [API rate limiter](#api-rate-limiting). It charges each claimed token
  to its client address before the lookup, so a flood of made-up tokens gets
  `429` and takes no pool connection. Without the limiter, front the API with a
  per-source rate-limiting proxy.
- **Rotation needs `admin`.** `harvest token rotate` mints through
  `POST /admin/tokens`, so only an `admin` token can rotate.
- **A compromised `admin` token can mint replacement tokens.** Give `admin` to
  as few callers as you can. Give CI and services `mutate` or `read`: neither
  can mint (issue #1803). When an `admin` token leaks, revoking it is not
  enough. Also audit the `created_by` provenance and revoke every token it
  minted.
- **Upgrading from the two-scope model.** A `mutate` token that minted or
  revoked tokens before issue #1803 now gets `403` on those routes. Mint an
  `admin` token for that caller, through the embedder boundary or
  `harvest token bootstrap`.

CLI: `harvest token create | list | revoke` (plus a client-side `rotate`
convenience) and the offline `harvest token bootstrap`.

---

## Authorizer hook (issue #1803)

The built-in gates decide by verb only. The authorizer hook adds a policy by
principal, route class, tenant and shard. It is off by default. With no hook,
the router is byte-for-byte unchanged.

```rust
use autumn_harvest::types::ShardId;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::authz::{AuthzDecision, AuthzPrincipal, AuthzRequest};

let plugin = HarvestPlugin::new()
    .enable_api_tokens()
    .with_authorizer(|req: &AuthzRequest<'_>| match req.principal {
        AuthzPrincipal::Token { .. } if req.shard == Some(ShardId::new(2)) => {
            AuthzDecision::deny("tokens may not reach shard 2")
        }
        _ => AuthzDecision::Allow,
    });
```

A standalone mount uses `StandaloneAdminAuth::with_authorizer`. A policy that
needs I/O implements `HarvestAuthorizer` directly and returns a boxed future.

### What the hook sees

| Field | Source |
|---|---|
| `principal` | `Token { id, scope }` for a verified `hvst_` token. `Embedder` for every other caller; read its claims from `extensions`. |
| `route_class` | `CLASSIFIED_ROUTES`. An unclassified path is `Mutating`. |
| `tenant_key` | The verified tenant, when the credential carries one (issue #1977). Otherwise the `x-harvest-tenant` header, trimmed. A repeated header, a blank value, a non-ASCII byte or more than 128 bytes gets `400`. |
| `tenant_verified` | `true` when `tenant_key` is the verified tenant. `false` when it is the header. Do not grant access on an unverified tenant. |
| `shard` | Only a source the route's handler uses. See the table below. |
| `workflow_id` | The body business key on `start`, `signal-with-start` and `update-with-start`. `None` on every other route. See [Body key](#body-key-issue-2081). |
| `start_input_present` | `true` when the body carries start input. `false` on every other route. |
| `method`, `path`, `extensions` | The request. |

| Route | Shard source |
|---|---|
| A path with an execution id, e.g. `GET /workflows/{id}`, also under `/ui` | The entry shard of the id and the shard the run lives on now. On a route that acts on the live attempt, also the shard of each later attempt in the retry chain. On `/result`, also every shard of each continued-as-new successor. A percent-encoded id is decoded first. |
| `GET /workflows/{id}/children`, `GET /workflows/{id}/tree`, `POST /workflows/{id}/erase-payloads` | The execution's shards, and also `None`, because the handler reads, or erases, every shard for descendants. |
| `GET /admin/history/exports`, `GET /admin/history/export-sample` | `shard_id`, `shard-id` or `shard` query parameter. |
| `GET /admin/external-handoffs` | `shard_id` or `shard` query parameter. |
| `POST /workflows/{name}/start` | Body `shard_id`, or the shard a body `residency_key` resolves to. |
| `POST /dead-letters/replay`, `POST /dead-letters/discard` | Body `shard_id`, JSON or form. |
| `POST /dlq/redrive`, `POST /admin/queues/{name}/pause`, `POST /admin/queues/{name}/resume` | Body `shard_id`. |
| `POST /admin/audit-export/redrive`, `.../decommission`, `.../reactivate` | Body `shard`. |

A shard named anywhere else is ignored. So `GET /workflows?shard_id=3` gives
`None`, because that handler lists every shard. To read a body, the hook
buffers it under the app's own body limit, then hands it to the handler. A body
over the limit gets `413` before the hook runs.

Harvest calls the hook once for each distinct shard a request names. With no
shard, it calls it once with `shard: None`. `None` means Harvest cannot name
the shard before the handler runs. A list route then reads every shard. A by-id
route (`/workflows/by-id/...`) and a start with no placement each reach one
shard by hash. To confine a caller to some shards, deny `None` too.

### Body key (issue #2081)

The business key is in the JSON body on `POST /workflows/{name}/start`,
`/signal-with-start` and `/update-with-start`. Harvest reads it before the hook
runs and sets `workflow_id`. It never gives the body to the hook.

- `workflow_id` is the raw value. The handler does not trim it.
- A key nested in the input is not the business key.
- `None` means the body has no usable key. On the two with-start routes, the
  handler rejects such a body. On `start`, `None` can also mean an
  auto-generated id.
- `start_input_present` is `input` on `start`, and `start_input` on the
  with-start routes. A `null` value counts as absent.
- A `start` with an idempotency key replays the first run for that key. The
  replay ignores the body `workflow_id`, so the hook cannot see the id of the
  run it returns. A tenant-bound caller cannot replay another tenant's run. Treat
  an idempotency key as a secret within one tenant. Signal-with-start and
  update-with-start do not have this path.
- The hook runs on the management API only. A webhook or connector binding
  calls the handler directly, so the hook does not see it.

To confine a caller to its own keys, check `workflow_id` on the three routes
and deny `None` there:

```rust
.with_authorizer(|req: &AuthzRequest<'_>| {
    let keyed = req.method == Method::POST
        && (req.path.ends_with("/start") || req.path.ends_with("-with-start"));
    match req.workflow_id {
        _ if !keyed => AuthzDecision::Allow,
        Some(id) if id.starts_with("acme/") => AuthzDecision::Allow,
        Some(_) => AuthzDecision::deny("key is out of scope"),
        None => AuthzDecision::deny("no key"),
    }
})
```

### Rules

- **The hook can only deny.** It runs after the token layer and the read-only
  layer, so it cannot grant what a token scope withholds.
- **A deny is a generic `403`.** The body is
  `{"error":"forbidden by authorization policy"}`. The reason goes only to the
  audit row, so the policy is not an oracle.
- **An unverified tenant key is caller-declared.** With `tenant_verified =
  false`, the key is the header. Do not grant access on it. A tenant-bound
  caller gets its verified tenant instead, and Harvest checks the run's
  tenant itself. See [Tenant binding](#tenant-binding-issue-1977).
- **An execution id gives every shard its handler can reach.** That is the
  entry shard and the live shard after a rebalance. Some routes act on the
  live attempt: `/result`, `cancel`, `terminate`, `pause`, `resume`, `signal`,
  `query`, `queries` and `update`. On those, the hook also checks the shard of
  each later attempt in the retry chain (`authz::RETRY_CHAIN_ROUTES`).
  `/result` also follows continued-as-new successors
  (`authz::CONTINUED_AS_NEW_ROUTES`), so the hook also checks every shard of
  each successor. The hook uses the same walks as the handlers. This costs a few indexed lookups per request. If a walk fails, the
  request gets `503`, because the handler would fail the same walk.
- **A cutover after the check is fenced.** The hook fences the handler to the
  shards the policy allowed (`autumn_harvest::shard_fence`). A rebalance
  cutover between the check and the handler moves a run to a new shard. The
  handler then names that shard at its first checkout, and the fence refuses
  the checkout before any read or write there. The caller gets `503` with a
  retry hint. The retry resolves the run on its new shard, and the policy
  decides on that shard. An SSE stream whose run moves after the check ends
  with an `error` frame (`outside_shard_fence`, `retry: true`), and the
  reconnect is authorized against the live shard. The fence never widens
  access. A fenced miss writes no `authz.deny` row, because the policy did
  not deny. A request the policy saw with `shard: None` gets no fence,
  because its handler reads every shard by design. Control rows (audit,
  tokens, gates) are reached through the default pool, which names no shard,
  so the fence does not apply to them.
- **The hook does not cover the app-level MCP tool routes or webhook routes.**
  They live outside the management router.
- **A panic in the hook aborts the request.** It never lets it through.

### Deny audit (issue #1803)

Every token-scope deny and every hook deny writes one `harvest_audit_log` row
on the control shard. That includes the read-scope deny on a generated MCP tool
route. The write is best effort: a failed write is logged, and
the caller still gets `403`. A read-only-role deny and a tenant-header `400`
write no row. The row holds these values:

| Column | Value |
|---|---|
| `operation` | `authz.deny` |
| `target_type` | `route` |
| `status` | `failed`, so the SIEM export marks it `ERROR` |
| `actor` | `token:{id}` for a token. Otherwise, the value of the actor extractor. By default, that is the `x-harvest-actor` header or `anonymous`. A caller with no credential can set it. Cut to 256 bytes. |
| `request_id` | The `x-request-id` header, cut to 256 bytes |
| `route_or_command` | `METHOD path`, with the path cut to 256 bytes |
| `shard_id` | The denied shard, if any |
| `error_summary` | `token scope '<scope>' does not allow this route`, or `authorizer denied (tenant="…", shard=…): <reason>`. The tenant is quoted and escaped. Cut to 512 bytes. |

The [audit export](./audit-export.md) ships these rows like any other.

A deny row costs one insert. A token scope deny comes only from a valid token,
so its author is known. The hook can also deny a caller with no credential.
For such a request, return `Allow` and let `require_admin` answer `401` with
no audit write. Keep the rate-limiting proxy advice above.

---

## SSO and custom roles (issue #1978)

**Decision: SSO lives in Harvest, as a thin opt-in layer.** The record is
[ADR 0006](./adr/0006-oidc-sso-and-custom-roles.md). Harvest owns the login
routes, the claim-to-role map and the session boundary. autumn-web owns the
OIDC protocol and the crypto. mTLS stays in autumn-web.

### Custom roles

A role has a base scope and a list of extra routes. The scope is `read`,
`mutate` or `admin`, as for a [token](#scopes-read--mutate--admin). An extra
route is one `CLASSIFIED_ROUTES` entry.

```rust
use autumn_harvest_plugin::api_token::TokenScope;
use autumn_harvest_plugin::roles::{HarvestRole, HarvestRoles};

let roles = HarvestRoles::builder()
    .builtin_roles() // harvest-viewer, harvest-operator, harvest-admin
    .role(
        HarvestRole::new("dlq-operator")
            .with_scope(TokenScope::Read)
            .allow_route("POST /dead-letters/replay"),
    )
    .build()?;
```

`build` refuses a bad name, a duplicate name, a role with no scope and no
route, and a route that is not in `CLASSIFIED_ROUTES`. A name is 1 to 64 of
`a-z`, `0-9`, `-` and `_`.

| Built-in role | Scope |
|---|---|
| `harvest-viewer` | `read` |
| `harvest-operator` | `mutate` |
| `harvest-admin` | `admin` |

Turn the role layer on with `HarvestPlugin::with_roles(roles)` or
`StandaloneAdminAuth::with_roles(roles)`. The OIDC login turns it on for you.

**Where roles come from.** The layer reads role names from one of two places:

1. A `RoleGrant` request extension. Host middleware sets it. The OIDC
   boundary sets it from the session of a verified login.
2. Else, the session key `harvest_roles`, a comma-separated list. Host
   middleware sets it. The OIDC login never writes it: it keeps its roles
   under `harvest_oidc_roles`, bound to the login.

A client cannot set either one. No header grants a role.

**The decision.**

- A `PublicSafe` route needs no role.
- A role allows a route when its scope allows the route, or when the role
  names the route.
- A Vantage (`/ui`) `GET`, `HEAD` or `OPTIONS` is a read. Any other Vantage
  method is a mutation. An extra route does not cover Vantage.
- An unclassified API path is a mutation, so a `read` role cannot reach it.
- An unknown role name grants nothing.
- A verified `hvst_` token skips the role check. Its scope applies.
- A deny is `403` with `{"error":"role does not allow this route"}`. It
  writes one `authz.deny` audit row. A caller with no role names no
  principal, so its deny writes no row.
- The layer strips an inbound `oidc:` actor. Only the OIDC boundary sets one.

An allowed request carries a `RolePrincipal` extension. The admin gate and
the #1802 mutation gate admit it, as they admit a token. The
[authorizer hook](#authorizer-hook-issue-1803) can read it from
`extensions`. The hook runs after the role layer, so it can only narrow.

**Admin checks inside handlers.** Some handlers check for admin access a
second time. Examples are payload decode on read, `terminate_if_running`,
batch start and reset, the SSE event stream and the Vantage logs panel.
Under the role layer, only a role with the `admin` scope passes those
checks. A declared auth boundary does not widen a narrower role.

**MCP tool routes.** A generated tool route has no route class. With roles
on, a `GET` tool needs a `read` scope or wider. Any other tool needs `mutate`
or wider. Extra routes do not apply. A deny writes one `authz.deny` row.

### OIDC login

Turn on the `oidc` feature of `autumn-harvest-plugin`. It turns on the
autumn-web OIDC client and adds no other crate.

```rust
use autumn_harvest_plugin::oidc::{OidcLogin, discover_provider};
use autumn_harvest_plugin::roles::{ClaimRoleMap, ClaimRule};

let provider = discover_provider(
    "https://login.example.com",
    std::env::var("OIDC_CLIENT_ID")?,
    std::env::var("OIDC_CLIENT_SECRET")?,
    "https://harvest.example.com/api/harvest/auth/oidc/callback",
)
.await?;
let claims = ClaimRoleMap::new()
    .rule(ClaimRule::new("groups", "harvest-admins", "harvest-admin"))
    .rule(ClaimRule::new("groups", "support", "harvest-viewer"))
    .rule(ClaimRule::new("realm_access.roles", "dlq", "dlq-operator"));
let login = OidcLogin::new(provider, roles, claims)?;

let plugin = HarvestPlugin::new().api_with_oidc("/api/harvest", login);
```

A standalone mount uses `StandaloneAdminAuth::with_oidc(login)`. It needs an
autumn-web session layer outside the mounted router.

**Routes.** They are under the API mount. They sit outside the boundary.

| Route | Effect |
|---|---|
| `GET /auth/oidc/login` | `303` to the identity provider, with PKCE, `state` and `nonce`. |
| `GET /auth/oidc/callback` | Check the code, the ID token and the claims. Then `303` to Vantage. |
| `POST /auth/oidc/logout` | Remove the Harvest keys from the session and rotate its id. Host keys stay. A cross-site post gets `403`. |

Register the callback URL with the identity provider as the redirect URI.

**The callback.** autumn-web checks `state`, then trades the code with the
PKCE verifier. It checks the ID-token signature against the JWKS, with the
algorithm the key allows. It checks `iss`, `aud`, `exp`, `nbf` and `nonce`.
A failed check is `401`. A callback with no `code` or `state` is `400`. A
failed callback does not change the session, so a stray link cannot log a
user out. Then Harvest maps the claims to roles:

- `ClaimRule::new(claim, value, role)` matches when the claim equals `value`,
  or when an array claim holds `value`. `claim` is a top-level claim name,
  or else a dot-separated path. A whole name wins, so a URL claim name such
  as `https://acme.example.com/roles` works.
- `ClaimRoleMap::default_role` gives a role to every identity that logs in.
- An identity with no role gets `403` and no session.
- `OidcLogin::new` refuses a rule for an undefined role.

**The session boundary.**

- A session user reaches the role layer. The audit actor is
  `oidc:{subject}@{issuer}`. The boundary strips an inbound `oidc:` actor from every
  other request.
- A `PublicSafe` route needs no session.
- An `hvst_` bearer passes when API tokens are on. The token layer verifies
  it.
- A request with a host `RoleGrant` passes. The role layer reads the grant.
- Any other Vantage `GET` gets `303` to the login route.
- Any other request gets `401`.

**Configuration checks.** `OidcLogin::new` needs `client_id`,
`authorize_url`, `token_url`, `redirect_uri`, `issuer` and `jwks_url`. Each
URL, `redirect_uri` included, must use `https`, unless its host is
loopback. The scope must include `openid`.

- `userinfo_url` must be unset. The autumn-web userinfo path checks no
  signature, no audience and no nonce, so Harvest requires a signed ID
  token. `discover_provider` leaves `userinfo_url` unset.
- A Microsoft multi-tenant issuer (`/common/`, `/organizations/`,
  `/consumers/`) is refused. autumn-web would accept the issuer of any
  tenant. Use the issuer of your own tenant.
- `discover_provider` refuses a document that names another issuer. It
  follows no redirect and reads at most 1 MiB.
- `Debug` output of an `OidcLogin` never shows the client secret.

**Limits.**

- Roles are fixed at login. After `max_session_age` (default 12 hours) the
  user must log in again. Set it with `OidcLogin::with_max_session_age`. The
  login time has a one-second resolution, so a session can end up to one
  second early. An age under two seconds becomes two seconds.
- The claim map reads the signed ID token only.
- Logout does not end the session at the identity provider.
- `api_with_oidc` and `api_with_auth` replace each other. The last call
  wins, and the roles of a replaced login go with it. `api_with_oidc` also
  turns off the read-only layer of an earlier `api_with_role_auth`.
  `StandaloneAdminAuth::with_oidc` turns off `with_read_only_role` too.
- Two mounts can share one session. The session binds its principal to the
  login that made it: the client, the issuer, and a digest of the redirect
  URI, the roles and the claim map. A login time more than 60 seconds in the
  future is refused, so clock skew cannot extend a session. A principal of one login is not a
  principal on a mount with another login or another policy. The roles of a login
  replace any set by `with_roles`.

### mTLS on the management API

autumn-web owns the listener, so it verifies client certificates. Require a
certificate on the management API:

```toml
[server.tls.client_auth]
mode = "optional"
ca_bundle_path = "/etc/harvest/client-ca.pem"
required_paths = ["/api/harvest"]
```

A request to `/api/harvest` with no verified certificate gets `403`. Map the
certificate to a role in host middleware. This needs the autumn-web `tls`
feature:

```rust
use autumn_harvest_plugin::roles::RoleGrant;
use autumn_web::tls::client_auth::OptionalClientCert;

async fn cert_roles(cert: OptionalClientCert, mut req: Request, next: Next) -> Response {
    let role = match cert.0.as_deref().and_then(|id| id.common_name()) {
        Some("ci-deployer") => Some("harvest-operator"),
        Some(_) => Some("harvest-viewer"),
        None => None,
    };
    if let Some(role) = role {
        req.extensions_mut().insert(RoleGrant::new([role]));
    }
    next.run(req).await
}

let plugin = HarvestPlugin::new()
    .with_roles(roles)
    .api_with_auth("/api/harvest", axum::middleware::from_fn(cert_roles));
```

Keep `mode = "optional"` when browsers also use the listener. Use `required`
when every client presents a certificate.

---

## Post-quantum TLS key exchange (issue #2865)

A quantum adversary breaks the classical key exchange of TLS (ECDHE over
X25519, P-256 or P-384). Traffic recorded today can be decrypted later. The
NSA advisory of 2 December 2026 asks for an immediate move to post-quantum
cryptography. Epic #2870 tracks that move.

Every TLS client that Harvest opens offers the hybrid `X25519MLKEM768` group
first. It combines X25519 with ML-KEM-768 (FIPS 203), so a session stays
secret while either part holds. The clients are the Postgres connections of
`pg_tls` and `harvest migrate`, the Redis adapter, the plugin HTTP clients
(webhooks, completion callbacks, connectors), the agent model providers and
the CLI. `autumn_harvest::pq_tls` holds the provider.

- The provider is `aws-lc-rs`. The `ring` provider has no post-quantum group.
  A build therefore needs cmake and a C compiler.
- A peer without ML-KEM answers with a `HelloRetryRequest`. The connection
  then uses a classical group, so no existing server breaks. Postgres and
  Redis servers built on OpenSSL 3.5 or later support `X25519MLKEM768`.
- `MLKEM1024`, the CNSA 2.0 parameter set, is the second choice.
- An application that installs its own process provider first keeps it.
  Harvest logs a warning when that provider does not prefer a post-quantum
  group.

### Requiring post-quantum key exchange (issue #2866)

The `[harvest.tls] key_exchange` setting chooses what a client does when a
server offers no post-quantum group:

```toml
[harvest.tls]
key_exchange = "require-pq"   # or "prefer-hybrid", the default
```

The environment variable is `AUTUMN_HARVEST_TLS__KEY_EXCHANGE`. An unknown
value or key stops the boot.

- `prefer-hybrid` offers `X25519MLKEM768` first and accepts a classical
  group. No existing server breaks.
- `require-pq` offers only post-quantum groups. A handshake with a server
  without ML-KEM fails. The server usually ends it, so the error can come
  from the server and not name `require-pq`. The client also refuses a
  classical group that a server picks.
- TLS 1.2 has no post-quantum group, so `require-pq` refuses a TLS 1.2-only
  server. It also refuses a resumed TLS 1.2 session, whose keys come from an
  earlier classical exchange. A group that the client cached from a
  classical server does not block the hybrid group later.

The policy covers every client in the list above. The `harvest` CLI reads
`AUTUMN_HARVEST_TLS__KEY_EXCHANGE` itself, and an unknown value stops it.
An embedder that runs no `HarvestPlugin` calls
`autumn_harvest::pq_tls::set_policy`, or reads the same variable with
`autumn_harvest::pq_tls::policy_from_env`. The call changes
each later handshake of the process with no restart. A connection that is
already open keeps its keys.

Before you turn on `require-pq`, find the servers that still fall back.
`autumn_harvest::pq_tls::kx_stats` counts the completed post-quantum
exchanges, the completed classical exchanges and the refusals of the
process. Each refusal also logs a warning with the group name. Read the
counters under `prefer-hybrid`: a nonzero classical count names a server
that `require-pq` breaks. Under `require-pq`, the refused counter counts
only the refusals of the client gates. A classical-only server usually
ends the handshake itself, so its failure shows as a connection error of
the client that opened it, and not in the refused counter. Postgres and
Redis built on OpenSSL 3.5 or later accept `X25519MLKEM768`.

An application that installs its own process provider before Harvest is not
covered. Harvest logs an error when the policy is `require-pq` and the
process provider is not the Harvest one. That includes the provider of
autumn-web 0.12, which its mail, ACME and Redis clients install. It prefers
`X25519MLKEM768`, but it accepts a classical group (issue #2868).

### Changing the policy of a running fleet (issue #2920)

An operator can store a policy for the whole fleet, with no restart:

```sh
curl -X PUT /admin/tls/key-exchange-policy -d '{"key_exchange": "require-pq"}'
curl -X DELETE /admin/tls/key-exchange-policy   # the config decides again
```

- The row lives in `harvest_tls_policy` on the default shard. A stored
  policy beats `[harvest.tls] key_exchange`. A reset stores no policy, so
  the config of each process decides again.
- The serving process applies a change at once. Each other `HarvestPlugin`
  process reads the row every 5 seconds.
- The changes and the refresh of a process apply through one revision
  fence. Two changes can finish out of commit order. The fence then
  refuses the older revision, so the process keeps the newest policy.
  A row with a lower revision, as from a restored backup, applies to a
  running process only after its restart.
- A process that cannot read the row keeps the policy that it has. A
  database outage so never turns `require-pq` off.
- A new process starts under its config policy. Its first read of the row
  comes about one second after start, over a connection that the config
  policy opened. To cover that window, set `require-pq` in the config too.
- `PUT` and `DELETE` are `Mutating` admin routes. A read-only principal gets
  403. Each request writes a `harvest_audit_log` row with the operation
  `tls.key_exchange_policy.set` or `tls.key_exchange_policy.reset`.
- `GET /admin/tls/key-exchange-policy` and the `tls` key of
  `GET /admin/config` show the policy of the process, its config, the stored
  row and the counters of `kx_stats`.
- The metrics export carries the counters as
  `harvest_tls_key_exchange_total{class="post_quantum|classical|refused"}`.
  The starter dashboard has a **TLS key exchange** row. A classical rate
  above zero under `prefer-hybrid` names a process that `require-pq` breaks.

An embedder that runs no `HarvestPlugin` reads the row with
`autumn_harvest::pq_tls::store::refresh`. Call it every
`store::REFRESH_TTL`. An embedder that also applies changes uses
`store::refresh_fenced` and `RevisionFence::apply_change`, with one fence
for the two.

### Post-quantum inbound TLS (issue #2868)

autumn-web terminates inbound TLS: `[server.tls]`, the management API on
it, mTLS client auth and HTTP/3. From autumn-web 0.12 its listener uses the
`aws-lc-rs` provider with `X25519MLKEM768` first (autumn#3881). Harvest
0.12 needs autumn-web 0.12, so each HTTPS listener of a Harvest app offers
post-quantum key exchange with no config change.

`[server.tls] key_exchange` chooses the groups of the listener:

```toml
[server.tls]
cert_path = "/etc/harvest/tls/cert.pem"
key_path = "/etc/harvest/tls/key.pem"
key_exchange = "post_quantum_only"   # or "hybrid", the default
```

The environment variable is `AUTUMN_SERVER__TLS__KEY_EXCHANGE`.

- `hybrid` offers `X25519MLKEM768`, `MLKEM1024` and `SECP256R1MLKEM768`
  first, then `X25519`, `secp256r1` and `secp384r1`. A client without
  ML-KEM still connects.
- `post_quantum_only` offers only the three ML-KEM groups. A client that
  offers no ML-KEM group cannot complete a handshake. Use it for NSA CNSA
  2.0. Check each client first. The `harvest` CLI and current Chrome and
  Firefox offer `X25519MLKEM768`. An older client fails the handshake.

`[harvest.tls] key_exchange` and `[server.tls] key_exchange` are two
settings. The first covers each client that Harvest opens. The second
covers the listener. The fleet route `PUT /admin/tls/key-exchange-policy`
changes only the first. A deployment that must refuse every classical
exchange sets `require-pq` and `post_quantum_only`.

`crates/autumn-harvest-plugin/tests/inbound_pq_tls.rs` proves it. It serves
the `HarvestPlugin` router through the autumn-web `TlsListener`, built the
way autumn-web builds it for `[server.tls]`. A Harvest client negotiates
`X25519MLKEM768` under `prefer-hybrid` and under `require-pq`. A classical
client connects to a `hybrid` listener, and a `post_quantum_only` listener
refuses it.

A TLS proxy in front of Harvest terminates the client handshake itself. It
then needs its own ML-KEM support, for example nginx with OpenSSL 3.5 or
Envoy with BoringSSL.

### Crypto inventory (issue #2869)

This table records each public surface, its algorithm, and its quantum
status. Update it when a surface or an algorithm changes.

| Surface | Algorithm | Quantum status | Tracking |
|---|---|---|---|
| Outbound TLS (Postgres, Redis, HTTP, model providers, CLI) | Hybrid `X25519MLKEM768`, classical fallback | Safe when the peer supports ML-KEM | #2865, policy in #2866 and #2920 |
| Inbound TLS (autumn-web `[server.tls]`, mTLS, HTTP/3) | Hybrid `X25519MLKEM768` through `aws-lc-rs`, classical fallback | Safe when the client supports ML-KEM, and safe for every connection under `post_quantum_only` | #2868, autumn-web 0.12 |
| WASM module publisher signatures | Ed25519, ML-DSA-87 (FIPS 204), or both | Safe under a `ml-dsa` or `composite` requirement | #2867 |
| OIDC and JWT verification | RS256, ES256 or EdDSA, as the identity provider chooses | Broken by a quantum adversary | No change until providers ship ML-DSA for JOSE |
| Release signing (Sigstore keyless, GitHub attestations) | ECDSA P-256 | Broken by a quantum adversary | Owned by Sigstore |
| Kafka (`rdkafka`, vendored librdkafka) | The groups of the linked OpenSSL | Safe with OpenSSL 3.5 or later | None |
| Payload codec, owner disk cache | AES-256-GCM | Safe | None |
| Webhook, completion callback, audit chain and hot swap MACs | HMAC-SHA-256 | Safe | None |
| API token hashes, content hashes | SHA-256 | Safe | None |

Grover's algorithm halves the effective key length of a symmetric cipher.
AES-256 and HMAC-SHA-256 therefore keep about 128 bits of security.

Inbound TLS offers post-quantum key exchange from autumn-web 0.12. See
[Post-quantum inbound TLS](#post-quantum-inbound-tls-issue-2868).

## API rate limiting

Issue #1827. One client or one leaked token can flood the start, signal and
query routes (OWASP API4, Unrestricted Resource Consumption). Harvest has an
optional in-process rate limiter for the management API. It is off by default.
**Turn it on in production.**

### Enabling it

```rust
use autumn_harvest_plugin::api_rate_limit::{ApiRateLimit, BucketRate};

// Plugin mount.
let plugin = HarvestPlugin::new(/* … */)
    .api("/api/harvest")
    .enable_api_tokens()
    .with_api_rate_limit(ApiRateLimit::default());

// Standalone mount.
let auth = StandaloneAdminAuth::new()
    .with_api_tokens()
    .with_rate_limit(ApiRateLimit::new(
        BucketRate::per_second(10).with_burst(20), // mutating routes
        BucketRate::per_second(50).with_burst(100), // read routes
    ));
```

`ApiRateLimit::default()` allows 20 mutating requests a second (burst 40) and
100 read requests a second (burst 200) for each client. Set each rate above
the peak of your busiest real client, such as a CI job or a batch starter.
After you turn it on, watch `harvest_api_rate_limited_total`.

### How it counts

- **Client.** A verified API token is the client. Without a token, the
  client IP address is the client. An IPv6 address counts by its /64 prefix.
  An IPv4-mapped address counts as IPv4.
- **Buckets.** Each client has one token bucket for mutating routes and one
  for read routes. Reads do not decrease the budget for writes.
- **Route class.** The class comes from `CLASSIFIED_ROUTES`. A route with no
  class, such as a Vantage page, counts by its method. `GET` and `HEAD` are
  reads.
- **Exempt.** `PublicSafe` routes, such as the health probes and
  `/openapi.json`, and `OPTIONS` requests are never limited.
- **Answer.** A client over its limit gets `429 Too Many Requests` with a
  `Retry-After` header in whole seconds. The value is never zero. With a rate
  of one or more a second, it is always 1. The body is
  `{"error": "rate limited", "route_class", "retry_after_secs"}`.

### Layer order

The limiter runs directly inside the token layer. It keys a bucket on the
verified token id, so a random `hvst_` bearer cannot open a new bucket. It
runs before the tenant binding, read-only, authorizer and `require_admin`
layers, so a refused request reaches no handler. The request order is:
embedder auth -> pre-auth charge -> token layer -> rate limiter -> tenant
binding -> read-only layer -> authorizer -> `require_admin` -> handler. A
standalone token-only mount also puts `require_token_for_non_public` first. It
refuses a request with no token before any lookup.

With API tokens on, the same limiter also runs outside the token layer. This
pre-auth charge takes one request from the client address bucket of each
request that carries an `hvst_` bearer. A client over its address limit gets
`429` before the token lookup, so a flood of made-up tokens takes no pool
connection. When the token verifies, the limiter gives the address charge back
and charges the token bucket instead. A valid token that its scope refuses
also gets the charge back. Valid tokens that share one address do not share
its budget. A request with no `hvst_` bearer skips the pre-auth charge,
because the token layer does no lookup for it. An `OPTIONS` request also
skips it. An exempt route, such as a health probe, does not: the token layer
looks up a claimed token there too. That request pays from the read bucket.

### Client address

The limiter reads the autumn-web `ClientAddr`. That value applies your
`[security.trusted_proxies]` settings. Without it, the limiter reads the
socket peer address. A request with no address at all shares one `unknown`
bucket.

Behind a proxy, configure trusted proxies with `ranges` or `trusted_hops`.
Without them, all callers without a token share the bucket of the proxy
address. Do not trust forwarded headers from every peer. A client can then
send a new `X-Forwarded-For` value on each request and get a new bucket.

Session users behind one office NAT share one address bucket. Give each
automated client its own API token.

### Memory bound

The limiter keeps at most 10,000 address buckets, plus two overflow buckets.
One client uses up to two buckets. Change the cap with `with_max_buckets`.
Token buckets have no cap, because only an admin can mint a token.

At the cap, the limiter drops idle buckets, at most once a second. A bucket is
idle when it is full and counts no rejections in a live window. If no bucket
is idle, each new address shares one overflow bucket per route class. A token
never goes to the overflow bucket.

### Metric and audit

- Each `429` increments `harvest.api.rate_limited`, with the labels
  `route_class` and `client_kind` (`token`, `ip`, `unknown` or `overflow`).
  The token id and the address are never labels. See
  [telemetry](./telemetry.md).
- Sustained rejections write an `api.rate_limit_sustained` audit row. The
  default is 100 rejections of one bucket in 60 seconds. Change it with
  `with_sustained_audit`. A window starts at the first rejection. The limiter
  writes at most one row per bucket per window, and at most 100 rows a minute
  in total. The write runs off the request path, so a `429` never waits on
  the database.

| Column | Value |
|---|---|
| `operation` | `api.rate_limit_sustained` |
| `status` | `failed` |
| `actor` | `token:{id}` for a token, else `anonymous` |
| `route_or_command` | `METHOD path` of the request that crossed the threshold |
| `error_summary` | `rate limit sustained: N rejections in Ws on <class> routes from <client>`. N is the threshold. The client is `token <id>`, `ip <address>`, `ip <prefix>/64`, `a client with no address` or `the overflow bucket`. |

The summary can hold a client IP address. That is personal data. Include it
in your audit retention and erasure policy.

### Limits

- **Per replica.** Each replica keeps its own buckets. With N replicas, a
  client can send N times the limit. For one fleet-wide limit, also turn on
  the autumn-web `[security.rate_limit]` layer with its Redis backend.
- **Token lookup.** The pre-auth charge bounds token lookups per client
  address. A refused request from a valid token still costs one lookup,
  because its token bucket is known only after the lookup. A made-up token
  costs its address one request, which the limiter never gives back.
- **Shared addresses.** A flood of made-up tokens empties the bucket of its
  address. Valid tokens from that address then get `429` until it refills.
  Behind a proxy, configure `[security.trusted_proxies]`, so each caller has
  its own address bucket. A valid token holds an address charge only while its
  lookup runs. A burst larger than the address burst can thus see a `429`.
- **Scope denies.** The token layer refuses a route outside the token scope
  with `403` and writes an `authz.deny` row. This also happens before the
  token bucket is charged. The address charge comes back, so a scope deny is
  not counted.
- **Streams.** The limiter counts a request when it opens an SSE stream. It
  does not limit how many streams stay open.
- **Other surfaces.** The limiter covers the management API and Vantage. It
  does not cover the MCP tool routes or webhook receivers.

### Upgrading

The `harvest` CLI and the TypeScript client do not retry a `429`. A script
that sends bursts can now fail. Make it wait `Retry-After` seconds and send
the request again, or give it a higher rate.

---

## Data residency and shard placement (issue #697)

`POST /workflows/{name}/start` accepts an optional `shard_id` or `residency_key`
that pins the new workflow (and, by shard inheritance, its whole descendant
tree) to a specific database. See [`sharding.md`](./sharding.md#explicit-shard-placement-and-data-residency-issue-697)
for the mechanism. Security-relevant properties:

- **`shard_id` is not a capability by default.** Any caller authorised to start
  a workflow can pin it to any *placeable* shard. Placement selects a database
  within the deployment; it does not grant access to data already there.
  Harvest validates that a requested shard exists and accepts writes, not that
  *this* caller is entitled to it. To confine a caller to one region, install
  an [authorizer hook](#authorizer-hook-issue-1803). It sees the shard a start
  body pins, including one a `residency_key` resolves to.
- **Rejections do not enumerate the deployment.** A refused placement names only
  what the caller asked for (`shard N is not a placeable shard for this
  deployment`, `residency key 'K' is not declared for this deployment`). The
  shard set, drain state, and declared key list are never returned to the
  caller — they go to the server log via `tracing::warn!`. This keeps the start
  route from being a topology-discovery oracle for a lower-trust caller.
- **Residency keys are opaque labels, not secrets.** They are operator-declared
  at boot and appear in caller requests, CLI invocations, and audit rows. Do not
  encode tenant identifiers or anything sensitive in them; use region /
  jurisdiction names.
- **A pin failing closed is a `503`, not a silent redirect.** A shard the router
  accepts but has no pool for is refused rather than written to the default
  database, so a residency obligation cannot be violated by a configuration gap.

---

## Multi-tenant deployment (issue #1837)

[ADR 0004](./adr/0004-tenant-isolation-cells.md) records the decision.

- **Harvest supports cooperative multi-tenancy.** Many tenants of one
  operator can share a deployment. Quotas, throttles and concurrency caps bound a
  tenant on a shared shard. A **cell** gives a tenant its own shard and its
  own worker pool. See [Tenant cells](./sharding.md#tenant-cells-issue-1837).
- **A cell is not a security boundary between tenants.** It bounds load,
  not access. Any caller that may start a workflow may also pin it into any
  cell. To confine a caller to its tenant, install an
  [authorizer hook](#authorizer-hook-issue-1803). On a pinned start, check
  the shard. On a route where the hook sees no shard, check the target in
  `path`, or deny it.
- **A workflow can pin a child into a cell.** `ChildPlacement::Shard` and
  `ChildPlacement::ResidencyKey` place a child on any shard. The hook does
  not see that decision. Do not build a child pin from caller input.
- **A fairness key bounds load, not access.** Any caller that may start a
  workflow may set any fairness key (issue #1976). The authorizer hook does
  not see the key. See [Fairness keys](./fairness-keys.md).
- **The tenant header is not an identity.** The caller declares
  `x-harvest-tenant`. A tenant-bound credential overrides it, and a header
  that names another tenant gets `403`. See
  [Tenant binding](#tenant-binding-issue-1977).
- **Name cells, not tenants.** A cell residency key appears in requests,
  CLI calls and audit rows. Use `cell-a`, not a customer name. Keep the
  tenant-to-cell map in the application.
- **Harvest has no namespaces.** All tenants on one shard share its
  tables. Harvest has no per-tenant filter on list routes. A tenant-bound
  caller cannot use list routes at all.

---

## Tenant binding (issue #1977)

[ADR 0004](./adr/0004-tenant-isolation-cells.md#amendment-tenant-binding-issue-1977)
records the decision. A credential can carry a tenant. A caller with such a
credential is *tenant-bound*. Harvest then confines it without an authorizer.

### Bind a credential

- **A Harvest token.** Mint it with `tenant`:
  `POST /admin/tokens {"name": "acme-ci", "scope": "mutate", "tenant": "acme"}`,
  `harvest token create acme-ci --scope mutate --tenant acme`, or
  `harvest token bootstrap --tenant acme`. `harvest token rotate` does not
  copy the old tenant, so pass `--tenant` again. A tenant key is 1 to 128 bytes of
  visible ASCII, with no spaces.
- **The embedder's own principal.** In the auth middleware that wraps the
  Harvest router, insert
  `autumn_harvest_plugin::tenant::VerifiedTenant::new(tenant)?` as a request
  extension. A raw `harvest_api_router` mount needs no other step.

A request with a token tenant and an embedder tenant that differ gets `403`.

### What a tenant-bound caller can do

It can use only the routes in `TENANT_SCOPED_ROUTES`:

- `POST /workflows/{name}/start`. The new run is stamped with the tenant.
- `GET /workflows/{id}`, `/history` and `/result`.
- `POST /workflows/{id}/cancel` and `/terminate`.
- `POST /workflows/{id}/signal/{name}`.
- `GET` and `POST /workflows/{id}/query/{name}`, and `GET /workflows/{id}/queries`.
- `POST /workflows/{id}/update/{name}` and `GET /workflows/{id}/update/{update_id}/result`.
- `GET /workflows/{id}/stream/durable`, the durable progress stream (#1974).
- `GET /workflows/{id}/archived-history`. Retention removed the run, so the
  handler checks the tenant that the archive records. An archive of another tenant, or with no tenant, answers `404`.

Public routes such as `/health` also answer. The token scope still applies,
so a `read` tenant token cannot cancel.

### What Harvest refuses

| Request | Answer |
|---|---|
| An `x-harvest-tenant` header that names another tenant | `403` |
| Any route not in the list: list routes, admin routes, token mint and revoke, Vantage, signal-with-start, update-with-start, reset, erase, legal hold | `403` |
| A run of another tenant, or a run with no tenant | `404`, the same as an unknown id |
| A start whose workflow id is in use by a run of another tenant, with any reuse or conflict policy | `409`. The engine refuses before it attaches, cancels, replaces or seals the run. |
| A start that resolves to a run of another tenant through an idempotency key | `409`, or the body error for a malformed body. The committed-replay check and the engine both refuse to return the run. |
| A start of a throttled, debounced or batched workflow | `400`. A deferred start cannot carry the tenant. |

Every `409` of a bound start has the body `{"error": "workflow id is in
use"}`. It names no run and no state. Each `403`, each refused run and each
`409` writes one `authz.deny` audit row. The answer body names no tenant and
no reason. The rate limiter runs before the binding layer, so it also bounds
refused requests.

After a start succeeds, the binding layer reads the owner of the run that the
answer names. A different owner turns the answer into the `409`. If that read
fails, a fresh start keeps its answer, because the engine checked and stamped
the tenant. A retry of it would start a second run. A replayed answer gets
`503` instead, because a retry of a replay starts no run.

### Where the tenant goes

- The start route writes the tenant to `harvest_workflow_executions.tenant`.
  The start body has no tenant field. A start by an unbound caller writes
  no tenant, even with the header.
- Children, cross-shard children, retries, continue-as-new successors,
  reset forks and re-runs copy the tenant of their source run. A rebalance
  moves it with the row. PII erasure does not touch it.
- Completion-trigger targets copy the tenant of their source run. A
  cross-shard trigger keeps it on its outbox row, so it survives retention
  of the source run.
- In-process code sets `StartWorkflowParams::tenant`,
  `SignalWithStartParams::tenant`, `UpdateWithStartParams::tenant`, or the
  `tenant` field of the typed start options. Set it only from a verified
  source. With a tenant, the engine refuses to touch a prior run of another
  tenant with `HarvestError::TenantConflict`. It also refuses to return one
  as an idempotency duplicate. A keyed signal-with-start or
  update-with-start retry gets the same refusal before it replays the run,
  or the recorded update result, of another tenant.
- These start paths carry no tenant: transactional starts, the outbox,
  debounce, throttle, event batches, schedules, webhooks, broker connectors
  and the MCP tools. Their runs have no tenant.
- The retention janitor reads it for
  [per-tenant overrides](./archival.md#per-tenant-retention-overrides-issue-1977).

### Limits

- **Workflow ids are shared.** Two tenants that start the same
  `(workflow_name, workflow_id)` collide. The second gets `409`, so it learns
  that the id is in use. It cannot change the other run. Prefix workflow ids
  with the tenant. Idempotency keys are shared the same way.
- **Workflow code is trusted.** A workflow can signal or cancel any run
  by id or business key, and can pin a child into any cell. The binding
  covers the management API only.
- **MCP tool routes refuse a bound caller.** Each generated tool route
  answers `403` when the embedder middleware sets `VerifiedTenant`. The token
  layer does not run on these routes. If you install
  `enforce_token_scope_mcp_mutation` on them, it refuses a tenant token on
  the mutating tools. It does not cover the read tools.
- **Concurrency supersede is not tenant-aware.** A `cancel_running`
  concurrency policy can cancel another tenant's run that resolves to the
  same concurrency key. Put the tenant in the concurrency key expression.
- **A cell still bounds load, not access.** The binding is the access
  boundary. Use cells to bound load.

---

## Business-key targeting for signal/cancel (issue #751)

`WorkflowContext::signal_external_workflow_by_id` and
`request_cancel_external_workflow_by_id` let a running workflow address another
by its stable `(workflow_name, workflow_id)` business key instead of its
`ExecutionId`. Security-relevant properties:

- **Same trust boundary as `ExecutionId`-targeted signal/cancel.** Neither
  primitive is reachable from outside the engine — both are called from
  already-running, already-trusted server-side workflow code, exactly like the
  pre-existing `ExecutionId`-targeted methods (issue #244/#492). There is no
  new HTTP or network-facing surface here; the HTTP business-id read surface
  (issue #805) already exposes at least as much information to any
  read-authenticated caller.
- **A business key is easier to guess than an `ExecutionId`.** A `workflow_id`
  is often predictable (`order-42`, `tenant-7`), unlike a random `ExecutionId`.
  This does not widen what the *engine* allows — there is no ACL on either
  addressing mode, matching Harvest's "no built-in RBAC engine" design — but it
  does lower the practical guessing bar for embedder-supplied inputs. **Do not
  build `workflow_name`/`workflow_id` targeting strings from
  attacker-influenced data inside a workflow** without your own
  authorization check; treat this exactly like the [shard-placement caveat
  above](#data-residency-and-shard-placement-issue-697) — the string is an
  address, not a secret, and reaching it should be gated by your embedding
  application, not by Harvest.
- **Shard resolution is placement-aware (issue #1146, closing the #697
  interaction).** Resolving which shard owns a `(workflow_name, workflow_id)`
  target used to re-derive the rendezvous hash a fresh start would use
  (`shard::external_target_owning_shard`), which cannot see an explicit shard
  pin applied at start time (`ShardPlacement::Shard`/`ShardPlacement::ResidencyKey`)
  or a shard drained out of `writable_shards` since placement — so an
  explicitly pinned workflow could be unreachable by business-key targeting.
  Delivery now resolves by observation instead
  (`external_target_location::resolve_location_by_workflow_id` fans out
  across every expected shard and merges the per-shard answers), so any
  placement is addressable.

  Two properties matter for posture rather than correctness. Resolution
  **reads at most two rows per shard** for the addressed key — an
  authorization-neutral read: the management API's by-id endpoints (issue #805)
  already fan the identical query across every shard for any read-authenticated
  caller, and it returns only the target's own execution id/state/start time,
  never another tenant's data. And a shard that cannot be inspected yields a
  **retry**, never a `target_unknown`, so an operator watching a partial outage
  sees stalled by-id deliveries rather than silent false failures. Business-key addressing
  remains an *address, not a secret*: the caveat above about building
  `workflow_name`/`workflow_id` from attacker-influenced data is unchanged and
  is now the only gate, since placement no longer accidentally hides a pinned
  workflow.

---

## Keyed entities (issue #1975)

[ADR 0006](./adr/0006-keyed-entity.md) records the design. An entity adds no
route. The `harvest_entity_state` table holds the latest state of each key
(issue #2259).

- **Any signal route sends an operation.** Signal-with-start, the signal
  routes by execution id and by business id, and batch signal jobs all reach
  the entity. Each route keeps its own authentication. A caller who may use
  one of them for an entity type may create an entity under any key. That
  caller may also send any operation to it, a delete included. Cancel,
  terminate and reset end or rewind an entity like any workflow.
- **A start route or signal-with-start cannot set the first state.**
  `Entity::run` drops the input of a start that a caller chose. It keeps the
  checkpoint for a continue-as-new, reset or re-run, and for a run with no
  recorded start source. `Entity::trust_start_input` turns the drop off. Do it
  only when every caller that can start the entity is trusted (issue #2082).
  Three cases still keep a caller input:
  - An admin resets or re-runs a run that a client started. The new run copies
    the stored input.
  - Workflow code passes caller data to `continue_as_new_as` for an entity
    type. Workflow code is trusted.
  - The SQLite worker gives every run an `Unknown` start source, so
    `Entity::run` keeps every input. The store records the source of a start,
    but the worker does not read it. See
    [Starting a workflow](sqlite-backend.md#6-starting-a-workflow).
- **Reads are not admin-gated.** The by-id query route
  `GET /workflows/by-id/{name}/{key}/query/harvest.entity.state` returns the
  full state. It is a read route like `GET /workflows/{id}`, and it is not
  audited. Outside the `dev` profile, mount the API behind your own auth, for
  example `api_with_auth`. A key is guessable.
- **The authorizer hook sees the key on the keyed-entity routes.** It reads
  the key from the path on the by-id query and signal routes. On signal-with-start and
  update-with-start, it reads `AuthzRequest::workflow_id` from the body (see
  [Body key](#body-key-issue-2081)). Check the key there, and deny `None`.
  `start_input_present` shows whether a caller sets the first state.
- **The key is a business id, not a secret.** A key appears in requests,
  audit rows and logs. Do not put a secret or a customer name in it.
- **State is stored in clear unless you encrypt it.** Each operation is a
  `SignalReceived` payload. Each checkpoint writes the full state to the
  continue-as-new event and to the `input` column of the next run. The
  entity loop also records a state snapshot event at the start of each run
  and after each op (issue #2259). A trigger copies the stored value of the
  latest snapshot to `harvest_entity_state.snapshot`, byte for byte. The
  payload codec covers event payloads, so that column holds the same encoded
  bytes. Encrypt sensitive state in the handler if a column must not hold it
  in clear.
- **Erasure is per run.** Erasure acts on one terminal run. It does not walk
  the continue-as-new chain, and it cannot act on a live entity. A delete
  operation erases nothing. A completion-trigger target is the one case that
  erases more than one run of a key. The erasure of a source erases each
  terminal run of the target key in the tenant of the source. See
  [completion triggers](completion-triggers.md).
- **`harvest.entity.stats` shows `last_error`.** A decode error can quote
  part of the bad payload. The field keeps at most 1024 bytes, marker
  included. A longer error is cut and ends with `... [truncated]`.

---

## CLI token semantics

The Harvest CLI supports `--token <value>` and the `HARVEST_TOKEN` environment
variable. **This only sends credentials — it does not secure the server.**

When the CLI sends a request with `--token`, it sets the `Authorization: Bearer
<token>` header on every request via `reqwest::RequestBuilder::bearer_auth`.
Whether that header is validated depends entirely on the middleware the embedder
configures on the server.

Without authentication middleware:

- The CLI token is sent but ignored by the server (unless it is a
  [scoped `hvst_` token](#scoped-api-tokens-built-in-opt-in--issue-942), which
  the built-in layer validates on its own).
- Read routes with no admin gate stay reachable without credentials.
- Every **mutating** route and every **admin-gated** route depends on the
  deployment profile. It is reachable without credentials under
  `AUTUMN_PROFILE=dev`. It answers `401` under every other profile (issues
  #1284 and #1802). The `allow_unauthenticated_mutations()` opt-out reopens
  the mutating routes that have no admin gate. So a bare `harvest preflight`
  or `harvest workflow start` works against a local dev app and fails closed
  against anything else.

With `RequireAuth` (session guard):

- **CLI bearer tokens are not validated** — `RequireAuth` checks a session
  cookie, not the `Authorization` header. CLI calls will always get `401`.
- Use the bearer-token middleware recipe above if CLI access is required.

With a bearer-token middleware:

- The server validates the `Authorization: Bearer` value.
- Unauthenticated requests (no token or wrong token) receive `401 Unauthorized`.
- CLI calls with a valid `--token` are admitted.

---

## Authentication and audit trail composition

Authentication (issue #174) and the audit trail (issue #158) are complementary,
not substitutes:

- **Authentication** decides whether a caller *may* act.
- **Audit** records *who* acted and *what* happened, including failures.

The audit trail (`harvest_audit_log`) records the `X-Harvest-Actor` header as
the `actor` field. When the host application populates this header after
successful authentication (e.g., from a validated JWT subject claim), the audit
trail reflects the real operator identity. When no auth is configured, `actor`
defaults to `"anonymous"`.

Data-governance operations follow the same posture: **per-execution legal hold**
(`POST /workflows/{id}/legal-hold` / `…/legal-hold/release`, issue #747) and
**targeted PII erasure** (`POST /workflows/{id}/erase-payloads`, issue #495) are
admin-gated mutating routes, audited under `legal_hold.set` / `legal_hold.release`
and `workflow.erase_payloads`. A legal hold exempts a single execution's history
from the retention janitor and from PII erasure until released — see
[`docs/archival.md`](archival.md) for the retention/erasure lifecycle. No reset
forks an erased run. See
[Workflow reset](workflow-reset.md#a-fork-never-uses-a-pii-erased-source).

A fork (`POST /workflows/{id}/fork`, issue #2000) is admin-gated and audited
under `workflow.fork`. It copies the source payloads to a new root run.
Erasure of a source does not reach its forks, so erase each fork on its own.
A fork of an erased run, or of a fork whose lineage reaches one, is refused.

### Tamper-evident audit rows (issue #1838)

Audit export ships each row off-box. The optional audit hash chain also makes
the rows in the database tamper-evident. Set
`HarvestBuilder::audit_export_chain_key` with a key kept outside the database.
`audit_chain::verify_shard_chain` then reports changed, missing and unlinked
rows. See [The audit hash chain](audit-export.md#the-audit-hash-chain) and
[ADR 0004](adr/0004-security-extras.md).

---

## Signed WASM modules (issue #1838)

No HTTP route publishes a WASM module. A future route under `/modules` or
`/admin/modules` needs the `admin` scope. As defence in depth, a worker can
also require a publisher signature on every WASM activity module. Hot-swap
workflow modules keep their own HMAC check.

- Sign offline with `wasm_signing::sign_wasm_module` and a key that workers
  never hold.
- Give workers the public key with
  `HarvestBuilder::wasm_trusted_publisher_key`.
- Publish with `wasm_store::publish_signed_wasm_module`, or attach the
  signature to a registration with `WasmActivityRegistration::with_signature`.

The signing helper needs the `wasm-activities` feature. A publisher tool that
uses it therefore compiles `wasmtime`.

The worker checks the signature before each run. A module written by direct
SQL, or published without a signature, fails with the non-retryable
`WasmModuleInvalid` error.

A signature covers the activity name and the module hash. It has no version
and no expiry. So anyone who can write the module table can reactivate any
version a trusted key ever signed, including an old, vulnerable one. To
revoke a version, remove its key from the trusted set and re-sign the
versions you keep with a new key. See [ADR 0004](adr/0004-security-extras.md).

### Post-quantum publisher signatures (issue #2867)

An Ed25519 signature falls to a quantum adversary. A worker can therefore
trust ML-DSA-87 (FIPS 204) keys beside its Ed25519 keys, and require a
post-quantum scheme. The ML-DSA code comes from `aws-lc-rs`, the audited
backend that the post-quantum TLS also uses.

| Scheme | Stored signature | Sign with |
|---|---|---|
| Ed25519 | 128 hex characters | `sign_wasm_module` |
| ML-DSA-87 | `mldsa87:` then 9254 hex characters | `sign_wasm_module_ml_dsa` |
| Composite | `ed25519+mldsa87:`, Ed25519 hex, `.`, ML-DSA hex | `sign_wasm_module_composite` |

A composite signature is valid only when a trusted Ed25519 key and a trusted
ML-DSA key both verify it. It stays safe if either algorithm breaks.

`HarvestBuilder::wasm_signature_requirement` sets the schemes a worker
accepts:

| Requirement | Accepts |
|---|---|
| `SignatureRequirement::Any` (default) | Every scheme. Existing Ed25519 signatures keep verifying. |
| `SignatureRequirement::MlDsa` | ML-DSA-87 and composite. An Ed25519-only module is refused. |
| `SignatureRequirement::Composite` | Composite only. |

`try_build` fails when a requirement has no trusted key of each of its
algorithms.

ML-DSA signatures sign a v2 message: the domain `harvest-wasm-module-v2`,
then the scheme tag, the activity name and the module hash. An Ed25519
signature signs the v1 message. So no signature can be replayed as another
scheme, and nobody can strip one part from a composite signature.

**Generate a key.** Run this offline, on the publisher host:

```rust
use autumn_harvest::wasm_signing::MlDsaSigningKey;

let seed = MlDsaSigningKey::generate_seed()?; // 32 bytes. Keep it secret.
let key = MlDsaSigningKey::from_seed(&seed)?;
let public_key = key.public_key_bytes(); // 2592 bytes. Give it to workers.
```

The seed derives the whole key pair. Store the seed as you store the Ed25519
signing key. Workers get only the public key, through
`HarvestBuilder::wasm_trusted_ml_dsa_publisher_key`.

**Sign a module.**

```rust
use autumn_harvest::wasm_signing::{sign_wasm_module_composite, sign_wasm_module_ml_dsa};

let ml_dsa_only = sign_wasm_module_ml_dsa(&key, "checksum", &module_bytes)?;
let composite = sign_wasm_module_composite(&ed25519_key, &key, "checksum", &module_bytes)?;
```

Attach the result with `WasmActivityRegistration::with_signature`, or pass it
to `wasm_store::publish_signed_wasm_module`. The `signature` column is
`TEXT`, so no migration is needed.

**Rotate from Ed25519.** Change one thing at a time, so that every module
keeps running:

1. Generate an ML-DSA key. Add its public key to every worker with
   `wasm_trusted_ml_dsa_publisher_key`. Keep the Ed25519 key and the default
   `Any` requirement.
2. Re-sign every module you keep, with `sign_wasm_module_composite` (or
   `sign_wasm_module_ml_dsa`). Seed or publish each new signature under the
   new policy. A verified signature replaces the stored one.
3. Set `wasm_signature_requirement(SignatureRequirement::Composite)` (or
   `MlDsa`) on every worker. From then on, a module that has only an Ed25519
   signature does not run.
4. Under `MlDsa`, you can then remove the Ed25519 key.

A module that still has only its Ed25519 signature after step 3 fails each run
with the non-retryable `WasmModuleInvalid` error. Its message names the
requirement and the scheme.

---

## Payload encryption at rest (issue #1825)

By default, Harvest stores workflow payloads in `harvest_events` as plain
JSON. A workflow that carries PII or secrets must encrypt them. Use
`autumn_harvest::aead_codec::AeadCodec`.

### What the codec does

- It uses AES-256-GCM from the RustCrypto `aes-gcm` crate. Harvest implements
  no cipher of its own.
- Each encode reads a fresh 96-bit nonce from the operating system RNG.
- Each payload starts with a header that holds the format version and the
  key id. The header is AEAD associated data, so it is authenticated.
- Decode fails for a wrong key, a changed byte, a changed header or a
  truncated payload.
- `DataKey` clears its bytes on drop. The AES round keys and the GHASH state
  are also cleared on drop. On aarch64, upstream `polyval` does not yet clear
  the GHASH state.
- `Debug` output and error text never hold key material or plaintext.

### What the codec does not cover

A registered codec always encrypts the payload fields of
`harvest_events.event_data`:
`input`, `output`, `payload`, `details`, `value` and
`last_completion_result`. With column encoding on, it also encrypts the codec
columns (issue #1979). The [column coverage](#column-coverage-issue-1979)
table lists every `JSONB` column and says which ones the codec covers. Each
clear column has a reason.

Failure text also stays in clear (issue #1920). The codec does not encrypt
these free-form strings in `harvest_events.event_data`:

- `error` in `WorkflowFailed`, `ActivityFailed`, `ActivityFailedExternally`,
  `LocalActivityFailed`, `LocalActivityExhausted`, `ChildWorkflowFailed` and
  `UpdateFailed`.
- `last_error` in `WorkflowStarted`.
- `reason` in `WorkflowCancelled`, `WorkflowResetFork`,
  `WorkflowResetTerminated`, `WorkflowForked`, `WorkflowExecutionPaused` and
  `WorkflowRedriven`.
- `message` in `ExternalAwaitFailed`.
- `error_type` and `reason_code`, which name a failure class.

The engine also writes the `error` columns of `harvest_workflow_executions`,
`harvest_task_queue` and `harvest_dead_letters` as plain text. The dead-letter
`failure_signature` derives from the error text. The history export keeps
every failure string above in clear, in both the full and the redacted JSON
mode. The redacted mode summarizes payload and token fields only. The Mermaid
diagram also prints some error text. A completion callback sends the error text
to its URL.

Erasure (issue #495) does not erase error text. Operators need it to diagnose
failures. A validation message often quotes the bad value, for example an email
address or a social security number.

Keep PII out of error strings. Only `WorkflowFailed`, `ActivityFailed`,
`ChildWorkflowFailed` and `ExternalAwaitFailed` carry a `details` field, which
the codec encrypts. Set it with `WorkflowFailure::with_details` or
`ActivityFailure::with_details`. A plain `Err(String)` sets no `details`. The
other variants have no encrypted field for failure data.

The agent cost ledger stays in clear too. See
[LLM cost ledger](#llm-cost-ledger-issue-1996).

Event types, ids, timestamps and workflow names also stay in clear. So do the
build id and the worker id in `DecisionCommitted` (issue #1833). A worker id
often holds a host name or a pod name. The redacted export keeps both. Do not put
PII in a search attribute, a workflow id or a workflow name. A memo is covered
only while column encoding is on. If a clear column must not hold PII, encrypt
the value in workflow code before Harvest sees it. Also use Postgres disk
encryption.

The associated data binds the version and the key id, not the row. A writer
with access to `harvest_events` can copy a ciphertext to another field, event
or execution under the same key, and it decodes. Restrict write access to the
Harvest database.

### Agent response cache (issue #1998)

The agent response cache is opt-in. It stores each answer in the embedder's
`PayloadStore`, encoded by the `PayloadCodecs` that the embedder passes in.
Pass a clone of the engine registry, so an active codec encrypts each entry.
A registry with no active codec stores entries in clear. The entry holds the
answer, its stop reason and its token usage. It holds no prompt. With an
active codec, a read refuses an entry that is not a codec envelope.

These cache fields stay in clear:

- The cache key. It is an unkeyed SHA-256 hash of the request and the tenant.
  A reader of the index can test a guessed prompt against a key. Set a secret
  `ResponseCache::namespace` to stop that.
- The blob key that the `PayloadStore` returns.

The default scope is the tenant. On Postgres, the activity reads the verified
tenant of the run (issue #1977). `AgentTask::tenant` cannot change it. A run
with no verified tenant uses `AgentTask::tenant` as a declared tenant. Only a
principal with no tenant binding can start such a run. A declared tenant
never shares an entry with a verified tenant of the same name. A local
activity cannot read the tenant, so it skips the cache.

`CacheScope::Shared` lets every tenant read every entry. A hit records
`cache_hit: true` in the run history. A tenant can therefore learn that
another tenant sent the same request.

Erasure (issue #495) does not reach the cache. Key rotation (issue #948) does
not re-encrypt cache entries. `ResponseCache::max_age` limits what the cache
serves, not what the store keeps. Give the cache its own store, with an
expiry of at least `max_age`.

### Column coverage (issue #1979)

Column encoding is off by default. Turn it on with
`HarvestBuilder::encode_payload_columns()`, or with
`PayloadCodecs::set_column_encoding(true)`.

**Upgrade order.** This release always decodes the codec columns. An older
release reads an envelope as literal data. So upgrade every worker and every
API process first. Then turn column encoding on. Existing rows keep the form
they were written in. The rotation sweep converts envelopes from key to key.
It never encrypts a value written in clear.

**Read surfaces.** The engine decodes a codec column before it uses the
value. This covers the workflow handler, the client handle, signal ingest and
queries. It also covers retries, reruns, forks and DLQ replay. So do
completion triggers and callbacks, cross-shard children, external awaits and
the quota reconciler.

The management API and the Vantage UI follow the read-path decode rules
(issue #608). An admin sees plaintext when `decode_payloads_on_read` is on.
Any other caller sees the stored envelope. The list surfaces and the MCP
status and watch tools always show the stored envelope. See
[`docs/operations/read-path-decode.md`](operations/read-path-decode.md).

**Task rows and short-lived copies (issue #2043).** With column encoding on,
an activity task row stores its input, result and checkpoint encoded. A
finished activity row stays until task retention removes it. So it is not
short-lived. A completion-callback delivery and its dead letter store the
webhook body encoded. The scanner decodes the body before it signs and sends
it, so the receiver always gets plaintext. A debounce, throttle or outbox row
stores its input encoded, and the fire path decodes it before the start. The
batch executor decodes a job payload before it sends each signal. A session
task keeps its session id in clear, because the id is not payload.

A stored value that does not decode never starts work on ciphertext:

- An activity attempt fails with `PayloadDecodeFailed`. The retry policy
  applies. The attempt counts on `harvest.activity.failed`, but not toward
  a circuit breaker trip. On each backend, a session acquire input that
  does not decode fails its run.
- The debounce, throttle and outbox scanners move the row back and log a
  warning that holds no payload text. A throttle row past its deadline is
  still dropped. The throttle claim has no floor on the move, so a throttle
  row is written and logged once per 30-second window. The row starts after an
  operator restores the key.
- The batch executor leaves a signal job as it is and logs a warning. A cancel
  or terminate job never reads the payload, so a missing key does not block it.
- The callback scanner counts the failure as a delivery attempt. The delivery
  backs off. After its last attempt, it moves to the dead-letter queue with the
  stored body. A redrive sends the body after an operator restores the key.

**Buffers, specs, schedules and headers (issue #2043).** Four more groups hold
payload copies. The engine encodes them too.

- An event batch stores one envelope for each buffered input. The SQL append
  and the element count still work. The immediate flush and the timed fire
  decode each element before the start. The byte cap of a batch counts the
  stored bytes, so ciphertext reaches the cap sooner than plaintext.
- A cross-shard child spec is one envelope. It holds the child input and its
  headers. The relay decodes it before it creates the child.
- A schedule input is one envelope. Registration and the schedule API encode
  it. The reconciler compares the decoded value, so a new nonce is not drift.
  `PayloadCodecs::stored_column_holds` holds that rule, and the SQLite upsert
  calls it too. While writes encrypt, under a keyed codec or a default codec,
  a cell in clear reads as drift.
  The tick, a manual trigger and a backfill decode it before the start. The
  schedule API and the UI show the stored envelope.
- The context headers of an execution and of an activity row are one envelope
  each. The start path, a retry, a rerun, the workflow worker and the activity
  worker decode them. The start options of a debounce, throttle or batch row
  hold the headers and the memo as an envelope too. The rotation census and
  sweep cover those two keys.

A value that does not decode never starts work without it:

- A workflow run whose headers do not decode fails. It writes no dead
  letter. An activity attempt fails with `PayloadDecodeFailed`. A workflow
  retry is skipped.
- A batch, debounce or throttle row moves back and stays. A cross-shard child
  stays pending. A due schedule stays due. A backfill slot counts as failed.
- An export includes the headers only for a caller who may decode. The
  retention archive never decodes, so it leaves an encoded header map out of
  the archived document. Plaintext headers never reach cold storage.

Every worker needs every key that can read a row. A worker without the key
fails an attempt that a peer could run.

**Upgrade order for these columns.** Upgrade every worker and every API
process before you turn column encoding on. If it is on already, turn it off,
finish the roll, and turn it on again. An older worker runs an activity on the
envelope. An older scanner sends the envelope to a receiver, starts a run on
it, or sends it as a signal.

**Rows from before the upgrade.** A row written before issue #2043 holds clear
values. A clear value that has the shape of an envelope reads as an envelope.
The census counts it, and the sweep converts it. A retired codec id makes that
cell unresolved, and an activity attempt on it fails with
`PayloadDecodeFailed`. Drain the activity queues before you turn column
encoding on. Wait for task retention, or run terminal task GC, before you
retire a key.

**Copies into a new row.** A continue-as-new successor and a reset fork are
new writes, as a workflow retry is (issue #2065). Each decodes the stored `input` and
`memo`, then encodes them under the active key. A fork or successor of a clear row is
therefore encoded, even though the sweep never encodes clear values. With the
switch off, the copy keeps the stored bytes. It never turns ciphertext into
clear. A registry that cannot decode a value also copies the stored bytes, so
no value is lost or guessed.
A shard move still copies the stored bytes.

**Codec failures during a signal.** A codec failure is `HarvestError::Codec`.
`HarvestError::is_codec_failure` is true for it and for the unknown-codec
errors. A failed encode never fails an external signal for good. The outbox and
inline delivery leave the request pending, and the next outbox sweep tries
again.

**Erasure.** Erasure (issue #495) tombstones the input, the heartbeat
checkpoint and the output of each task row of the run and of each erased
child. A NULL checkpoint or output stays NULL. A stored-result reference in
the output takes the tombstone too. Erasure replaces an encoded cross-shard
child spec with a tombstone, and it needs no key. Erasure deletes each
completion-trigger start of the run that waits in
`harvest_completion_trigger_outbox`, so that outbox keeps no copy of the
output.

**Behavior change for API clients.** Before column encoding, the output
column was always plaintext, so every caller of `GET /workflows/{id}/result`
got plaintext. With column encoding on, only an admin with
`decode_payloads_on_read` on gets plaintext. Turn on `decode_payloads_on_read`,
and give result readers admin access, before you turn on column encoding. The
Rust `WorkflowHandle` decodes with its own registry, so it is not affected. The
same holds for the checkpoints that `GET /workflows/{id}/stack` returns.

**Residual risk.** With the switch on or off, a new write escapes a value
shaped like a codec envelope, as the event codec does (issue #1253). A row
written before this release had no escape. If such a row holds an
envelope-shaped value, an engine read now decodes it. A missing key fails a
strict read. It never guesses.

The sweep and the census cover each column marked Covered. The list is
`codec_rotation::CODEC_COLUMNS`. A unit test parses `schema.rs` and fails when
a `JSONB` column has no row here. Each clear column has a reason.

| Column | Codec | Reason |
|---|---|---|
| `harvest_events.event_data` | Covered (payload fields) | The six payload fields above. Failure text stays in clear (issue #1920). |
| `harvest_workflow_executions.input` | Covered | The workflow input. |
| `harvest_workflow_executions.output` | Covered | The workflow result. |
| `harvest_workflow_executions.memo` | Covered | Operator notes can hold PII. No query reads into them. |
| `harvest_workflow_executions.search_attrs` | Clear | Visibility queries filter on it. Do not put PII in it. |
| `harvest_workflow_executions.context_headers` | Covered | The whole header map is one envelope. The worker, the retry and the rerun decode it, and a failure stops the run. An export decodes it only for a caller who may decode. The archive leaves it out. |
| `harvest_workflow_executions.workflow_retry_policy` | Clear | Engine configuration, not payload. |
| `harvest_workflow_executions.completion_callbacks` | Clear | Callback targets, not payload. |
| `harvest_workflow_executions.migrated_from_shards` | Clear | Shard bookkeeping, not payload. |
| `harvest_task_queue.input` | Covered | A workflow task and an activity task both store the input encoded. A finished activity row stays until task retention removes it. PII erasure tombstones it. |
| `harvest_task_queue.output` | Covered | The workflow task stores the same form as `harvest_workflow_executions.output`. An activity task stores its result encoded. A stored-result reference holds no payload and the codec leaves it as it is. PII erasure tombstones an output that is not NULL. |
| `harvest_task_queue.heartbeat_details` | Covered | The activity checkpoint. The heartbeat flusher encodes it, and a retry decodes it. PII erasure tombstones a checkpoint that is not NULL. |
| `harvest_task_queue.retry_policy` | Clear | Engine configuration, not payload. |
| `harvest_task_queue.trace_context` | Clear | Trace ids, not payload. |
| `harvest_task_queue.required_capabilities` | Clear | Routing labels, not payload. |
| `harvest_task_queue.context_headers` | Covered | A copy of the execution cell, which an activity row can extend with the result-writer marker. The activity worker decodes it, and a failure fails the attempt. |
| `harvest_schedules.workflow_input` | Covered | The input of every scheduled run. Registration and the schedule API encode it. The reconciler compares the decoded value, so a new nonce is not drift. The tick decodes it before the start. |
| `harvest_schedules.buffered_runs` | Clear | Fire times only. |
| `harvest_schedules.retry_policy` | Clear | Engine configuration, not payload. |
| `harvest_schedule_overrides.workflow_fields` | Clear | Operator schedule settings of a code-declared workflow schedule (#2386): cadence, policies and caps. The run input is in `workflow_input`, not here. |
| `harvest_schedule_overrides.workflow_input` | Covered | The operator input of a code-declared workflow schedule (#2412). The override API encodes it, and the scheduler decodes it before it converges the schedule row. A cell that does not decode holds back its own schedule only. A new input or a clear replaces it with no decode. A cell stored while column encoding was off stays in clear until the next PATCH. |
| `harvest_kept_local_results.output` | Covered | The output of a local body whose attempt did not commit. The worker encodes it as a history payload, and the next claim decodes it before the append. The append deletes the row. PII erasure deletes the rows of the run. |
| `harvest_kept_local_results.error` | Clear | The error text of a failed local body, in the same form as the `error` field of `LocalActivityFailed`. |
| `harvest_kept_local_results.llm_calls` | Clear | Model names and token counts, as the LLM ledger stores them. |
| `harvest_agent_overlays.body` | Clear | An agent profile overlay (#2371): prompt text, bounds and a model name. `BYTEA`, not `JSONB`. A run reads it as configuration. Do not put secrets or PII in an overlay. |
| `harvest_signals.payload` | Covered | The signal payload. Signal ingest decodes it before it records `SignalReceived`. |
| `harvest_entity_state.snapshot` | Covered | The latest keyed-entity state (#2259). A trigger copies the encoded value of the snapshot event, so it holds the same envelope. Entity reads decode it. Erasure tombstones it. |
| `harvest_stream_chunks.chunk` | Clear | Durable output chunks (#1974). The stream route sends them as stored. PII erasure deletes them. Do not put secrets in a chunk. |
| `harvest_dead_letters.input` | Covered | The failed task input. A completion-callback entry carries the webhook body in the stored form, so it is encoded too. |
| `harvest_workers.queues` | Clear | Worker registration, not payload. |
| `harvest_workers.shard_assignments` | Clear | Worker registration, not payload. |
| `harvest_workers.labels` | Clear | Worker capabilities, not payload. |
| `harvest_build_policies.ramp_aborted` | Clear | Rollout state, not payload. |
| `harvest_batch_jobs.filter` | Clear | An operator filter, not payload. |
| `harvest_batch_jobs.signal_payload` | Covered | The operator-supplied batch payload. Only a signal job stores it, and the executor decodes it before it sends each signal. A cancel or terminate job stores none. |
| `harvest_batch_jobs.errors` | Clear | Failure text (issue #1920). |
| `harvest_batch_jobs.processed_ids` | Clear | Ids only. |
| `harvest_schedule_decisions.detail` | Clear | A scheduler decision record, not payload. |
| `harvest_completion_triggers.terminal_states` | Clear | Trigger configuration, not payload. |
| `harvest_completion_triggers.input_mapping` | Clear | Trigger configuration, not payload. |
| `harvest_completion_triggers.condition` | Clear | Trigger configuration, not payload. |
| `harvest_completion_trigger_outbox.target_input` | Covered | The input of a deferred trigger start. The relay decodes it before the target start. PII erasure of the source deletes the row, so the target never starts. |
| `harvest_completion_trigger_outbox.priority` | Clear | Scheduling, not payload. |
| `harvest_cross_shard_children.child_spec` | Covered | The whole spec is one envelope. It holds the child input and its headers. The relay decodes it before it starts the child. Erasure replaces an encoded cell with a tombstone and needs no key. |
| `harvest_debounce.last_input` | Covered | The buffered start input. The fire path decodes it before the start. |
| `harvest_debounce.start_options` | Covered | The `context_headers` and `memo` keys each hold an envelope. The other keys are start configuration. The fire path decodes both keys before the start. |
| `harvest_start_throttle.input` | Covered | The deferred start input. The fire path decodes it before the start. |
| `harvest_start_throttle.start_options` | Covered | The `context_headers` and `memo` keys each hold an envelope. The other keys are start configuration. The fire path decodes both keys before the start. |
| `harvest_event_batches.buffered_payloads` | Covered | One envelope for each buffered input. The SQL append and the element count still work. The fire path and the immediate flush decode each element before the start. |
| `harvest_event_batches.start_options` | Covered | The `context_headers` and `memo` keys each hold an envelope. The other keys are start configuration. The fire path decodes both keys before the start. |
| `harvest_completion_deliveries.event_filter` | Clear | Callback configuration, not payload. |
| `harvest_completion_deliveries.payload` | Covered | The webhook body. The scanner decodes it before it signs and sends the body. |
| `harvest_completion_deliveries.retry_policy` | Clear | Callback configuration, not payload. |
| `harvest_execution_summaries.search_attrs` | Clear | As for the execution row. |
| `harvest_execution_summaries.result` | Covered | A verbatim copy of `harvest_workflow_executions.output`, so it holds the same envelope. |
| `harvest_execution_summaries.migrated_from_shards` | Clear | Shard bookkeeping, not payload. |
| `harvest_shard_migrations.staged_task` | Clear | A verbatim task-row snapshot during a shard move. It can hold an envelope that the sweep does not reach. Do not retire a key during a shard move. |

The SQLite backend encodes the payload fields of each event with the codec
that `SqliteRuntime::set_payload_codecs` installs (issue #2945). With
column encoding on, it also encodes the input, the output and the memo of a
run, each signal payload, the completion and outbox payloads, the activity
task rows, the context headers of a run, the schedule and schedule override
inputs, the debounce, throttle and batch buffers with their start options,
and the batch signal job payload. Its rotation sweep moves the events and
each of these columns onto the active key. The control database of a task
market holds the same envelopes as the file of the run. The driver seals
the input, the history and the context headers of a remote task or
decision. The serving process seals the heartbeat, the result and each
command payload of a remote attempt or cycle. Only a serving process opens
them, in memory. The verdict also seals the input digest of each frozen
run and trigger target, because a plain digest of a low-entropy input
yields to a guess. A deferred trigger start keeps that digest in
`frozen_target_json` under the column rule of its input, and the
rotation sweep reaches it. A close of a run fails its remote work, and an erasure
deletes the market rows of each erased run. The rotation sweep does not
reach a market row, as it does not reach a Postgres `staged_task`. Do not
retire a key while the market holds a row sealed under it. A row that does
not open fails its attempt, and the next publish seals the work again under
the active key. A verdict whose local body ran and that does not seal or
open fails its run instead, as a Postgres local result that does not encode
fails it. A local result that the payload store does not take fails its run
too, so the body never runs again. A Postgres local result never goes to
the payload store. The inbox of the control database seals the payload of a
cross-file signal, the input of a child start, the body of a front op and
the outcome of an awaited run with the codecs of the app. Each process of
the fleet needs the same codec keys. The rotation sweep does not reach an
inbox row. An erasure tombstones its fields, sealed or not.
Key activation and retirement keep the Postgres key state table and its
fail-closed checks on each file. See
[`sqlite-plugin.md`](sqlite-plugin.md). The Redis backend does not use the
codec. The connector dead-letter table, `harvest_connector_dead_letters`,
stores raw message bytes in clear.

### LLM cost ledger (issue #1996)

The [agent cost ledger](llm-cost-ledger.md) stores one row per LLM call in
`harvest_llm_ledger`. The codec does not cover this table. Every column is
in clear:

| Column | Holds |
|---|---|
| `workflow_exec_id`, `event_id`, `call_index` | The run, its completion event and the call order. |
| `activity_name` | The activity type of the step. |
| `model` | The model id that the activity or the agent model names. |
| `input_tokens`, `output_tokens` | The token counts. |
| `cost_usd_micros` | The cost in millionths of a US dollar, or `NULL`. |
| `latency_ms` | The call latency. |
| `recorded_at` | The completion time, equal to the completion event's `timestamp`. |

The fields are in clear by design. SQL usage reports sum them without a key,
so a report never decrypts an event. The LLM budgets (issue #1997) sum the
same rows, joined to the run for its tenant key. An operator who reads the database
sees which models a tenant uses, how many tokens it spends and what it
costs. Accept that before your activities record calls.

The ledger holds no prompt and no answer. Those stay in the encrypted
`input` and `output` fields. The model id is the only free-form text. The
engine accepts only a token of 1 to 200 bytes: ASCII letters, digits and
`._:/@+~-`. A prompt or a sentence does not fit, but the engine cannot detect
PII. Keep PII out of the model id.

Erasure (issue #495) deletes the rows of the run and reports
`ledger_rows_deleted` (issue #2267). A row names the run and its models.
The spend of an erased run then leaves the LLM budget sums.
Retention deletes them with the run. The cross-region DR publication copies
them to the standby. The history archive does not hold them.

The SQLite backend keeps the same columns in its own `harvest_llm_ledger`
(issue #2275). There, `exec_id` names the run and `event_seq` names the
completion event. The codec does not cover this table there either, so
every ledger column is in clear.

### Key providers

Load each data key once, at startup, through a `KeyProvider`:

| Provider | Key source |
|----------|------------|
| `EnvKeyProvider` | An environment variable that holds base64. The key stays in the process environment. |
| `FileKeyProvider` | `<dir>/<key_id>.key` that holds base64, for example a secret volume. |
| `KmsKeyProvider` | A wrapped data key that a KMS unwraps (envelope encryption). |

`KmsKeyProvider` calls a KMS through the one-method `KmsDecrypt` trait. The
core crate has no cloud dependency. `autumn-harvest-plugin` features supply
the supported KMS bindings:

| KMS | Plugin feature | Binding | Context binding |
|-----|----------------|---------|-----------------|
| AWS KMS | `aws-kms` | `aws_kms::AwsKms` | Encryption context |
| HashiCorp Vault Transit | `vault-transit` | `vault_transit::VaultTransit` | Key derivation context |

Each binding passes one shared test suite (`kms_conformance`, issue #1981).
Vault Transit runs on any cloud and on premises. Harvest has no GCP Cloud KMS
or Azure Key Vault binding yet. For another KMS, implement `KmsDecrypt` and
send the context to the KMS as authenticated data.

#### AWS KMS

To make a wrapped key, call `GenerateDataKey` with the codec key id as the
encryption context:

```sh
aws kms generate-data-key --key-id "$KMS_KEY_ARN" --key-spec AES_256 \
  --encryption-context harvest_codec_key_id=2026-10 \
  --query CiphertextBlob --output text > 2026-10.wrapped.b64
```

The CLI writes the wrapped key as base64. Load it with
`with_wrapped_key_base64`. Never store the `Plaintext` field. KMS refuses to
unwrap the key under another key id or another KMS key.

The application needs the plugin feature, and `aws-config` to load AWS
credentials. The plugin re-exports `aws_sdk_kms`.

```toml
[dependencies]
autumn-harvest-plugin = { version = "0.12", features = ["aws-kms"] }
aws-config = { version = "1", features = ["behavior-version-latest"] }
```

```rust,ignore
use autumn_harvest::aead_codec::{AeadCodec, KmsKeyProvider};
use autumn_harvest_plugin::aws_kms::{AwsKms, aws_sdk_kms};

let kms = AwsKms::new(aws_sdk_kms::Client::new(&aws_config::load_from_env().await));
let wrapped = std::fs::read_to_string("2026-10.wrapped.b64")?;
let keys = KmsKeyProvider::new(kms, kms_key_arn).with_wrapped_key_base64("2026-10", &wrapped)?;
let harvest = HarvestBuilder::new()
    .aead_payload_codec_key(AeadCodec::load(&keys, "2026-10").await?)
    .try_build()?;
```

#### HashiCorp Vault Transit

The `vault-transit` feature uses the `reqwest` client that the plugin already
has. It adds no crate to the lockfile. Make a Transit key with key derivation. Vault uses
the context only for a derived key, so the binding refuses any other key.

```sh
vault secrets enable transit
vault write transit/keys/harvest derived=true
vault write -field=ciphertext transit/datakey/wrapped/harvest bits=256 \
  context="$(printf '{"harvest_codec_key_id":"2026-10"}' | base64 | tr -d '\n')" \
  > 2026-10.wrapped
```

The context is the base64 of the compact JSON object above. Use the codec key
id as the value, and add no spaces. The `datakey/wrapped` endpoint returns the
ciphertext only, so the plaintext key never leaves Vault. Vault refuses to unwrap the key under
another key id or another Transit key.

Give the Harvest token this policy. The binding reads the key to check that
derivation is on. With another mount or a namespace, change the paths to match.

```hcl
path "transit/keys/harvest"    { capabilities = ["read"] }
path "transit/decrypt/harvest" { capabilities = ["update"] }
```

```toml
[dependencies]
autumn-harvest-plugin = { version = "0.12", features = ["vault-transit"] }
```

```rust,ignore
use autumn_harvest::aead_codec::{AeadCodec, KmsKeyProvider};
use autumn_harvest_plugin::vault_transit::VaultTransit;

let vault = VaultTransit::new(std::env::var("VAULT_ADDR")?, std::env::var("VAULT_TOKEN")?);
let wrapped = std::fs::read_to_string("2026-10.wrapped")?;
let keys = KmsKeyProvider::new(vault, "harvest")
    .with_wrapped_key("2026-10", wrapped.trim().as_bytes().to_vec());
let harvest = HarvestBuilder::new()
    .aead_payload_codec_key(AeadCodec::load(&keys, "2026-10").await?)
    .try_build()?;
```

The wrapped key is the `vault:v1:` text. Load it with `with_wrapped_key`, not
`with_wrapped_key_base64`.

- `with_mount` sets another Transit mount. Each mount segment uses letters,
  digits, `_`, `-` and `.` only.
- `with_namespace` sets a Vault Enterprise namespace.
- The address must use `https`. Plain `http` is allowed for a loopback host,
  for example a Vault Agent sidecar. `allow_plain_http` allows it for other
  hosts, for development only.
- The default client follows no redirect, so the token goes to the configured
  address only. It sends plain `http` direct, never through a proxy. It trusts the bundled public CA roots, not the OS store, and
  it ignores `VAULT_CACERT`.
- Each request times out after 30 seconds, also with `with_client`.
- `VaultTransit::new` takes the token once. The binding does not renew it. The
  token must be valid when the process loads its keys.

For a private CA, pass your own client to `with_client`. Turn off redirects on
it. The module re-exports `reqwest`.

```rust,ignore
use autumn_harvest_plugin::vault_transit::reqwest;

let ca = reqwest::Certificate::from_pem(&std::fs::read("vault-ca.pem")?)?;
let client = reqwest::Client::builder()
    .add_root_certificate(ca)
    .redirect(reqwest::redirect::Policy::none())
    .build()?;
let vault = VaultTransit::new(vault_addr, vault_token).with_client(client);
```

### Codec rollout

Use `aead_payload_codec_key`, not `payload_codec`, from the first deployment.
It writes the key id into each envelope, so a later rotation needs no
`legacy` key.

The first key registered becomes active at once. That is safe for one
process. In a fleet with more than one process, an upgraded process could
then write keyed envelopes before every reader can decode them. So, for a
fleet, do the rollout in two steps:

1. Register `IdentityCodec` under `CODEC_LEGACY_KEY_ID` before the AEAD
   codec. The legacy key stays active, so writes do not change. Deploy this
   build to every process.
2. Call `codec_rotation::activate_codec_key` for the AEAD key id. That call
   checks that every live worker can read the key, records it, and then
   switches new writes to it.

Activation encrypts new writes only. Payloads that an existing deployment
already stored stay in clear. The rotation sweep re-keys ciphertext only, so
it never encrypts them, and its census does not count them. A sweep can
therefore report completion while old plaintext remains. To remove old
plaintext, let retention delete it, or erase it with
`POST /workflows/{id}/erase-payloads` (terminal executions only). Harvest has
no plaintext-to-ciphertext migration. That migration would be a third
in-place mutation of `harvest_events`, and the engine invariants in
`AGENTS.md` allow two.

```rust,ignore
use autumn_harvest::payload_codec::{CODEC_LEGACY_KEY_ID, IdentityCodec};

let harvest = HarvestBuilder::new()
    .payload_codec_key(CODEC_LEGACY_KEY_ID, IdentityCodec)
    .aead_payload_codec_key(AeadCodec::load(&keys, "2026-10").await?)
    .try_build()?;
```

A deployment that already uses `payload_codec(AeadCodec)` has history with no
`kid`. Keep that `payload_codec` call when you add keyed codecs. The kid-less
history decodes through it.

### Rotation and the nonce limit

A random 96-bit nonce can repeat. NIST SP 800-38D limits each key to 2^32
encodes with random nonces. At that limit, the chance of any repeated nonce is
about 2^-33. Each payload field is one encode. The rotation sweep re-encodes
each stored field, so the sweep also counts against the new key. Rotate each
key well before the limit, and at once after a key leak.

To rotate, load a codec for the new key id and register it. Activate it with
`codec_rotation::activate_codec_key`. The issue #948 sweep then re-encrypts
stored ciphertext under the new key. It does not touch stored plaintext.

The sweep does not re-encrypt offloaded blobs (issue #524). Retirement
removes the old codec from the registry, so the read path can no longer
decode a blob that the old key encrypted. If you use payload offloading,
re-key the offloaded blobs before you retire the old key. Then retire the old
key. Destroy the old key material only after that. See "What zero does and
does not authorise" in
[`operations/codec-key-rotation.md`](operations/codec-key-rotation.md).
`replay_fidelity_is_byte_identical_across_a_sweep` proves that replay stays
byte-identical across a sweep with this codec.

---

## Supply chain (issue #1826)

The plan is in
[`plans/2026-10-06-supply-chain.md`](plans/2026-10-06-supply-chain.md).

### Daily advisory scan

`.github/workflows/advisory-scan.yml` runs `cargo deny check advisories` every
day at 05:37 UTC. The CI `dependency-audit` job runs on code changes only, and
a new RUSTSEC advisory needs no code change. Both jobs install the same
`cargo-deny` version.

A failed scheduled scan opens the issue "Advisory scan: cargo deny check
advisories failed", or comments on it. The body lists each RUSTSEC id and
quotes the scan output. To close the issue, fix each finding or add a reasoned
`ignore` entry to `deny.toml`. The next clean scan closes the issue.

### Pinned actions and Dependabot

Each `uses:` pins a commit SHA, with a `# <tag>` comment. A tag can move to new
code, and a SHA cannot. `cargo xtask audit action-sha-pin` fails the `lint` job
on any other form.

`.github/dependabot.yml` opens weekly update pull requests against `trunk-dev`,
for `cargo` and `github-actions`. Dependabot changes the SHA and the comment
together.

### Verifying a release

Each release archive ships with a CycloneDX SBOM (`.cdx.json`) and a Sigstore
bundle (`.sigstore.json`) for each file. The TypeScript client tarball
(`.tgz`) ships the same way. The binaries are built with `cargo auditable`, so
each binary holds its own dependency list.

The bundles are the trust anchor. `SHA256SUMS` is not signed. Use it only to
check a download for damage.

Verify the signature. Replace the version in each name:

```sh
cosign verify-blob \
  --bundle harvest-0.12.0-x86_64-unknown-linux-gnu.tar.gz.sigstore.json \
  --certificate-identity https://github.com/autumn-foundation/autumn-harvest/.github/workflows/release.yml@refs/tags/v0.12.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  harvest-0.12.0-x86_64-unknown-linux-gnu.tar.gz
```

Verify the build provenance and the SBOM attestation. Always pass the tag
and the workflow. `--repo` alone accepts an attestation from any workflow
run of this repository.

```sh
gh attestation verify harvest-0.12.0-x86_64-unknown-linux-gnu.tar.gz \
  --repo autumn-foundation/autumn-harvest \
  --source-ref refs/tags/v0.12.0 \
  --signer-workflow autumn-foundation/autumn-harvest/.github/workflows/release.yml
gh attestation verify harvest-0.12.0-x86_64-unknown-linux-gnu.tar.gz \
  --repo autumn-foundation/autumn-harvest \
  --source-ref refs/tags/v0.12.0 \
  --signer-workflow autumn-foundation/autumn-harvest/.github/workflows/release.yml \
  --predicate-type https://cyclonedx.org/bom
```

Scan an extracted binary for advisories with `cargo audit bin <path>`.

A manual run of the Release workflow is a dry run. So is a pull request that
changes `release.yml`. A dry run builds, writes the SBOM and signs, but
writes no attestation and publishes nothing. Its files are in the
`signed-<target>` workflow artifacts. A fork or Dependabot pull request gets
no OIDC token, so its dry run does not sign. It keeps the `unsigned-<target>`
artifacts only.

## Production-readiness checklist

Before deploying the Harvest management API to a production environment, verify
the following:

### 1. Authentication middleware is configured

```rust
// Confirm api_with_auth (not api) is used in production
HarvestPlugin::new()
    .api_with_auth("/api/harvest", /* your middleware */)
```

### 2. Unauthenticated mutating requests are rejected

Run each command **without credentials**. Every request must return `401` or
`403` before any workflow, DLQ, schedule, batch, or retention side effect occurs.
Outside the `dev` profile, Harvest returns `401` here even with no middleware
(issue #1802). A `2xx` or a handler error means one of three things. The
profile is `dev`, the opt-out is set, or your declared auth layer admits
anonymous callers.

```bash
BASE="https://your-app.example.com/api/harvest"

# Workflow start (mutating)
curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$BASE/workflows/my-workflow/start" \
  -H "Content-Type: application/json" -d '{}'
# Expected: 401 or 403

# DLQ bulk replay (mutating)
curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$BASE/dead-letters/replay" \
  -H "Content-Type: application/json" -d '{"ids":[]}'
# Expected: 401 or 403

# Schedule creation (mutating)
curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$BASE/admin/schedules/workflow" \
  -H "Content-Type: application/json" -d '{}'
# Expected: 401 or 403

# Batch submission (mutating)
curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$BASE/batch-operations" \
  -H "Content-Type: application/json" -d '{}'
# Expected: 401 or 403

# Retention run-now (mutating)
curl -s -o /dev/null -w "%{http_code}" \
  -X POST "$BASE/admin/retention/run-now" \
  -H "Content-Type: application/json" -d '{}'
# Expected: 401 or 403
```

A 100% rejection rate from these five representative endpoints is the minimum
bar. The Harvest security test suite (`tests/security.rs`) covers all 20
mutating routes with `RequireAuth` applied and serves as the canonical
regression suite.

### 3. Read-only routes are appropriately protected

`ReadOnly` routes do not mutate state but may expose sensitive operational data
(execution IDs, payload previews, schedule definitions). Protect them with the
same middleware layer as mutating routes unless your threat model explicitly
permits unauthenticated read access.

### 4. Actor header is populated post-authentication

```http
X-Harvest-Actor: alice@example.com
```

Set this header from your authentication middleware after the caller is
identified. The audit trail stores it as the `actor` field on every mutation
record. Without it, records default to `"anonymous"`.

### 5. Multi-shard deployments

Authentication middleware applies uniformly across all shards because it wraps
the router layer, not individual handlers. No extra configuration is needed for
multi-shard deployments.

A deployment with tenant cells needs one more check. The authorizer hook
must refuse a pin into a cell the caller does not own. See
[Multi-tenant deployment](#multi-tenant-deployment-issue-1837).

### 6. The API rate limiter is on

Turn on the [API rate limiter](#api-rate-limiting) with
`with_api_rate_limit` or `StandaloneAdminAuth::with_rate_limit`. Configure
`[security.trusted_proxies]` when a proxy fronts the API. Send a burst from
one client, then check for `429` with `Retry-After`. Watch
`harvest_api_rate_limited_total` for refusals of real clients.

### 7. SSO users have the least role they need

With [OIDC login](#oidc-login), map each group to the narrowest role. Log in
as a viewer and check that a mutation gets `403`. Give `harvest-admin` to as
few groups as you can, because it can mint API tokens.

### 8. Payloads that carry PII are encrypted

If a workflow carries PII or secrets, register an `AeadCodec` with
`aead_payload_codec_key`. Load the key from a `KeyProvider`, never from
source code. Keep PII out of error text. Read
[what the codec does not cover](#what-the-codec-does-not-cover).

---

## Route classification regression test

The exhaustiveness guard in `autumn_harvest::audit` ensures that no route can
be added to `harvest_api_router` without being explicitly classified. The test
`audit::tests::route_classification_covers_all_known_routes` fails if any route
is present in `ALL_MUTATION_ROUTES` but missing from `CLASSIFIED_ROUTES`.

When adding a new management route:

1. Register it in `harvest_api_router` (`crates/autumn-harvest-plugin/src/api/router.rs`).
2. Add it to `ALL_MUTATION_ROUTES` (`crates/autumn-harvest/src/audit.rs`) with the
   appropriate audit operation or `None`.
3. Add it to `CLASSIFIED_ROUTES` (`crates/autumn-harvest/src/audit.rs`) with the
   correct `RouteClass` (`PublicSafe`, `ReadOnly`, or `Mutating`).
4. If it is `Mutating`, either wire an audit record in the handler or add an
   explicit entry to `EXCLUDED_ROUTES` with a justification comment.

Running `cargo test -p autumn-harvest --features db -- audit::tests` will catch
any omission before merge.
