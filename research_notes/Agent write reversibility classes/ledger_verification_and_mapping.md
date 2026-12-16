# Write ledger v0: citation check, design critique, and mapping onto autumn-harvest

Scope: this note checks `user_supplied_write_ledger_v0.md` (the "agent write ledger v0" proposal pasted by the user). It covers (a) each external claim, (b) the design, and (c) each field and invariant against the harvest code at trunk-dev head, 2026-12-07. Repo citations are paths relative to `/home/user/autumn-harvest`, with line numbers. Web checks were done on 2026-12-07. No repo file other than this note was changed.

## Q1. Are the proposal's external citations accurate?

### Takeaway
Three of the seven citations check out in substance: Kong (verbatim), PR #146 (verbatim), and the IETF draft number and date. Trida AI exists, but the proposal relabels its third bucket. Setproduct could not be found. The IETF status is out of date, because the draft is already in the RFC Editor queue. The two compliance anchors are overstated. SOC 2 CC7.2 is an anomaly-monitoring criterion, not a "tool-call log" specification. OCSF has AI objects and an AI profile but no AI or tool-call event class.

### Cited Findings
**Kong quote: FOUND, verbatim.**
- The sentence "A registry without a gateway provides discovery but not runtime governance." appears verbatim in the "MCP registry vs. MCP gateway" section of Kong's learning-center page "What is an MCP registry". The page is dated 13 May 2026 and the byline is "Kong", with no named author. Nearby lines: "The registry is the discovery layer." "The MCP gateway is the enforcement layer." — [Kong](https://konghq.com/blog/learning-center/what-is-an-mcp-registry)
- A web search for the exact phrase did not surface it. Only a direct fetch of the page confirmed it. — [search result set incl. Kong pages](https://konghq.com/blog/learning-center/what-is-an-mcp-registry)

**fkadusei/agent-identity-platform PR #146: FOUND, quotes accurate. The proposal's key formula is not what the PR does.**
- Title: "feat(tools): a resumed approval issues one refund, not two (S24)". The PR was merged into `main` on 2 October 2026. — [GitHub PR #146](https://github.com/fkadusei/agent-identity-platform/pull/146)
- Verbatim from the PR body: "The simulator already supported an `idempotency_key`, but nothing in the live wiring ever passed one … the field was always null, and a repeated resume of an approved refund could issue a second one." — [GitHub PR #146](https://github.com/fkadusei/agent-identity-platform/pull/146)
- Verbatim: "The enforcement core passes the verified approval id (and only then; an allowed call has no stable key)". — [GitHub PR #146](https://github.com/fkadusei/agent-identity-platform/pull/146)
- The PR's key is the **verified approval id alone**, and only for approved calls. The proposal's `sha256(grant_id|approval_id|tool|args_digest)` is an extrapolation, not the cited fix. — [GitHub PR #146](https://github.com/fkadusei/agent-identity-platform/pull/146); [proposal line 50](research_notes/Agent%20write%20reversibility%20classes/user_supplied_write_ledger_v0.md)
- Access note: the GitHub REST API refused this repository from this session. The PR was read through a public-page fetch.

**Setproduct, 21 Sep 2026, grey/blue/red write-class UI convention: NOT FOUND.**
- Two searches found no Setproduct page on agent action classes or colour-coded confirmation tiers. Related but different sources exist. Cloudscape's pattern offers "allow this time" / "allow for this chat" scopes. Divi's AI agent tags actions with risk levels, and destructive actions always ask. — [Cloudscape](https://cloudscape.design/gen-ai/patterns/user-authorized-actions/); [Divi help](https://help.elegantthemes.com/en/articles/16844032-approvals-and-risk-levels-in-the-divi-ai-agent)
- A Zapier post warns that asking every time trains reflexive approval. That cuts against "destructive = ask every time" as a sufficient control. — [Zapier](https://zapier.com/blog/how-much-should-ai-decide-without-asking/)

**Trida AI, "Make Agent Actions Reversible" (1 Nov): FOUND. The bucket names are partly misquoted.**
- A DEV Community repost from Trida AI is dated "Nov 1". The page text shows no year, and the original is on trida.ai. — [DEV / Trida AI](https://dev.to/tridaai/make-agent-actions-reversible-b28)
- The actual buckets: "Freely compensable: reservations, holds, drafts, internal records." "Compensable at a cost: charges, bookings, anything a customer or another team can observe." "Not compensable: a sent message, a published page, a submitted form." — [DEV / Trida AI](https://dev.to/tridaai/make-agent-actions-reversible-b28)
- "Leaves a residue" appears inside bucket 2: "The compensation works, but it leaves a residue: a refund that takes days to settle". "Past the pivot" does **not** appear. The post says: "the pivot transaction, the point of no return in a sequence", and "The pivot itself sits on the boundary". — [DEV / Trida AI](https://dev.to/tridaai/make-agent-actions-reversible-b28)
- The post backs the proposal's governing rule. It describes an "action register" where "the gateway writes one entry" per tool call. The entry records "what was done" and the identifier that the compensation needs. The gateway "refuses a compensable action that arrives without a named compensation." It has no intent/outcome split and no `no_undo_needed` flag. It ends with a consulting pitch. — [DEV / Trida AI](https://dev.to/tridaai/make-agent-actions-reversible-b28)

**draft-ietf-oauth-identity-chaining: number and date CORRECT. Status STALE.**
- The latest revision is -17, dated 19 July 2026 (Datatracker "last updated" 2026-12-03). Title: "OAuth Identity and Authorization Chaining Across Domains". Intended status: Proposed Standard. — [IETF Datatracker](https://datatracker.ietf.org/doc/draft-ietf-oauth-identity-chaining/)
- IESG state: **RFC Ed Queue**. Stream state: "Submitted to IESG for Publication". RFC Editor state: "Final Approval Pending". Not yet an RFC. "WG-adopted, not yet an RFC" is true but understates it. The IESG has approved the draft. — [IETF Datatracker](https://datatracker.ietf.org/doc/draft-ietf-oauth-identity-chaining/)

**SOC 2 CC7.2: the proposal MISCHARACTERISES it.**
- Secondary sources quote CC7.2 of the 2017 TSC: "The entity monitors system components and the operation of those components for anomalies that are indicative of malicious acts, natural disasters, and errors affecting the entity's ability to meet its objectives; anomalies are analyzed to determine whether they represent security events." The points of focus cover detection policies, detection measures, filters for anomalies, and (2022 revision) monitoring the detection tools themselves. — [Alert Logic CC7.2 page](https://docs.alertlogic.com/analyze/reports/compliance/SOC2-CC-7.2-security-event-anomaly-detection.htm); [ISMS.online CC7.2](https://www.isms.online/soc-2/controls/system-operations-cc7-2-explained/); [KirkpatrickPrice](https://kirkpatrickprice.com/tag/soc-2-academy/page/5/)
- Open Security Architecture labels CC7.2 "Monitoring components for anomalies". It maps it to NIST 800-53 AU-2/5/6/7/12, SI-4 and others. It says nothing about tool calls or AI. — [OSA SOC 2 TSC](https://opensecurityarchitecture.org/frameworks/soc2-tsc)
- The AICPA download page does not show the criterion text inline. The text is in a PDF that was not reached. — [AICPA TSC 2017 (rev. 2022)](https://www.aicpa-cima.com/resources/download/2017-trust-services-criteria-with-revised-points-of-focus-2022)

**OCSF AI coverage: objects and a profile, NO AI/agent/tool-call event class.**
- schema.ocsf.io serves v1.10.0 (1.11.0-dev in progress). Its categories are System Activity, Findings, IAM, Network Activity, Discovery, Application Activity, Remediation and Unmanned Systems. None of the class names relates to AI. — [schema.ocsf.io](https://schema.ocsf.io/)
- Profile `ai_operation`: "AI-specific attributes for model operations, retrieval systems, and agent activities." It adds `ai_agent`, `ai_capability`, `ai_model` (recommended), `ai_status`, `delegation` and `message_context`, all in the `context` group. — [OCSF ai_operation profile](https://schema.ocsf.io/1.10.0/profiles/ai_operation)
- Objects: `ai_agent` is "An autonomous AI agent that performs tasks under delegated authority", distinct from the EDR `agent` object. `ai_capability` is a callable tool, resource or prompt (MCP concepts) and "records the advertised description, not per-call data". `delegation` is a durable authorization context, and its parent reference forms a chain. — [OCSF objects](https://schema.ocsf.io/1.10.0/objects)
- Release history: `ai_operation` profile and `ai_model` arrived in 1.8.0 (16 Mar 2026). `ai_agent` and `delegation` arrived in 1.9.0 (3 Aug 2026). `ai_capability` arrived in 1.10 (20 Nov 2026). No AI-specific event class appears. The profile is applied to existing classes such as Process Activity and Application Lifecycle. — [OCSF releases](https://github.com/ocsf/ocsf-schema/releases)

### Inferences
- The proposal's "superset of the CC7.2 tool-call log" framing has no basis in the criterion text. CC7.2 asks for anomaly detection and analysis. A write ledger can be *evidence* for CC7.2 (and for CC8.1 change management), but no "CC7.2 tool-call log" exists to be a superset of.
- The OCSF open question in the proposal is now answerable. Emit ledger records as an existing class (e.g. an Application Activity class) carrying the `ai_operation` profile. Map `actor.agent_id` to `ai_agent`, `model_id` to `ai_model`, `delegation_chain` to a parent-linked `delegation`, and the tool to `ai_capability` (descriptor only). Write-class, compensation, residue and waiver have no OCSF home and need an extension or `unmapped`.
- The draft's status change matters to the design. Identity chaining is close to RFC, so a `delegation_chain` field that cites it is not speculative. Harvest still has no cross-domain grant model to fill it with (see Q3).

### Gaps
- The verbatim AICPA CC7.2 text was not read from the AICPA PDF. The quoted text comes from secondary compliance vendors. One search result claimed an AICPA exposure draft would add AI points of focus to CC7.x. It was not verified ([nhimg.org](https://nhimg.org/soc-2-ai-points-of-focus-guide), unverified).
- Setproduct may exist under a URL that search does not index. Absence of evidence is not proof that the article does not exist.
- The year of the Trida post is not visible in the fetched text.

## Q2. Is the ledger's design sound, and is it right-sized for a library/engine?

### Takeaway
The strongest ideas are the first-class `unknown` outcome with a deadline-bound readback, the separation of residue from irreversibility, waivers in place of a "no undo" flag, and enforcement-authored records. Two ideas are over-built or mis-specified for an embedded engine whose history is already a DB-guarded append-only log. An unkeyed `prev_hash` chain on every record adds little; a keyed export chain protects more. A content-hash idempotency key collapses legitimate repeats. The proposal also misses replay and crash semantics, edited approvals, erasure, and the problem of who reconciles.

### Cited Findings
(Design claims cite the proposal; harvest facts cite code. Section 3 has the full mapping.)
- The proposal's WriteOutcome is "mutated only by the reconciliation loop". — [proposal lines 24-25](research_notes/Agent%20write%20reversibility%20classes/user_supplied_write_ledger_v0.md)
- Harvest's audit-chain module explains why an unkeyed hash fails: "An unkeyed hash gives no protection against a database writer. That writer can recompute every later link. The key lives outside the database." — [crates/autumn-harvest/src/audit_chain.rs:61-66](crates/autumn-harvest/src/audit_chain.rs)
- The same module documents residual windows. A row is unprotected until the next export tick stamps it. "A writer who removes every chain value and the whole checkpoint leaves a table that looks unchained. Only the SIEM copy detects that." — [audit_chain.rs:12-14, 44-46](crates/autumn-harvest/src/audit_chain.rs)
- The `harvest_events` guard "stops mistakes. It is not a security boundary. DELETE and TRUNCATE are not guarded". Two sanctioned writers (erase, codec rotation) rewrite `event_data`. — [CLAUDE.md "Engine Invariants"](CLAUDE.md); [crates/autumn-harvest/src/append_only.rs:33-58](crates/autumn-harvest/src/append_only.rs)
- The PR #146 author stated the limit of approval-derived keys: "an allowed call has no stable key". — [GitHub PR #146](https://github.com/fkadusei/agent-identity-platform/pull/146)
- Harvest's approval `Edit` verdict runs a call "with these arguments. The policy does not check them again". — [crates/autumn-harvest-agent/src/approval.rs:33-37](crates/autumn-harvest-agent/src/approval.rs)
- In harvest, the tool author declares the effect. The model never sees it: `ToolDefinition { name, description, input_schema }` only. — [crates/autumn-harvest-agent/src/tool.rs:181-187](crates/autumn-harvest-agent/src/tool.rs) (per `harvest_codebase_map.md` §1)

### Inferences
**Strong.**
- *Intent before outcome.* Recording what was known before the write is the right core idea. Harvest already records it structurally. `ActivityScheduled` commits the full `ToolCallRequest` to append-only history before any worker runs the tool (Q3). The idea is sound. The second record type is redundant for harvest. The missing content is what goes *into* the intent: class, compensation reference, waiver.
- *`unknown` as a first-class status with `due_by`.* This is the most valuable field. In harvest a timed-out or crashed tool call surfaces either as a run error or as a silent re-run (Q3). Neither tells an operator "this write may or may not have landed". A deadline-bound readback is the correct shape, and harvest already has two deadline-bound request→resolution families to copy (Q3).
- *Residue separate from irreversibility, typed.* Trida's own bucket 2 ("compensable at a cost … leaves a residue") supports this. A typed list makes "cost of undo" queryable.
- *Waiver instead of `no_undo_needed`.* A waiver names who accepted which irreversible effect. A boolean flag lets a tool author silently opt out. This matches harvest's own default-to-distrust stance: an undeclared tool defaults to `Write`, and "a tool gets less trust only when it says so" ([tool.rs:152-156](crates/autumn-harvest-agent/src/tool.rs)).
- *Preflight vs proven.* Separating "the compensating endpoint exists" from "an unwind was observed to work" is honest. `proven` should be a timestamp plus canary id, not a boolean, because proof decays as the downstream system changes.

**Over-built for an engine (fits a hosted gateway product better).**
- *Per-record `prev_hash`/`record_hash`.* In harvest the model can never append to history. The engine writes it, and the DB trigger refuses `UPDATE`. An unkeyed chain adds detection only against a writer who cannot recompute SHA-256, which is nobody. Harvest's existing answer is a keyed HMAC chain stamped at export time and verified against a SIEM copy. Reuse that pattern on an exported ledger stream. Do not hash-chain `harvest_events`. A chain over raw `event_data` would also break on each sanctioned erasure.
- *`blast_radius_predicted`/`actual`, `budget.cap` per intent, `args_ref` vault URIs.* These are product features. Only a tool can know its blast radius. An engine can carry an opaque, tool-supplied value. It cannot compute one.
- *`delegation_chain` with OAuth grant ids.* This fits a gateway that mints grants. An embedded engine sees the app's `Principal` and its own agent mandate chain, not cross-domain token exchange.
- *Auditor re-runs preflight probes under the grant.* This needs a live credential to a third party at audit time. Make it an app-supplied hook, not a ledger invariant.

**Mis-specified.**
- *Gateway-derived key = hash(grant|approval|tool|args).* (1) The cited PR keys on the approval id alone, and only for approved calls. (2) A content hash merges two intentional identical writes, such as two separate $10 credits, into one. (3) The args can change after approval through an `Edit` verdict, so "approval + args digest" is not stable across that edit. (4) For a durable engine the real double-spend risk is not key variation by the agent. It is re-execution after a crash or a resume, and a key bound to the *recorded call slot* already solves that. An engine-minted, slot-bound key is the better primitive. A content-equality check is a separate loop-guard-style detector.
- *`class_disagreement` between "agent declares" and "policy assigns".* In harvest the LLM never declares a class. The tool author does, in code. A per-call disagreement counter therefore has nothing to count. A disagreement that matters is *tool-declared class vs operator-assigned class*. That is a static config lint, plus the existing check that refuses a call whose labels changed between decision and execution.
- *"Mutated only by the reconciliation loop".* A mutable outcome row contradicts an append-only history. The outcome should be a *fold* over appended events (attempted, observed, compensated, reconciled). A mutable projection table may sit on top, as `harvest_entity_state` and the outbox pending table already do.
- *Residue per-effect vs per-intent* (open question). Per-effect is right, because residue attaches to an effect (an email, a ledger row). Per-intent totals are a query.

**Missing.**
- Replay semantics: how a record behaves when the workflow replays. In harvest, replay must never re-emit a record.
- Crash re-execution distinguishability: the attempt and claim epoch, not just `status`.
- Edited approvals: the args actually executed vs the args the model proposed.
- PII erasure: a ledger that keeps `args_ref` beyond the erasure of its run creates a second PII store. Harvest's audit trail explicitly refuses to store payloads ([crates/autumn-harvest/src/audit.rs:3-5](crates/autumn-harvest/src/audit.rs)).
- Pivot ordering: whether compensable writes made *before* an irreversible call in the same run stay undoable. Trida names the pivot, and the ledger has no field for it.
- Who reconciles an `unknown` when the app is offline: the owner of the readback and its failure mode.
- Version skew: old workers reading new class names. Harvest's strict serde makes this a real risk (`harvest_codebase_map.md` §1).

## Q3. How does each ledger field and invariant map onto harvest?

### Takeaway
Harvest already holds most of WriteIntent's *provenance* in append-only history: the call, its args, the principal, the approval verdict, the engine-derived idempotency key, the model of the turn, and the agent mandate chain. It holds nothing of the *reversibility* content: class, compensation, residue, waiver, reconciliation. A tool call is one `agent_tool_call` activity. Its events are `ActivityScheduled` (intent), `ActivityStarted` (attempt, repeated on crash re-run), then `ActivityCompleted`/`ActivityFailed`/`ActivityTimedOut` (outcome). The engine has no `unknown` outcome. The external outbox and external-activity families are the closest existing models of request/resolution with a deadline.

### Cited Findings
**How a tool call is recorded.**
- `agent_tool_call` is `#[activity(start_to_close = "10m", retry = RetryPolicy::fixed(1, Duration::ZERO))]`. "It runs once. A tool failure is a result the model reads, not an activity error. A retry would run a side effect twice for no gain." — [crates/autumn-harvest-agent/src/workflow.rs:3987-4010](crates/autumn-harvest-agent/src/workflow.rs)
- `RetryPolicy::fixed(max_attempts, interval)` sets `max_attempts`, so `fixed(1, …)` means one attempt. — [crates/autumn-harvest/src/policy.rs:223-232](crates/autumn-harvest/src/policy.rs)
- Activity events: `ActivityScheduled { activity_id, name, input, queue }`, `ActivityStarted { activity_id, worker_id }`, `ActivityCompleted { activity_id, output }`, `ActivityFailed { activity_id, error, attempt, error_type, non_retryable, details }`, `ActivityTimedOut { activity_id, timeout_type }`. — [crates/autumn-harvest/src/event.rs:187-256](crates/autumn-harvest/src/event.rs)
- `call_tool` re-runs the activity only for a workspace-store failure, up to 3 times. Any other error returns `Err(err.to_string())`. — [workflow.rs:2683-2706](crates/autumn-harvest-agent/src/workflow.rs)
- `dispatch` races only `interruptible` tools against the interrupt signal. "Any other call runs to its end, because its side effect may be half done." — [workflow.rs:2461-2487](crates/autumn-harvest-agent/src/workflow.rs)
- The activity input is `ToolCallRequest`: `run_id`, `session_id`, `step`, `call` ("with the arguments a reviewer may have edited"), `read_only`, `allowed_tools`, `labels`, `flow_labels`, `workspace`, `skill`, `allowed_effects`, `probe_effects`, `principal` and `authorization_waits`. It has **no approval id, no class and no compensation field**. — [crates/autumn-harvest-agent/src/types.rs:896-948](crates/autumn-harvest-agent/src/types.rs)
- The activity output is `ToolOutcome { content, is_error, workspace?, authorization? }`. — [types.rs:971-990](crates/autumn-harvest-agent/src/types.rs)

**Crash and the `unknown` outcome.**
- `ToolContext` doc: "`run_id`, `step` and `call_id` together are an idempotency key. A call that was in flight at a crash runs again, and the key lets the tool see that." — [crates/autumn-harvest-agent/src/tool.rs:56-61](crates/autumn-harvest-agent/src/tool.rs)
- The re-run path is orphan reclaim. A worker crash leaves a `RUNNING` row, and "A `SKIP LOCKED` re-claim later re-dispatches" it. `crash_strikes` counts worker deaths, and a threshold sends the task to the DLQ. — [crates/autumn-harvest/src/poison_pill.rs:1-12](crates/autumn-harvest/src/poison_pill.rs)
- Each claim appends its own `ActivityStarted`. The engine guards against a lost connection appending "a second start" for the *same* claim. A genuine re-claim therefore leaves two `ActivityStarted` events for one `activity_id`. — [crates/autumn-harvest/src/worker/activity_start.rs:652-656, 766-775](crates/autumn-harvest/src/worker/activity_start.rs)
- `ToolContext` exposes `run_id`, `call_id`, `session_id`, `step`, `workspace`, `cancel`, `deadline`, `principal` and `authorization_waits`. It exposes **no attempt or claim number**. A tool cannot tell a first run from a crash re-run except through its own dedupe on the key. — [tool.rs:66-104](crates/autumn-harvest-agent/src/tool.rs)

**Approval and authorization.**
- Approval verdicts are `Approve | Edit { arguments } | Reject { reason }`, sent as signal payloads. — [crates/autumn-harvest-agent/src/approval.rs:25-44](crates/autumn-harvest-agent/src/approval.rs)
- The signal name is `tool_approval:{round}:{position}:{call_id}`, "unique to ONE wait in the whole run". So a stale decision cannot release another call. — [approval.rs:1-17, 46-58](crates/autumn-harvest-agent/src/approval.rs)
- `gated_call` sends one notice, then races the signal against `approval_timeout_secs`. A missing decision denies. `Edit` replaces `call.arguments`, then runs. — [workflow.rs:2168-2224](crates/autumn-harvest-agent/src/workflow.rs)
- A signal sent through the management API writes an audit row `workflow.signal` with `actor`, `operation`, `target_id`, `request_id`, `idempotency_key` and `status`. — [crates/autumn-harvest/src/audit.rs:40](crates/autumn-harvest/src/audit.rs); [crates/autumn-harvest/src/models.rs:1560-1571](crates/autumn-harvest/src/models.rs)
- Authorization: `Principal { end_user_id }`. A `Connected` answer "runs the same call again, with the same idempotency key". At most `MAX_AUTHORIZATION_WAITS` (3) + 1 runs, proven in Verus. — [crates/autumn-harvest-agent/src/authorization.rs:1-36, 84-96](crates/autumn-harvest-agent/src/authorization.rs)
- `authorization_waits` increments while the key stays the same. — [tool.rs:99-104](crates/autumn-harvest-agent/src/tool.rs); [workflow.rs:2453-2456](crates/autumn-harvest-agent/src/workflow.rs)

**Delegation, model and budget.**
- `Mandate { chain: Vec<String> /* root to holder */, max_depth, peers, tools, max_delegations, read_only, flow_labels, models }`. It is an agent-to-agent chain of names, with no grant ids or expiry. — [crates/autumn-harvest-agent/src/mesh.rs:375-400](crates/autumn-harvest-agent/src/mesh.rs)
- `ModelTurnRequest.model: Option<String>` is recorded per turn. — [types.rs:775](crates/autumn-harvest-agent/src/types.rs)
- `MeshBudget.max_cost_usd_micros` caps model spend for a mesh. It is not a per-write money cap. — [crates/autumn-harvest-agent/src/mesh_control.rs:87-97](crates/autumn-harvest-agent/src/mesh_control.rs)

**External outbox and external activities: existing request/resolution pairs.**
- "`ctx.signal()`, `ctx.cancel()` and `ctx.await_external()` record a request event. An outbox scanner … claims each request, acts on it and records a resolution event." A trigger-maintained pending table holds one row per unresolved request. "The claim keeps its own resolution check, so the table is a candidate set and not an authority." — [crates/autumn-harvest/src/external_outbox.rs:1-21](crates/autumn-harvest/src/external_outbox.rs)
- `OutboxFamily { requested, resolved: [_; 2], key }`. The families are Signal (`signal_id`), Cancel (`cancel_id`) and Await (`await_id`). — [external_outbox.rs:35-60](crates/autumn-harvest/src/external_outbox.rs)
- `ExternalSignalRequested` carries an optional `idempotency_key` that "dedups re-issued requests". `ExternalSignalFailed.reason_code` includes `target_unknown` "after the configured grace window". — [event.rs:613-650](crates/autumn-harvest/src/event.rs)
- External activity completion: `ActivityAwaitingExternal { token, input, schedule_to_close_secs }`, `ActivityCompletedExternally`, `ActivityFailedExternally { retryable }` and `ActivityExternalDeadlineExtended`. This is a durable "result pending, with deadline, resolved by an outside party" state. — [event.rs:472-518](crates/autumn-harvest/src/event.rs)
- The outbox projection is listed in CLAUDE.md as *not* an append-only exception, because it is a separate table. — [CLAUDE.md "Engine Invariants"](CLAUDE.md)

**Saga.**
- `Saga` is an in-memory LIFO stack, re-registered on replay. Compensations must be idempotent. Cancellation does not auto-compensate. Markers are `saga_compensated:{seq}` / `saga_compensation_failed:{seq}`, with "no new `WorkflowEvent` variant and no migration". The agent crate does not use it. — [crates/autumn-harvest/src/saga.rs:1-93](crates/autumn-harvest/src/saga.rs) (per `harvest_codebase_map.md` §3)

**Audit, export and tamper evidence.**
- `harvest_audit_log` covers management-API mutations only (`workflow.start`, `workflow.signal`, `external_activity.complete`, …). It "Does not store raw workflow payloads … the audit trail is not a second PII store." Agent tool calls are not audit rows. — [audit.rs:1-20](crates/autumn-harvest/src/audit.rs)
- Audit export streams those rows to a SIEM sink, at least once, with a per-shard monotonic `export_seq`. "No new `WorkflowEvent` variant. Zero replay-determinism impact." — [crates/autumn-harvest/src/audit_export/mod.rs:1-30](crates/autumn-harvest/src/audit_export/mod.rs)
- The optional keyed chain is `HMAC-SHA256(key, CHAIN_DOMAIN || chain_prev || newest_before || canonical(row))`, stamped at export under the cursor lock, with a MAC'd checkpoint and retention-aware gap proofs. — [audit_chain.rs:1-58](crates/autumn-harvest/src/audit_chain.rs)
- A grep for `ocsf` across `crates/` and `docs/` finds no hit. No OCSF mapping exists.

### Inferences
**Field-by-field mapping.** Present = exists today. Derivable = computable from recorded data without new storage. New = needs new code or storage.

WriteIntent:
| Ledger field | Harvest status | Where / how |
|---|---|---|
| `intent_id` | Present | `ActivityScheduled.activity_id` ([event.rs:187-196](crates/autumn-harvest/src/event.rs)). Equivalent: (run_id, step, call_id). |
| `nonce` "the write must carry" | Present as convention | The idempotency key (run_id, step, call_id) ([tool.rs:56-61](crates/autumn-harvest-agent/src/tool.rs)). Nothing checks that a tool forwards it downstream. |
| `recorded_at` | Present | The `harvest_events` row time of `ActivityScheduled` (DB `DEFAULT NOW()`, cf. [activity_start.rs:768-769](crates/autumn-harvest/src/worker/activity_start.rs)). |
| `actor.agent_id` | Derivable | `Mandate.chain` last element ([mesh.rs:376-377](crates/autumn-harvest-agent/src/mesh.rs)) or the task's agent kind. |
| `agent_version` | Derivable / partial | The active overlay version (immutable rows, CLAUDE.md #2371). No worker build id was found in tool-call records. |
| `model_id` | Derivable | `ModelTurnRequest.model` of the turn that issued the call ([types.rs:775](crates/autumn-harvest-agent/src/types.rs)). |
| `model_version` | New | No provider-returned model snapshot was found in the tool-call records. |
| `on_whose_behalf` | Present | `ToolCallRequest.principal` / `ToolContext.principal` ([types.rs:945](crates/autumn-harvest-agent/src/types.rs), [tool.rs:91-97](crates/autumn-harvest-agent/src/tool.rs)). |
| `delegation_chain` | Partial | Agent mandate chain only ([mesh.rs:375-400](crates/autumn-harvest-agent/src/mesh.rs)). No grant ids, scopes or expiries. OAuth chaining is new and belongs in the app's credential layer. |
| `tool.name` | Present | `ToolCallRequest.call.name` in the `ActivityScheduled.input`. |
| `tool.mcp_server`, `tool.version` | New | The harness has no MCP client (`harvest_codebase_map.md` §2). Tools have no version. |
| `args_digest` | Derivable | From `call.arguments` in the scheduled input. It must be computed *before* erasure if it is to survive it. |
| `args_ref` | Present (inline) | Args are stored in history and encrypted by the payload codecs. A separate vault ref is unnecessary. |
| `idem_key` | Present, different shape | An engine-composed slot key, not a hash of grant, approval and args. It is stable across crash re-runs and authorization re-runs ([authorization.rs:13-14](crates/autumn-harvest-agent/src/authorization.rs)). |
| `idem_key_source` | Constant | Always engine-derived. Replay never re-issues a recorded call. The PR #146 bug (re-resume issues a second refund) cannot recur through resume. |
| `write_class` | New | `ToolEffect` has 4 rungs and no reversibility ([tool.rs:17-55](crates/autumn-harvest-agent/src/tool.rs)). |
| `declared_class` | Present, different actor | The tool author declares `effect()`. The model does not ([tool.rs:152-156, 181-187](crates/autumn-harvest-agent/src/tool.rs)). |
| `class_disagreement` | New / partial analog | The activity refuses a call whose labels grew after the decision ([harness.rs:1649-1655](crates/autumn-harvest-agent/src/harness.rs)). That is decision-time vs run-time, not declared vs assigned. |
| `blast_radius_predicted` | New | Only a tool can supply it. |
| `budget` | New | `MeshBudget` caps model spend only ([mesh_control.rs:87-97](crates/autumn-harvest-agent/src/mesh_control.rs)). |
| `compensation.{kind,ref}` | New | `Saga` exists but is unused by agents, and `ToolOutcome` has no undo handle. |
| `compensation.preflight`, `proven` | New | — |
| `approval` | Present in history | `SignalReceived` on `tool_approval:{round}:{position}:{call_id}` with the `Approval` payload ([approval.rs:25-58](crates/autumn-harvest-agent/src/approval.rs)). The signal name is a ready-made `approval_id`, but it is **not passed to the tool**. |
| `approval.approver` | Derivable when sent through the management API | The `workflow.signal` audit row `actor` ([models.rs:1561](crates/autumn-harvest/src/models.rs)). Not available for in-process signals. |
| `waiver` | New | — |
| `prev_hash`, `record_hash` | Not on history. Keyed chain exists for audit export | [audit_chain.rs](crates/autumn-harvest/src/audit_chain.rs). |

WriteOutcome:
| Ledger field | Harvest status | Where / how |
|---|---|---|
| `attempted_at` | Present | `ActivityStarted` time. Repeated on crash re-claim ([activity_start.rs:652-656](crates/autumn-harvest/src/worker/activity_start.rs)). |
| `completed_at` | Present | `ActivityCompleted` / `ActivityFailed` / `ActivityTimedOut` time. |
| `status: executed / failed` | Present | `ActivityCompleted` + `ToolOutcome.is_error`, or `ActivityFailed`. |
| `status: unknown` | **New** | Inference: a `start_to_close` timeout with `fixed(1)` yields `ActivityTimedOut` and no retry. `call_tool` then returns `Err`, which `?` propagates out of the loop ([workflow.rs:2425, 2704](crates/autumn-harvest-agent/src/workflow.rs)). A worker crash instead re-runs the call silently. Neither records "landed or not unknown". |
| `effects_observed`, `blast_radius_actual` | New | Would be a tool-returned field on `ToolOutcome` (optional, `skip_serializing_if`, so old histories decode). |
| `compensation_run`, `residue[]` | New | Could follow the `saga_compensated:{seq}` marker pattern, or use new event variants. |
| `irreversible[]` | New | — |
| `reconciliation.{due_by, result}` | New, with two templates | (a) the outbox request→resolution family with a pending projection ([external_outbox.rs:1-60](crates/autumn-harvest/src/external_outbox.rs)); (b) `ActivityAwaitingExternal` + deadline extension ([event.rs:472-518](crates/autumn-harvest/src/event.rs)). |
| `reviewer` | Derivable | Same as `approval.approver`. |

**Invariants.**
- *"The enforcement point authors the record, never the agent."* Already true. The worker writes history, the model only proposes `ToolCall`s, and the activity re-checks the decision ([harness.rs:1600-1655](crates/autumn-harvest-agent/src/harness.rs), per map §1).
- *"Intent is immutable."* Already true: the `harvest_events_append_only_trg` guard. Two caveats. Erasure can tombstone the args of a terminal run. Codec rotation re-encrypts them without changing plaintext ([CLAUDE.md](CLAUDE.md)). A ledger intent that must outlive erasure keeps a digest, not args.
- *"Outcome is mutated only by reconciliation."* Incompatible with `harvest_events`. Model it as appended resolution events plus an optional projection table. The entity-state and outbox-pending projections are the precedent, and neither is an append-only exception.
- *"Single writer, chain is not theatre."* Partly true. The agent cannot append. DB writers can still DELETE, and the guard "is not a security boundary". So tamper evidence belongs in the keyed export chain, not in per-event hashes.
- *Delegation for compensations.* A compensation activity would run with the same `principal` as the write. Harvest has no notion of "a different grant for the undo".

### Gaps
- `ActivityTimedOut` handling for `agent_tool_call` was inferred from `fixed(1)` and the `?` propagation. The engine's timeout→workflow-error path and the final run state (failed vs. model-visible error) were not traced end to end.
- Whether an orphan re-claim increments the `attempt` that `ActivityFailed` reports was not traced. A comment in `queue/claimed_task.rs:383` suggests that reclaim "keeps `attempt`".
- Model snapshot/version metadata in provider responses (`model/`, `anthropic/`, `openai/`) was not checked.

## Q4. What should harvest adopt in a first version, and what should it defer?

### Takeaway
Adopt a small, engine-native ledger. It should be (1) a reversibility class on tools that defaults to the most conservative value, (2) a first-class `unknown` tool outcome with a readback deadline, (3) the approval id and attempt number passed to the tool, (4) an optional tool-returned effects/residue/irreversible record and a compensation handle on `ToolOutcome`, (5) a waiver requirement for irreversible calls, and (6) an opt-in export of per-call ledger records through the existing audit-export and keyed-chain machinery, shaped to OCSF `ai_operation`. Defer hash-per-record chaining, content-hash idempotency keys, per-call class disagreement, blast radius and budgets, OAuth delegation chains, and canary-`proven`.

### Cited Findings
- The default-distrust precedent: `fn effect(&self) -> ToolEffect { ToolEffect::Write }`, "a tool gets less trust only when it says so". — [tool.rs:152-156](crates/autumn-harvest-agent/src/tool.rs)
- An additive optional field is how harvest evolves recorded types. `ToolOutcome.workspace` and `authorization` are `#[serde(default, skip_serializing_if = "Option::is_none")]`. — [types.rs:971-990](crates/autumn-harvest-agent/src/types.rs)
- Saga markers show a no-migration way to record compensation in history. — [saga.rs:74-93](crates/autumn-harvest/src/saga.rs)
- The audit export and keyed chain already give an at-least-once SIEM stream with gap detection and tamper evidence. — [audit_export/mod.rs:1-30](crates/autumn-harvest/src/audit_export/mod.rs); [audit_chain.rs:1-58](crates/autumn-harvest/src/audit_chain.rs)
- The OCSF 1.10 `ai_operation` profile, with `ai_agent`, `ai_model`, `ai_capability` and `delegation`. — [OCSF ai_operation](https://schema.ocsf.io/1.10.0/profiles/ai_operation)
- The pivot concept and the "gateway refuses a compensable action without a named compensation" rule. — [Trida AI](https://dev.to/tridaai/make-agent-actions-reversible-b28)

### Inferences
**Adopt in v1 (engine-sized).**
1. A `Reversibility` class on `Tool`, separate from `ToolEffect` so that flow labels do not churn (map §1). Its values are `clean`, `residue` and `irreversible`, and it defaults to `irreversible`. Tool-author declared. An operator override in policy is the "assigned" class. Record both on the decision. A mismatch is a startup lint, not a per-call counter.
2. Pass `approval_id` (the signal name) and `attempt` / claim epoch into `ToolCallRequest` and `ToolContext`. A tool can then key downstream writes on the approval, as PR #146 does, and tell a crash re-run from a first run. Keep the slot key as the primary idempotency key.
3. A first-class `unknown` outcome. On `ActivityTimedOut`, or on a re-claim of an `irreversible`/`residue` tool, record an "outcome unknown" event. Schedule an optional tool-provided `reconcile(key)` readback with a deadline, modelled on the outbox request→resolution family and its pending projection. Do not silently re-run an irreversible tool on re-claim. This is the largest real safety gain.
4. `ToolOutcome` optional fields: `effects` (typed, per-effect, each with `reversible: bool`), `residue[]` (typed kinds), `irreversible[]`, and a `compensation` handle. Compensation runs as a new idempotent activity keyed by the forward call's key. It is recorded with saga-style markers or new event variants, never by rewriting the forward outcome.
5. Waiver: an `irreversible` call in an unattended run is refused unless the task carries a named waiver (who, which tool, which effects). This extends the existing `ask_before_acting` and approval gate. No `no_undo_needed` flag.
6. An opt-in ledger export: emit one record per tool-call resolution into the audit-export stream, chained by the existing keyed HMAC. Carry digests and ids, not payloads, so erasure does not leave a second PII store. Shape it to an OCSF class with the `ai_operation` profile.

**Defer.**
- Per-record `prev_hash` in history: the guard and export chain already cover it.
- Content-hash idempotency keys: they merge legitimate repeats. A loop-guard-style duplicate detector is the right tool if wanted.
- Per-call `class_disagreement`: the model does not declare a class.
- `blast_radius`, per-intent `budget`, `args_ref` vault URIs: product features for a gateway.
- OAuth identity-chaining `delegation_chain` and a separate compensation grant: revisit once the draft is an RFC and the app credential layer models grants.
- `proven` via production canaries: keep a `proven_at` + `canary_id` slot for apps that run canaries. The engine should not schedule them.
- The coverage/BREACH queries: build them as reports over exported records once fields 1-5 exist.

**Design decisions v1 must still make.** Pivot semantics: whether compensable writes before an irreversible call remain undoable after it. The trigger for an undo in an agent run: a reviewer, cancellation, or a probe/fork end. What an older worker does with a new `Reversibility` wire value (strict serde, roll forward only; map §1).

### Gaps
- No harvest issue number for a write ledger or reversibility class was found. Design records would go in `docs/design/DESIGN-<issue>.md` per `docs/design/README.md`.
- The cost of an `unknown` readback (third-party read access, rate limits) cannot be estimated from the repo.
