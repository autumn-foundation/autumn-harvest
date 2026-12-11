# User-supplied input: "The agent write ledger — v0 schema"

Provenance: pasted by the user from a separate agentic product-research session.
The user says: "input, not gospel". None of its citations were checked in this
research. Treat each external claim as unverified until a note in this folder
confirms it (see ledger_verification_and_mapping.md if present).

---

The agent write ledger — v0 schema
A per-write record that makes residue auditable. Designed to be a superset of the CC7.2
tool-call log, so it can be emitted alongside an existing audit trail rather than replacing it.

The governing rule: the enforcement point authors the record, never the agent. A registry at
the agent's trust level is a form. (Kong: "a registry without a gateway provides discovery but not
runtime governance.")

## Why two records, not one
A single record cannot express the only interesting question, which is what did we know before the
write happened. So:

- WriteIntent — immutable, written and hash-chained before execution. Contains the
  declared compensation path and the nonce the write must carry.
- WriteOutcome — written after, and mutated only by the reconciliation loop. Contains what
  landed, what was undone, and what could not be.

Splitting them is what stops an agent from retro-fitting an undo narrative: the intent exists before
there is any consequence to explain, and it is chained.

## WriteIntent
```json
{
  "intent_id": "01J...",
  "nonce": "b64:...",
  "recorded_at": "2026-12-07T19:40:02.113Z",
  "actor": {
    "agent_id": "toolsmith/reconciler",
    "agent_version": "git:9f2ac1e",
    "model_id": "<model id>",
    "model_version": "2026-11-14",
    "on_whose_behalf": "human:<principal>"
  },
  "delegation_chain": [
    {"grant_id": "aauth:01J...", "delegator": "human:<principal>", "delegatee": "svc:orchestrator", "scope": "tool:ledger:write", "expires_at": "..."},
    {"grant_id": "aauth:01K...", "delegator": "svc:orchestrator", "delegatee": "toolsmith/reconciler", "scope": "tool:ledger:write", "expires_at": "..."}
  ],
  "tool": {"mcp_server": "ledger-prod", "name": "post_adjustment", "version": "1.4.0"},
  "args_digest": "sha256:...",
  "args_ref": "vault://ledger/01J.../args",
  "idem_key": "sha256(grant_id|approval_id|tool|args_digest)",
  "idem_key_source": "gateway_derived",
  "write_class": "destructive",
  "declared_class": "mutate",
  "class_disagreement": true,
  "blast_radius_predicted": {"unit": "rows", "value": 1},
  "budget": {"cap_currency": "USD", "cap": 0, "scope": "per_intent"},
  "compensation": {
    "kind": "compensating_call",
    "ref": "ledger-prod::reverse_adjustment",
    "preflight": "passed",
    "preflight_at": "2026-12-07T19:40:01.902Z",
    "proven": false
  },
  "approval": {"kind": "human", "approver": "human:<principal>", "approval_id": "appr:01J...", "approved_at": "..."},
  "waiver": null,
  "prev_hash": "sha256:...",
  "record_hash": "sha256:..."
}
```

## WriteOutcome
```json
{
  "intent_id": "01J...",
  "nonce": "b64:...",
  "attempted_at": "...",
  "completed_at": "...",
  "status": "executed",
  "effects_observed": [
    {"kind": "row_mutated", "ref": "ledger:acct/8841", "reversible": true},
    {"kind": "notification_sent", "ref": "email:msg/77310", "reversible": false}
  ],
  "blast_radius_actual": {"unit": "rows", "value": 1},
  "compensation_run": {
    "kind": "compensating_call",
    "invoked_at": "...",
    "result": "partial",
    "residue": [
      {"kind": "correction_notice_required", "ref": "email:msg/77311"},
      {"kind": "settlement_lag", "value": 3, "unit": "business_days"}
    ]
  },
  "irreversible": [{"kind": "notification_sent", "ref": "email:msg/77310"}],
  "reconciliation": {
    "due_by": "2026-12-07T19:55:00Z",
    "reconciled_at": "...",
    "method": "readback",
    "result": "residual"
  },
  "reviewer": {"who": "human:<principal>", "at": "..."},
  "prev_hash": "sha256:...",
  "record_hash": "sha256:..."
}
```

## The four fields that do the work
- `status: "unknown"` — a first-class outcome, not an error. Timeout, dropped connection, and
  half-applied transaction all land here. You cannot know whether compensation is needed or would
  double-apply, so unknown forces a reconciliation readback with a deadline (`due_by`). Most systems
  model this as a failure and lose the write.
- `idem_key_source: gateway_derived` — the key is a hash of grant + approval + tool + args, minted
  by the enforcement point. An agent-supplied key is a licence to double-spend by varying it.
  Claimed source: fkadusei/agent-identity-platform PR #146 fixed a path where "a repeated resume of
  an approved refund could issue a second one" by threading idempotency_key=<verified approval id>
  and noting "an allowed call has no stable key."
- `class_disagreement` — the agent declares, policy assigns, and a disagreement is recorded rather
  than resolved silently. A disagreement counter is the cheapest detector of an agent that has
  learned to under-declare. (Claimed UI convention: read = grey/no prompt, mutate = blue/ask once
  per session, destructive = red/ask every time — Setproduct, 21 Sep 2026.)
- `compensation.proven` vs `preflight: passed` — preflight proves the mechanism exists and is
  callable. It cannot prove the unwind works. Only a canary — executing a real compensation against
  a real write and reading back — sets `proven: true`.

## Residue taxonomy
Typed, never free text. Claimed to follow the three-bucket split from Trida AI's "Make Agent
Actions Reversible" (1 Nov 2026): freely compensable / "compensable at a cost … it leaves a residue"
/ past the pivot.

| kind | Meaning | Counts toward |
|---|---|---|
| settlement_lag | money moved but settles later | coverage, cost |
| fee | compensation itself cost something | cost |
| correction_notice_required | a second message must explain the first | coverage |
| partial_restore | checkpoint older than the write | coverage |
| stale_cache | derived state not rebuilt | coverage |
| downstream_notification | a third party was already told | irreversibility |
| spend_not_recoverable | budget consumed, not refunded | cost |

`irreversible[]` is a separate list from `residue[]`. Residue is cost, irreversibility is failure.
An email sent has no residue — it has an irreversibility, and its only correct handling is a waiver.

## The warrantable claim
"In period P, of N writes in class destructive, 0 executed without either (a) a compensation path
attested by preflight, or (b) a signed waiver naming the irreversible effects accepted. Of the N, M
reconciled to settled and K carry recorded residue totalling $X."

Coverage query per (tool, write_class) over a window:
```
intents              = count(intent)
attested             = count(intent where compensation.preflight = "passed")
proven               = count(intent where compensation.proven = true)
waived               = count(intent where waiver != null)
BREACH               = count(outcome.status = "executed" and intent.compensation = null and intent.waiver = null)
unknown_unreconciled = count(outcome.status = "unknown" and outcome.reconciliation.result = null and now() > outcome.reconciliation.due_by)
residual_cost        = sum(outcome.compensation_run.residue where kind in cost_kinds)
coverage             = attested / (attested + waived)
```

## Auditor verification without trusting the agent
Sample 20 random destructive intents. For each: (1) re-run the preflight probe — does the
checkpoint still exist, is the compensating endpoint still callable under the grant? (2) confirm the
record_hash chain is unbroken (gateway was sole writer). (3) read back target state and check
residue[] is complete. "A policy pack cannot be sampled; a probe can."

## Honest limits (as stated)
- unknown is expensive: every one needs a readback probe, which needs read access to a third-party system.
- Every irreversible write needs a human. Refuse absent a waiver. Do not ship a `no_undo_needed` flag.
- proven requires canaries: real compensations in production against synthetic writes.
- Tamper evidence assumes a single writer. If the agent can append, the chain is theatre.
- Chained delegation: a compensation may need a different grant than the write.
  draft-ietf-oauth-identity-chaining-17 (claimed 19 Jul 2026, WG-adopted, not yet an RFC).

## Open questions (as stated)
- Residue per-effect or per-intent?
- Does write_class belong on the intent, or is it computed from (tool, args) at enforcement time
  with no agent input? (Removing declared_class loses the "tattletale".)
- Align field names with OCSF; OCSF AI/agent objects unverified.
- Is compensation.proven a boolean or a timestamp plus a canary id?
