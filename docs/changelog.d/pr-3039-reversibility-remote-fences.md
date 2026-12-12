## Agent: fence remote targets with `VersionCas` and `KeyedCreate` (issue #3039)

Part of epic #2972, phase 3 ("compensation"). Record sections 4, 5.4, 7
and 8 of `docs/design/DESIGN-2972-3-compensation.md`.

**The fence branch (O16).** The kernel adds `fence_step`, `fence_guard`
and `fence_status`. A compensation reads the target and branches:

- at the post-call version, it restores or deletes, guarded by
  `If-Match post_version`, and reports `Restored`;
- at the pre-call state, it makes a fencing write guarded by that state,
  and reports `Fenced`. For `VersionCas` that is a no-op write with
  `If-Match v0`. For `KeyedCreate` it is a tombstone at the key name with
  `If-Absent`;
- elsewhere, it writes nothing and reports `Conflict`.

A guard that fails between the read and the write also gives
`Conflict`. So a restore never overwrites a concurrent write (R25). A
`KeyedCreate` delete keeps the name reserved, so a late create fails.

**Tool helper.** `reversibility::plan_fence(token, before, current)`
returns a `FencePlan` with the step, the guard and `status(landed)`. It
returns `None` for a token with no remote fence.

**Remote targets are `Clean` only with a fence.** `kernel::remote_fence`
holds only for `VersionCas` and `KeyedCreate`. `kernel::fenced_class`
caps a `Clean` class at `Residue` without one. The capture activity
applies it before it records the capture. A fence counts only with its
predicate on the forward: `If-Match` for `VersionCas`, and `If-Absent` at
a name that holds the forward key for `KeyedCreate`. Each other claim
records `Fence::None`. The `Fence` doc lists the non-fences: a key dedupe
with no pre-emption, a content-hash `ETag`, a delete by id, a harness-side
tombstone and any MCP server claim.

**Verus (V18).** `formal/verus/src/agent_reversibility.rs` proves that the
branch restores or deletes only at the post-call version and bumps only
at `v0`. A write between the read and the write never gets overwritten.
In every branch the write counter ends above `v0`, so a late forward
never lands. `fenced_class` never raises a class.

**Determinism.** The capture runs only in a run that passed the
`agent_reversibility_compensation` patch. A run that does not opt in
records the same bytes. No `WorkflowEvent` variant, no migration and no
SQL are new.
