## Agent: `Tool::reconcile`, `Reconciled` and the `ToolContext` attempt and approval (issue #3014)

Part of epic #2972, phase 2 ("the unknown outcome"). Record sections 5.1
and 5.2 of `docs/design/DESIGN-2972-2-unknown-outcome.md`, with the
signature that #3011 decided.

- `Tool::reconciles()` is new. It defaults to `idempotent()`.
- `Tool::reconcile(input, capture: Option<&Classified>, ctx)` is new. It
  returns `Result<Reconciled, AgentError>`. The default checks
  `idempotent()` (hub M2). An idempotent tool runs the call again under the
  same key: `Ok` maps to `Reconciled::landed`, and `Err` passes through.
  Any other tool gets `Unknowable`. The default never gives `NotLanded`.
- `Reconciled { Landed, NotLanded, Unknowable }` is new, at
  `reversibility::Reconciled` and the crate root. The enum and each variant
  are `#[non_exhaustive]`. It has no serde and is not a wire type. Build it
  with `landed`, `not_landed` and `unknowable`. Its doc states the
  `NotLanded` contract of hub M4: a strongly consistent lookup by the key
  found nothing, and the reconcile applied a fence.
- `reversibility::Classified` and `reversibility::UndoToken` are new
  opaque, `#[non_exhaustive]` structs. Code outside the crate cannot build
  one, so `capture` and `Landed.undo` stay `None` until phase 3 fills them.
- `ToolContext.attempt: u32` and `ToolContext.approval: Option<String>`
  are new. `ToolContext::new` sets 1 and `None`. The harness does not set
  them yet. Later phase 2 tickets wire `earlier_starts` and the approval
  signal into them.

App tools keep building with no change, because each new method has a
default. A `ToolContext` full struct literal breaks. A literal that ends in
`..ToolContext::new(..)` keeps working.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id.
Nothing calls `reconcile` yet, and no recorded byte changes.

Upgrade guide: `docs/upgrading/agent-unknown-outcome.md`, section 2.

Tests: `tool.rs` `default_reconcile_is_unknowable_for_a_tool_that_is_not_idempotent`,
`an_idempotent_fn_tool_reconciles_to_landed_under_the_same_key`,
`the_default_reconcile_passes_an_error_through_and_never_says_not_landed`,
`a_tool_may_reconcile_without_being_idempotent` and
`a_new_context_is_the_first_attempt_with_no_approval`;
`reversibility/reconcile.rs` the compile-time `Send + Sync + Unpin`
assertion and `the_constructors_build_each_variant`; doctests that code
outside the crate cannot build `Classified`, `UndoToken` or a
`Reconciled` variant literal.
