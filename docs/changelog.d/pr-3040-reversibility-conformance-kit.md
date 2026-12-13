## Agent: add the conformance kit of the remote fences (issue #3040)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 9 of
`docs/design/DESIGN-2972-3-compensation.md`.

**Declared fence.** `Tool::fence` declares the remote fence of a tool. The
default is `Fence::None`. The capture activity accepts a claimed fence only
when it equals the declared one. A claim of another fence records no fence,
so a `Clean` capture records `Residue`.

**The kit.** `reversibility::conformance` proves that the target of a tool
enforces its fence atomically. A tool gives a `FenceCase` with
`Tool::fence_case`. The case builds a fresh tool over a `FenceTarget`,
which another writer can change during each call. `conformance::check`
runs five scenarios through the capture, effect and compensate paths of
the harness:

- a forward after a concurrent write fails and writes nothing (R24);
- a concurrent write inside the forward makes it fail, and it writes
  nothing;
- an undo after a concurrent write gives `Conflict` and keeps the bytes of
  the other writer (R25);
- a concurrent write inside the undo makes it give `Conflict`;
- after a `Restored` undo, the same forward fails (V18).

A fixture that skips the atomic check fails one scenario, and the error
names it. `conformance::check_each` runs the kit for each tool of a list
that declares a remote fence.

**Startup lint.** The lint adds `Finding::NoFenceCase` (code
`no_fence_case`, a warning) for a tool that declares a remote fence and
gives no case. Startup never fails.

**Upgrade.** `Tool` gains two methods with defaults, so no app tool breaks.
A tool whose capture claims `VersionCas` or `KeyedCreate` must now declare
it with `Tool::fence`, or the capture records no fence. `Finding` gains a
variant, so an exhaustive match of it must add `NoFenceCase`.

**Determinism.** No patch, `WorkflowEvent` variant, migration or SQL is new.
A run that does not opt in records the same bytes.
