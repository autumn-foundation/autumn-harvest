## Agent: document phase 0 of write reversibility (issue #2993)

Part of epic #2972, phase 0 ("agree the types"). This change closes phase
0. It adds docs and a docs guard only.

- **Guide.** [Section 29 of the agent guide](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972)
  shows an app author the new `Tool` methods, the `FnTool` setters and the
  startup lint codes. It links the built-in declaration table of the
  [phase 0 record](../design/DESIGN-2972-0-types.md) and does not copy it.
  Its Rust fence compiles under the guide doctest harness.
- **ADR.** [ADR 0023](../adr/0023-write-reversibility.md) now names its
  tracking issue, records that phase 0 has landed and links the guide
  section. It stays `Proposed`.
- **Records.** [The hub](../design/DESIGN-2972.md) links the guide section
  and marks phase 0 as landed. The phase 0 record names the three test
  cases of its section 9 that land in phase 1: `emit(c, vocab)` (#2999),
  the counter folds (#2998) and the waiver rows of the lint (#3001).
- **Guard.** `crates/autumn-harvest-agent/tests/reversibility_docs.rs`
  checks that the ADR and its index row, the hub, each phase record, the
  guide section and this entry exist and link each other. It resolves each
  cross link and its heading anchor. It also checks that the section names
  each method of record section 5.2 and each code of `Finding::code`, and
  that it copies no record table. The `doc-snippets` CI job runs it, also
  on a docs-only change.

Phase 0 as a whole changes no runtime behaviour. No new `WorkflowEvent`
variant, no new writer of `harvest_events` and no patch id. No migration.
A run with no opt-in records the same bytes as before.
