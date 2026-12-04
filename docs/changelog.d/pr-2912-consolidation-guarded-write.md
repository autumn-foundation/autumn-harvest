## Agent: consolidation writes check the live row, and a braced reply parses (issue #2912)

Found and first fixed by @sorcerai in #2800. This entry redoes that fix on
the current tree.

- **Race.** `write_facts` checked each edit on a snapshot, then wrote in a
  separate call. Another run could taint the target between the two, and
  the remove then took the taint out of the block. A memory reset could
  land after the episode generation check, and the pass then wrote facts
  into the cleared memory.
- **Fix.** `MemoryStore` has two new methods with working defaults.
  `generation` returns the reset generation of a scope, and each `clear`
  moves it on. `apply_guarded` runs a `WriteGuard` inside the atomic write.
  `InMemoryMemoryStore` runs it under its lock. `DbMemoryStore` runs it in
  the compare-and-swap closure, so each attempt checks the row that it
  swaps against. A stored key returns its stored result and skips the
  guard, so a retry stays idempotent. The pass reads the memory generation
  with its facts, and the write stops as `reset` when a clear moved it on.
- **Custom stores.** The default `generation` returns `None`. The default
  `apply_guarded` checks a fresh read and then calls `apply_labelled`. It
  never fails for a missing method, so a custom store, such as the test
  stores in `tests/episodes.rs`, `examples/autoresearch` and downstream
  stores, keeps working. It closes the race only when it overrides the
  method.
- **Stored form.** The memory row of the durable stores holds a
  `generation` field after its first clear. A row from before it reads as
  generation 0. The erase tombstone is now `{"generation":1}`, not `{}`. It
  still holds no entry text. No migration, no `WorkflowEvent` variant.
  `ConsolidateRead` and `FactWrite` gain `memory_generation`, a serde
  default, so a recorded read from before it replays with no memory
  generation check.
- **Reply parse.** `parse_reply` tried the text from the first `{` to the
  last `}`. A brace in the prose broke it. It now decodes one JSON value
  from each `{` in turn and takes the first that holds a reply.
- **Scope.** A replace keeps its target's labels and still has no label
  check (ADR 0020). That policy is unchanged.
- **Tests.** `a_remove_raced_by_a_taint_is_dropped_and_keeps_the_taint`,
  `a_reset_after_the_generation_check_resurrects_no_fact`, three parse
  regressions and the proptest `a_reply_parses_inside_any_braced_prose`
  failed before the fix. Store tests cover the guard, the generation, a
  stored key and the trait defaults on a custom store.
