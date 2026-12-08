## Refactor: one start concurrency resolver (issue #2969)

`HandlerRegistry::start_concurrency(workflow_name, input)` returns the
concurrency key, limit and `on_conflict` of a new run. The limit comes from
`concurrency_policy`, so an operator override wins (issue #2407). A type
with no policy gets no key, no limit and `Defer`.

Seven start paths resolved this triple by hand: the scheduler tick, the
buffered drain, the API start, the API and UI trigger-now, and the signal
and update with-start routes. Each now calls the method. The copies were
edited together in `f138c3b0` and `bfab79a2`, and one path missed the fix
in `ea6c173c` (fixed in PR #2977).

Behavior is unchanged. The public API gains one method. No migration. Test:
`a_start_resolves_its_concurrency_triple` in `worker/registry.rs`.
