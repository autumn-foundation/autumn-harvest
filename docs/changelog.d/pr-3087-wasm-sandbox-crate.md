## The wasmtime sandbox is its own crate (issue #3087)

The new `autumn-harvest-wasm` crate holds the sandbox of WASM activities:
the engine, the epoch ticker, the module cache, `WasmCapabilities`,
`WasmLimits`, the guest ABI and the journaled `harvest::host_call`. It has
no database and no engine type, so a host such as San Mateo can run a
guest without the engine. `WasmFailure` carries the error-type names and
retry classes of `ActivityFailure`.

The `wasm-activities` feature now depends on the crate. Its public API keeps
its names: `WasmModuleStore` wraps the crate engine and adds the trust
policy, and each invoke function maps the failure. No `WorkflowEvent`
variant and no migration.

The bounds of a run are pure kernels in `kernel.rs`, and
`formal/verus/src/wasm_sandbox.rs` proves them: the deadline ticks, the
guest budget, the guest range, the output check before the parse, the
output unpack, the host-call admission and the replay of a revoked grant.
ADR 0024 records the split.
