# ADR 0024: The wasmtime sandbox is its own crate

## Status

Accepted.

## Context

- The `wasm-activities` feature (issue #965) runs an untrusted guest in a
  wasmtime sandbox. The journaled host call (issue #2014) lets the guest
  reach the host through one named, granted import.
- The sandbox lived in the engine crate, behind a feature that needs `db`.
  A host that only wants to run a guest had to compile Postgres, Diesel
  and the whole engine.
- San Mateo wants to run customer functions as WASM guests. Each function
  gets the proxy and the record store as host calls and never sees a
  token. Its vision page says "WASM functions without a second sandbox".
- A second sandbox would repeat every bound that issue #965 found the hard
  way: the wall-clock check against a real clock, the capped `env_get`
  key, the output cap before the parse, the proposals that escape the
  store limiter.

## Decision

1. **A new crate, `autumn-harvest-wasm`, holds the sandbox.** It has the
   engine and its epoch ticker, the module cache, `WasmCapabilities`,
   `WasmLimits`, the guest ABI, the invoke functions and the journaled
   host call. It has no database and no workflow type, and it starts no
   async runtime.
2. **The crate has its own failure type.** `WasmFailure` has a
   `WasmFailureKind` with the stable error-type name and the retry class.
   The names equal the `ActivityFailure` names of the engine, so a
   recorded failure reads the same as before. A module load error is a
   `ModuleError`.
3. **The engine adapts the crate.** `wasm-activities` depends on the
   crate. `WasmModuleStore` wraps the crate engine and adds the publisher
   trust policy. Each invoke function and `invoke_journaled` map a
   `WasmFailure` onto the `ActivityFailure` of the same name. The public
   API of the engine keeps its names and its signatures.
4. **The bounds are proved.** The crate moves each bound into a pure
   kernel: the deadline ticks, the guest budget, the guest range, the
   output check, the output unpack, the host-call admission and the replay
   step. `formal/verus/src/wasm_sandbox.rs` proves them, and the mirror
   guard keeps each copy equal to its source.
5. **Host calls are the only extension point.** The crate does not expose
   its linker. An embedder that wants to give the guest a resource grants
   a named host call. So each new capability is a handler with a name in
   the journal, never a raw import.
6. **The crate keeps the wasmtime features of the engine.** The engine
   turns off each post-MVP proposal with a `Config` setter. A setter
   exists only when its wasmtime feature is on. A feature left out could
   still arrive through feature unification, and the engine could then not
   refuse its proposal. So the crate enables `gc` (with `gc-null`),
   `threads`, `component-model` and `stack-switching`, and refuses each at
   run time.

## Consequences

- San Mateo, and any other host, can run a guest with a dependency on one
  small crate. Its graph holds wasmtime, but no Postgres and no Diesel.
- The unit tests of the sandbox moved with the code. The engine keeps
  tests of the adapter: the failure map, the module load error, a run and
  a denial.
- A change to a sandbox bound now changes the crate, its kernel, the
  Verus copy and the engine adapter in one PR.
- The crate shares the workspace version, so it ships with each engine
  release.
