# autumn-harvest-wasm

The wasmtime sandbox of autumn-harvest. It runs an untrusted WebAssembly
guest under fixed bounds, with no database and no workflow engine.

- The linker starts empty. A guest gets only the host functions that the
  caller grants.
- Each run has CPU fuel, a memory ceiling, a table ceiling and a mandatory
  wall-clock ceiling. A cancellation token stops a guest within one tick.
- A guest reaches the host through one import, `harvest::host_call`. The
  host grants each capability by name and journals each call, so a retry
  replays the journal and does not repeat a side effect.
- Verus proves the bounds (`formal/verus/src/wasm_sandbox.rs`).

```rust
use autumn_harvest_wasm::{
    HostCallGrants, HostCallJournal, WasmEngine, WasmLimits, invoke_journaled,
};

let engine = WasmEngine::new();
let bytes: Vec<u8> = std::fs::read("guest.wasm")?;
let module = engine.get_or_compile(&WasmEngine::compute_hash(&bytes), &bytes)?;
let grants = HostCallGrants::new().grant("clock", |_call| Ok(serde_json::json!(0)));
let run = invoke_journaled(
    &engine,
    &module,
    &serde_json::json!({ "n": 1 }),
    &grants,
    &WasmLimits::default(),
    None,
    HostCallJournal::default(),
    None,
);
println!("{:?}", run.result);
```

The guest ABI, the limits and the host call are documented on the crate
root. ADR 0024 records why the sandbox is its own crate.

License: MIT OR Apache-2.0.
