//! The wasmtime sandbox of autumn-harvest (issue #3087).
//!
//! This crate runs an untrusted WebAssembly guest under fixed bounds. It has
//! no database and no workflow engine, so any host can embed it. The
//! `wasm-activities` feature of `autumn-harvest` builds on it, and so can an
//! application that runs customer code.
//!
//! # Sandbox model
//!
//! - The linker starts empty. A guest gets a host function only when the
//!   caller grants it in [`WasmCapabilities`] or [`HostCallGrants`]. An
//!   ungranted import fails at instantiation as
//!   [`WasmFailureKind::SandboxDenied`].
//! - No host function reaches the filesystem or the network. A host that
//!   wants a guest to reach a resource grants a named host call, and its
//!   handler decides each request.
//! - Each invocation gets a fresh store with CPU fuel, a memory ceiling, a
//!   table ceiling and a mandatory wall-clock ceiling. A cancellation token
//!   stops a guest within one epoch tick.
//! - The engine turns off each post-MVP proposal that the ABI does not use.
//!
//! # Guest ABI
//!
//! A guest exports `memory`, `alloc(len: i32) -> i32` and
//! `run(in_ptr: i32, in_len: i32) -> i64`. The input and the output are JSON.
//! `run` returns `(out_ptr << 32) | out_len`. See [`invoke`] for the details
//! and [`host_call`] for the `harvest::host_call` import.
//!
//! # Example
//!
//! ```rust,no_run
//! use autumn_harvest_wasm::{
//!     HostCallGrants, HostCallJournal, WasmEngine, WasmLimits, invoke_journaled,
//! };
//!
//! let engine = WasmEngine::new();
//! let bytes: Vec<u8> = std::fs::read("guest.wasm")?;
//! let module = engine.get_or_compile(&WasmEngine::compute_hash(&bytes), &bytes)?;
//! let grants = HostCallGrants::new().grant("clock", |_call| Ok(serde_json::json!(0)));
//! let run = invoke_journaled(
//!     &engine,
//!     &module,
//!     &serde_json::json!({ "n": 1 }),
//!     &grants,
//!     &WasmLimits::default(),
//!     None,
//!     HostCallJournal::default(),
//!     None,
//! );
//! println!("{:?}", run.result);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # Proofs
//!
//! The bounds that each invocation relies on are pure functions in
//! [`kernel`]. `formal/verus/src/wasm_sandbox.rs` proves them.

pub mod failure;
pub mod host_call;
pub mod invoke;
pub mod kernel;

pub use failure::{
    ERROR_TYPE_HOST_CALL_FAILED, ERROR_TYPE_RESOURCE_EXHAUSTED, ERROR_TYPE_SANDBOX_DENIED,
    ERROR_TYPE_WASM_JOURNAL_DIVERGENCE, ERROR_TYPE_WASM_OUTPUT_TOO_LARGE, ERROR_TYPE_WASM_TRAP,
    WasmFailure, WasmFailureKind,
};
pub use host_call::{
    HOST_CALL_BYTES_CEILING, HOST_CALL_BYTES_FLOOR, HOST_CALL_DENIED, HOST_CALL_FUNCTION,
    HOST_CALL_INVALID, HOST_CALL_LIMIT, HOST_CALL_MODULE, HOST_CALLS_CEILING, HostCall,
    HostCallEntry, HostCallError, HostCallGrants, HostCallHandler, HostCallJournal, HostCallLimits,
    HostCallOutcome, JOURNAL_BYTES_CEILING, JournaledRun, MAX_HOST_CALL_BYTES,
    MAX_HOST_CALL_NAME_BYTES, MAX_HOST_CALLS, MAX_JOURNAL_BYTES, invoke_journaled,
    invoke_journaled_with_limits,
};
pub use invoke::{
    DEFAULT_FUEL, DEFAULT_MAX_WALL_CLOCK, DEFAULT_MEMORY_BYTES, EPOCH_TICK_INTERVAL, ModuleError,
    WASM_MAX_INSTANCES, WASM_MAX_MEMORIES, WASM_MAX_OUTPUT_BYTES, WASM_MAX_STACK_BYTES,
    WASM_MAX_TABLE_ELEMENTS, WASM_MAX_TABLES, WASM_MODULE_CACHE_CAP, WasmCapabilities, WasmEngine,
    WasmLimits, deadline_ticks, invoke_wasm, invoke_wasm_cancellable, invoke_wasm_guest_bytes,
};
pub use tokio_util::sync::CancellationToken;
pub use wasmtime;
