//! Journaled, capability-gated host calls for WASM activities (issue #2014).
//!
//! This module is an R&D prototype. It lets sandboxed code, such as code that
//! an LLM wrote, reach the host through one import. The host journals each
//! call. A re-run replays the journal and does not repeat a side effect.
//!
//! # Guest ABI
//!
//! The guest imports `harvest::host_call(name_ptr, name_len, req_ptr, req_len)
//! -> i64`. The name is UTF-8. The request is JSON.
//!
//! - A non-negative result packs the response location, as `run` does:
//!   `(ptr << 32) | len`. The host places the response through the guest
//!   `alloc` export. The response is `{"ok": value}` or `{"err": message}`.
//! - [`HOST_CALL_DENIED`]: the embedder did not grant the name.
//! - [`HOST_CALL_INVALID`]: a bad pointer, name or request. The host journals
//!   nothing.
//! - [`HOST_CALL_LIMIT`]: the run reached [`MAX_HOST_CALLS`] or
//!   [`MAX_JOURNAL_BYTES`].
//!
//! # Grants
//!
//! [`HostCallGrants`] maps a capability name to a host handler. With no grant
//! and no prior journal, the import is not linked, so the guest fails at
//! instantiation. A journaled run links no ambient `env::` import. A clock or
//! a random source is a named grant, so the journal records it.
//!
//! # Journal
//!
//! Each call appends one [`HostCallEntry`]: a sequence number, the name, the
//! request and the outcome. The request and the response are raw JSON text,
//! so a persisted journal replays byte for byte. [`invoke_journaled`] takes
//! the journal of an earlier attempt. It replays those entries in order and
//! then runs live. A mismatch is a non-retryable divergence. The caller
//! persists the returned journal, also after a failure.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use wasmtime::{Caller, Extern, Linker, Module};

use crate::failure::WasmFailure;
use crate::invoke::{HostState, WasmCapabilities, WasmEngine, WasmLimits, invoke_contained};
use crate::kernel;

/// Import module name of the host call.
pub const HOST_CALL_MODULE: &str = "harvest";

/// Import function name of the host call.
pub const HOST_CALL_FUNCTION: &str = "host_call";

/// Largest request, response or error message, in JSON bytes, of one call.
pub const MAX_HOST_CALL_BYTES: usize = 64 * 1024;

/// Longest capability name, in bytes.
pub const MAX_HOST_CALL_NAME_BYTES: usize = 128;

/// Most host calls that one run can make, replayed calls included.
pub const MAX_HOST_CALLS: u32 = 256;

/// Largest journal, in bytes of its JSON form.
///
/// It bounds the host memory that a journal holds, and the size that the
/// caller persists. The count includes escapes and entry framing.
pub const MAX_JOURNAL_BYTES: usize = 1024 * 1024;

/// An upper bound on the JSON framing of one entry: its keys, its `seq`, its
/// outcome tag and a separating comma.
const ENTRY_FRAMING_BYTES: usize = 96;

/// An upper bound on the JSON framing of the journal object itself.
const JOURNAL_FRAMING_BYTES: usize = 16;

/// The largest `max_call_bytes` of a [`HostCallLimits`]: 4 MiB.
pub const HOST_CALL_BYTES_CEILING: usize = 4 * 1024 * 1024;

/// The largest `max_journal_bytes` of a [`HostCallLimits`]: 256 MiB.
pub const JOURNAL_BYTES_CEILING: usize = 256 * 1024 * 1024;

/// The smallest `max_call_bytes` of a [`HostCallLimits`].
///
/// A smaller bound cannot hold the diagnostic of an oversized response. A
/// journal entry would then exceed its own bound, and replay would refuse it.
pub const HOST_CALL_BYTES_FLOOR: usize = 64;

/// The largest `max_calls` of a [`HostCallLimits`].
pub const HOST_CALLS_CEILING: u32 = 65_536;

/// The host-call budgets of one run.
///
/// The default is [`MAX_HOST_CALLS`], [`MAX_HOST_CALL_BYTES`] and
/// [`MAX_JOURNAL_BYTES`]. A host that never persists the journal, and that
/// passes larger responses, can raise them up to the ceilings above. The
/// constructor refuses a value over a ceiling, so every budget stays
/// inside the range that the kernel proof covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostCallLimits {
    calls: u32,
    call_bytes: usize,
    journal_bytes: usize,
}

impl HostCallLimits {
    /// Budgets of `max_calls` calls, `max_call_bytes` per request or
    /// response, and `max_journal_bytes` in all. `None` when a value is 0 or
    /// over its ceiling, or when `max_call_bytes` is under
    /// [`HOST_CALL_BYTES_FLOOR`].
    #[must_use]
    pub const fn new(
        max_calls: u32,
        max_call_bytes: usize,
        max_journal_bytes: usize,
    ) -> Option<Self> {
        if max_calls == 0
            || max_calls > HOST_CALLS_CEILING
            || max_call_bytes < HOST_CALL_BYTES_FLOOR
            || max_call_bytes > HOST_CALL_BYTES_CEILING
            || max_journal_bytes == 0
            || max_journal_bytes > JOURNAL_BYTES_CEILING
        {
            return None;
        }
        Some(Self {
            calls: max_calls,
            call_bytes: max_call_bytes,
            journal_bytes: max_journal_bytes,
        })
    }

    /// Most host calls of one run, replayed calls included.
    #[must_use]
    pub const fn max_calls(&self) -> u32 {
        self.calls
    }

    /// Largest request, response or error message of one call, in JSON
    /// bytes.
    #[must_use]
    pub const fn max_call_bytes(&self) -> usize {
        self.call_bytes
    }

    /// Largest journal, in bytes of its JSON form.
    #[must_use]
    pub const fn max_journal_bytes(&self) -> usize {
        self.journal_bytes
    }
}

impl Default for HostCallLimits {
    fn default() -> Self {
        Self {
            calls: MAX_HOST_CALLS,
            call_bytes: MAX_HOST_CALL_BYTES,
            journal_bytes: MAX_JOURNAL_BYTES,
        }
    }
}

/// In-band result: the embedder did not grant this capability.
pub const HOST_CALL_DENIED: i64 = -1;

/// In-band result: the call has a bad pointer, name or request.
pub const HOST_CALL_INVALID: i64 = -2;

/// In-band result: the run reached its call budget or its journal budget.
pub const HOST_CALL_LIMIT: i64 = -3;

/// One host call, as a handler sees it.
#[derive(Debug)]
pub struct HostCall<'a> {
    /// Position of the call in the journal.
    ///
    /// A re-run after a lost entry can send another request at the same
    /// position. An idempotency key therefore needs the request too.
    pub seq: u32,
    /// The capability name.
    pub name: &'a str,
    /// The decoded request.
    pub request: &'a Value,
}

/// A handler failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostCallError {
    /// A final answer. The host journals it and gives it to the guest.
    Fatal(String),
    /// A temporary failure. The host journals nothing and fails the attempt
    /// as retryable.
    Transient(String),
}

/// The handler type of one granted capability.
pub type HostCallHandler = Arc<dyn Fn(&HostCall<'_>) -> Result<Value, HostCallError> + Send + Sync>;

/// The capabilities that one journaled run may call.
///
/// The default is deny-all. With no grant, the host does not link the import.
#[derive(Clone, Default)]
pub struct HostCallGrants {
    handlers: BTreeMap<String, HostCallHandler>,
}

impl std::fmt::Debug for HostCallGrants {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.handlers.keys()).finish()
    }
}

impl HostCallGrants {
    /// An empty, deny-all grant set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Grant `name` and route its calls to `handler`.
    #[must_use]
    pub fn grant<F>(mut self, name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(&HostCall<'_>) -> Result<Value, HostCallError> + Send + Sync + 'static,
    {
        self.handlers.insert(name.into(), Arc::new(handler));
        self
    }

    /// Whether `name` is granted.
    #[must_use]
    pub fn is_granted(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
    }

    /// Whether no capability is granted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }

    fn handler(&self, name: &str) -> Option<HostCallHandler> {
        self.handlers.get(name).cloned()
    }
}

/// The recorded outcome of one host call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HostCallOutcome {
    /// The handler returned this response.
    Ok {
        /// The response as raw JSON text.
        response: String,
    },
    /// The handler returned a fatal error, or the response was too large.
    Err {
        /// The error message.
        message: String,
    },
    /// The capability was not granted. No handler ran.
    Denied,
}

/// One journal entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostCallEntry {
    /// Position of the call in the run.
    pub seq: u32,
    /// The capability name.
    pub name: String,
    /// The request as the guest sent it, in raw JSON text.
    pub request: String,
    /// The outcome.
    pub outcome: HostCallOutcome,
}

impl HostCallEntry {
    /// The bytes that this entry counts against [`MAX_JOURNAL_BYTES`].
    ///
    /// It is an upper bound on the length of the entry in JSON. Each string
    /// counts with its escapes, so a control character cannot grow the
    /// persisted journal past the budget.
    #[must_use]
    pub fn byte_size(&self) -> usize {
        let outcome = match &self.outcome {
            HostCallOutcome::Ok { response } => escaped_len(response),
            HostCallOutcome::Err { message } => escaped_len(message),
            HostCallOutcome::Denied => 0,
        };
        ENTRY_FRAMING_BYTES + escaped_len(&self.name) + escaped_len(&self.request) + outcome
    }
}

/// The ordered host-call journal of one activity.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostCallJournal {
    /// Entries in call order.
    pub entries: Vec<HostCallEntry>,
}

impl HostCallJournal {
    /// The bytes that this journal counts against [`MAX_JOURNAL_BYTES`].
    ///
    /// It is an upper bound on the length of the journal in JSON.
    #[must_use]
    pub fn byte_size(&self) -> usize {
        JOURNAL_FRAMING_BYTES
            + self
                .entries
                .iter()
                .map(HostCallEntry::byte_size)
                .sum::<usize>()
    }
}

/// The result of one journaled run.
#[derive(Debug)]
#[must_use = "persist the journal, also after a failure"]
pub struct JournaledRun {
    /// The guest output or the typed failure.
    pub result: Result<Value, WasmFailure>,
    /// The earlier entries plus each new live entry. Persist it also after a
    /// failure, so the next attempt resumes from it.
    pub journal: HostCallJournal,
    /// Calls served from the earlier journal.
    pub replayed: usize,
    /// Calls that ran a handler or were denied live.
    pub live: usize,
}

/// Run a WASM activity with journaled host calls.
///
/// The run links only `harvest::host_call`, and only when `grants` is not
/// empty. It first replays `prior` in order, then runs live. The fuel, memory
/// and wall-clock bounds of [`crate::invoke`] apply unchanged.
///
/// The returned journal holds `prior` plus each new live entry. A divergence
/// leaves it equal to `prior`.
#[allow(clippy::too_many_arguments)]
pub fn invoke_journaled(
    store: &WasmEngine,
    module: &Module,
    input: &Value,
    grants: &HostCallGrants,
    limits: &WasmLimits,
    deadline: Option<Duration>,
    prior: HostCallJournal,
    cancel: Option<&CancellationToken>,
) -> JournaledRun {
    invoke_journaled_with_limits(
        store,
        module,
        input,
        grants,
        limits,
        HostCallLimits::default(),
        deadline,
        prior,
        cancel,
    )
}

/// [`invoke_journaled`] with explicit host-call budgets.
///
/// A host that does not persist the journal can raise the budgets, for
/// example to pass a large provider response. See [`HostCallLimits`].
#[allow(clippy::too_many_arguments)]
pub fn invoke_journaled_with_limits(
    store: &WasmEngine,
    module: &Module,
    input: &Value,
    grants: &HostCallGrants,
    limits: &WasmLimits,
    calls: HostCallLimits,
    deadline: Option<Duration>,
    prior: HostCallJournal,
    cancel: Option<&CancellationToken>,
) -> JournaledRun {
    if let Some(defect) = journal_defect(&prior, calls) {
        return JournaledRun {
            result: Err(WasmFailure::wasm_journal_divergence(defect)),
            journal: prior,
            replayed: 0,
            live: 0,
        };
    }
    let prior_len = prior.entries.len();
    let session = Arc::new(Mutex::new(Session {
        bytes: prior.byte_size(),
        entries: prior.entries,
        limits: calls,
        ..Session::default()
    }));
    // A prior journal keeps the import, so the replay checks still run. A
    // revoked grant is then a divergence, and a recorded denial replays.
    let link = |linker: &mut Linker<HostState>| -> Result<(), WasmFailure> {
        if grants.is_empty() && prior_len == 0 {
            return Ok(());
        }
        let session = Arc::clone(&session);
        let grants = grants.clone();
        let cancel = cancel.cloned();
        linker
            .func_wrap(
                HOST_CALL_MODULE,
                HOST_CALL_FUNCTION,
                move |mut caller: Caller<'_, HostState>,
                      name_ptr: i32,
                      name_len: i32,
                      req_ptr: i32,
                      req_len: i32|
                      -> wasmtime::Result<i64> {
                    host_call(
                        &mut caller,
                        &session,
                        &grants,
                        cancel.as_ref(),
                        [name_ptr, name_len, req_ptr, req_len],
                    )
                },
            )
            .map(|_| ())
            .map_err(|e| WasmFailure::wasm_trap(format!("failed to link harvest::host_call: {e}")))
    };
    let result = invoke_contained(
        store,
        module,
        input,
        &WasmCapabilities::default(),
        limits,
        deadline,
        None,
        cancel,
        Some(&link),
    );

    let session = std::mem::take(&mut *lock(&session));
    let result = match (result, session.abort) {
        (_, Some(abort)) => Err(abort),
        (Ok(_), None) if session.cursor < prior_len => {
            Err(WasmFailure::wasm_journal_divergence(format!(
                "the guest finished after {} of {prior_len} journaled host calls",
                session.cursor
            )))
        }
        (result, None) => result,
    };
    JournaledRun {
        result,
        journal: HostCallJournal {
            entries: session.entries,
        },
        replayed: session.replayed,
        live: session.live,
    }
}

/// A defect of an earlier journal, or `None`.
///
/// A live run can write only a journal that passes this check. A replay keys
/// on the position, so a gap in `seq` would serve a wrong entry. A recorded
/// value over its bound would bypass the bound of a live call.
fn journal_defect(journal: &HostCallJournal, calls: HostCallLimits) -> Option<String> {
    let max_calls = calls.calls;
    if journal.entries.len() > max_calls as usize {
        return Some(format!(
            "the journal holds {} entries, over the {max_calls}-call budget",
            journal.entries.len()
        ));
    }
    if let Some(defect) = journal
        .entries
        .iter()
        .enumerate()
        .find_map(|(index, entry)| entry_defect(index, entry, calls.call_bytes))
    {
        return Some(defect);
    }
    let bytes = journal.byte_size();
    let max_bytes = calls.journal_bytes;
    (bytes > max_bytes)
        .then(|| format!("the journal holds {bytes} bytes, over the {max_bytes}-byte budget"))
}

/// A defect of one recorded entry at `index`, or `None`.
fn entry_defect(index: usize, entry: &HostCallEntry, max_call_bytes: usize) -> Option<String> {
    if usize::try_from(entry.seq).ok() != Some(index) {
        return Some(format!("journal entry {index} has seq {}", entry.seq));
    }
    let outcome_ok = match &entry.outcome {
        HostCallOutcome::Ok { response } => {
            response.len() <= max_call_bytes && is_json(response.as_bytes())
        }
        // Escapes only add bytes, so the raw length rejects a long message
        // before any scan.
        HostCallOutcome::Err { message } => {
            message.len() <= max_call_bytes && escaped_len(message) <= max_call_bytes
        }
        HostCallOutcome::Denied => true,
    };
    let fits = entry.name.len() <= MAX_HOST_CALL_NAME_BYTES
        && entry.request.len() <= max_call_bytes
        && is_json(entry.request.as_bytes())
        && outcome_ok;
    (!fits).then(|| format!("journal entry {index} breaks a size bound or is not JSON"))
}

/// Whether `bytes` hold one JSON value. No value tree is built.
fn is_json(bytes: &[u8]) -> bool {
    serde_json::from_slice::<IgnoredAny>(bytes).is_ok()
}

/// The length of `text` as a JSON string, quotes and escapes included.
///
/// It follows the escapes of `serde_json` and allocates nothing. A recorded
/// string can be large, and an escaped copy can be six times larger.
fn escaped_len(text: &str) -> usize {
    let escapes: usize = text
        .bytes()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 1,
            0x00..=0x1f => 5,
            _ => 0,
        })
        .sum();
    text.len() + escapes + 2
}

/// The journal state of one run.
#[derive(Default)]
struct Session {
    /// The earlier entries, then each live entry.
    entries: Vec<HostCallEntry>,
    /// The sum of [`HostCallEntry::byte_size`] over `entries`.
    bytes: usize,
    /// The index of the next call.
    cursor: usize,
    replayed: usize,
    live: usize,
    /// The failure that a host call stopped the run with.
    abort: Option<WasmFailure>,
    /// The budgets of the run.
    limits: HostCallLimits,
}

/// The next step of a call, as the session sees it.
enum Next {
    /// A recorded outcome, or a divergence.
    Replay(Result<HostCallOutcome, WasmFailure>),
    /// No recorded entry is left. Run the call live with this `seq`.
    Live(u32),
}

impl Session {
    /// Whether a call with these lengths stays within the run budgets.
    ///
    /// A live call reserves room for its largest entry, so the journal never
    /// passes [`MAX_JOURNAL_BYTES`]. Escaping can grow a name six times. It
    /// can grow JSON text, such as a request or a response, at most two
    /// times. A message is already bounded in its escaped form.
    fn admits(&self, name_len: usize, req_len: usize) -> bool {
        let wide = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        kernel::host_call_fits(
            wide(self.cursor),
            wide(self.entries.len()),
            wide(self.bytes),
            wide(name_len),
            wide(req_len),
            kernel::CallBudget {
                calls: u64::from(self.limits.calls),
                call_bytes: wide(self.limits.call_bytes),
                journal_bytes: wide(self.limits.journal_bytes),
            },
        )
    }

    /// Decide the next step of a call to `name` with `request`.
    fn next(&mut self, name: &str, request: &str, grants: &HostCallGrants) -> Next {
        let Ok(seq) = u32::try_from(self.cursor) else {
            return Next::Replay(Err(WasmFailure::wasm_journal_divergence(
                "the host-call cursor exceeds u32",
            )));
        };
        let Some(entry) = self.entries.get(self.cursor) else {
            return Next::Live(seq);
        };
        let same_call = entry.name == name && entry.request == request;
        let recorded_denied = entry.outcome == HostCallOutcome::Denied;
        // A revoked grant must not keep serving recorded data to the guest.
        if kernel::replay_step(same_call, recorded_denied, grants.is_granted(name))
            == kernel::ReplayStep::Diverge
        {
            let defect = if same_call {
                format!("host call {seq} replays '{name}', which is no longer granted")
            } else {
                format!(
                    "host call {seq} is '{name}', but the journal holds '{}' or another request",
                    entry.name
                )
            };
            return Next::Replay(Err(WasmFailure::wasm_journal_divergence(defect)));
        }
        let outcome = entry.outcome.clone();
        self.cursor += 1;
        self.replayed += 1;
        Next::Replay(Ok(outcome))
    }

    /// Append a live entry.
    fn record(&mut self, entry: HostCallEntry) {
        self.bytes += entry.byte_size();
        self.entries.push(entry);
        self.cursor += 1;
        self.live += 1;
    }
}

/// Lock the session. A poisoned lock still holds valid data, because each
/// update is one push and a few increments.
fn lock(session: &Mutex<Session>) -> MutexGuard<'_, Session> {
    session.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The body of `harvest::host_call`.
fn host_call(
    caller: &mut Caller<'_, HostState>,
    session: &Mutex<Session>,
    grants: &HostCallGrants,
    cancel: Option<&CancellationToken>,
    args: [i32; 4],
) -> wasmtime::Result<i64> {
    let [name_ptr, name_len, req_ptr, req_len] = args;
    let (Ok(name_len), Ok(req_len)) = (usize::try_from(name_len), usize::try_from(req_len)) else {
        return Ok(HOST_CALL_INVALID);
    };
    let max_call_bytes = lock(session).limits.call_bytes;
    if name_len > MAX_HOST_CALL_NAME_BYTES || req_len > max_call_bytes {
        return Ok(HOST_CALL_INVALID);
    }
    // Check the budgets before any parse, so a call over a budget costs the
    // host no work.
    if !lock(session).admits(name_len, req_len) {
        return Ok(HOST_CALL_LIMIT);
    }
    let Some((name, request)) = read_call(caller, name_ptr, name_len, req_ptr, req_len) else {
        return Ok(HOST_CALL_INVALID);
    };
    let outcome = match next_outcome(session, grants, cancel, name, request, max_call_bytes) {
        Ok(outcome) => outcome,
        Err(abort) => {
            lock(session).abort = Some(abort);
            return Err(wasmtime::Error::msg(
                "a journaled host call stopped the run",
            ));
        }
    };
    let envelope = match outcome {
        HostCallOutcome::Denied => return Ok(HOST_CALL_DENIED),
        HostCallOutcome::Ok { response } => format!("{{\"ok\":{response}}}"),
        HostCallOutcome::Err { message } => serde_json::json!({ "err": message }).to_string(),
    };
    write_response(caller, envelope.as_bytes())
}

/// Read the name and the raw request text of one call.
///
/// The caller checks each length first, so a guest cannot make the host scan
/// a large slice. The request is checked as JSON without a value tree. `None`
/// means a bad call.
fn read_call(
    caller: &mut Caller<'_, HostState>,
    name_ptr: i32,
    name_len: usize,
    req_ptr: i32,
    req_len: usize,
) -> Option<(String, String)> {
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        return None;
    };
    let data = memory.data(&*caller);
    let name = std::str::from_utf8(guest_slice(data, name_ptr, name_len)?).ok()?;
    let request = std::str::from_utf8(guest_slice(data, req_ptr, req_len)?).ok()?;
    is_json(request.as_bytes()).then(|| (name.to_owned(), request.to_owned()))
}

/// A bounds-checked slice of guest memory.
fn guest_slice(data: &[u8], ptr: i32, len: usize) -> Option<&[u8]> {
    let wide = |n: usize| u64::try_from(n).ok();
    let (start, end) =
        kernel::guest_range(u64::try_from(ptr).ok()?, wide(len)?, wide(data.len())?)?;
    data.get(usize::try_from(start).ok()?..usize::try_from(end).ok()?)
}

/// Replay the next entry, or run the call live and journal it.
///
/// `Err` stops the run.
fn next_outcome(
    session: &Mutex<Session>,
    grants: &HostCallGrants,
    cancel: Option<&CancellationToken>,
    name: String,
    request: String,
    cap: usize,
) -> Result<HostCallOutcome, WasmFailure> {
    let next = lock(session).next(&name, &request, grants);
    let seq = match next {
        Next::Replay(outcome) => return outcome,
        Next::Live(seq) => seq,
    };

    // The lock is free here, so a handler panic cannot poison it.
    let outcome = match grants.handler(&name) {
        None => HostCallOutcome::Denied,
        Some(handler) => {
            if cancel.is_some_and(CancellationToken::is_cancelled) {
                return Err(WasmFailure::resource_exhausted(
                    "wasm activity cancelled before completion",
                ));
            }
            match serde_json::from_str::<Value>(&request) {
                Err(e) => HostCallOutcome::Err {
                    message: bounded_message(format!("host call request is not JSON: {e}"), cap),
                },
                Ok(decoded) => {
                    let call = HostCall {
                        seq,
                        name: &name,
                        request: &decoded,
                    };
                    match handler(&call) {
                        Ok(response) => bounded_response(&response, cap),
                        Err(HostCallError::Fatal(message)) => HostCallOutcome::Err {
                            message: bounded_message(message, cap),
                        },
                        Err(HostCallError::Transient(message)) => {
                            return Err(WasmFailure::host_call_failed(format!(
                                "host call '{name}' failed: {}",
                                bounded_message(message, cap)
                            )));
                        }
                    }
                }
            }
        }
    };

    // Journal the call before the response reaches the guest. A later trap
    // then still leaves the side effect in the journal.
    lock(session).record(HostCallEntry {
        seq,
        name,
        request,
        outcome: outcome.clone(),
    });
    Ok(outcome)
}

/// Keep a response within `cap` bytes, or turn it into an error.
///
/// The encoder writes into a capped buffer and stops at the bound. A large
/// response is never held whole as text.
fn bounded_response<T: Serialize + ?Sized>(response: &T, cap: usize) -> HostCallOutcome {
    let mut out = CappedWriter {
        buf: Vec::new(),
        cap,
    };
    let text = serde_json::to_writer(&mut out, response)
        .ok()
        .and_then(|()| String::from_utf8(out.buf).ok());
    text.map_or_else(
        || HostCallOutcome::Err {
            message: bounded_message(
                format!("host call response exceeds the {cap}-byte limit"),
                cap,
            ),
        },
        |response| HostCallOutcome::Ok { response },
    )
}

/// A buffer that refuses a write past `cap` bytes.
struct CappedWriter {
    buf: Vec<u8>,
    cap: usize,
}

impl std::io::Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buf.len() + bytes.len() > self.cap {
            return Err(std::io::Error::other("over the host-call byte bound"));
        }
        self.buf.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Cut a message on a character boundary until its JSON form fits `cap`
/// bytes. Escapes count, so control characters cannot expand it past the
/// bound. The loop stops at the empty message, so it ends for every `cap`.
fn bounded_message(mut message: String, cap: usize) -> String {
    while !message.is_empty() && escaped_len(&message) > cap {
        let mut end = message.len().min(cap) / 2;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    message
}

/// Place `bytes` in guest memory through the guest `alloc` export.
///
/// Returns the packed `(ptr << 32) | len`. A bad `alloc` traps the guest.
fn write_response(caller: &mut Caller<'_, HostState>, bytes: &[u8]) -> wasmtime::Result<i64> {
    let len = u32::try_from(bytes.len())
        .ok()
        .and_then(|len| i32::try_from(len).ok())
        .ok_or_else(|| wasmtime::Error::msg("host call response exceeds the wasm abi"))?;
    let Some(Extern::Func(alloc)) = caller.get_export("alloc") else {
        return Err(wasmtime::Error::msg("wasm module does not export 'alloc'"));
    };
    let alloc = alloc.typed::<i32, i32>(&*caller)?;
    let ptr = alloc.call(&mut *caller, len)?;
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        return Err(wasmtime::Error::msg("wasm module does not export 'memory'"));
    };
    let start = usize::try_from(ptr)
        .map_err(|_| wasmtime::Error::msg("alloc returned a negative pointer"))?;
    memory
        .write(&mut *caller, start, bytes)
        .map_err(|_| wasmtime::Error::msg("alloc returned an out-of-bounds pointer"))?;
    let packed = (u64::from(ptr.cast_unsigned()) << 32) | u64::from(len.cast_unsigned());
    Ok(packed.cast_signed())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::failure::{
        ERROR_TYPE_HOST_CALL_FAILED, ERROR_TYPE_RESOURCE_EXHAUSTED, ERROR_TYPE_SANDBOX_DENIED,
        ERROR_TYPE_WASM_JOURNAL_DIVERGENCE, ERROR_TYPE_WASM_TRAP,
    };
    use crate::invoke::DEFAULT_FUEL;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::time::Instant;

    /// Run until the guest gets a negative code.
    const UNTIL_CODE: u32 = u32::MAX;

    /// The shape of one test guest.
    struct Guest<'a> {
        name: &'a str,
        request: &'a str,
        calls: u32,
        /// WAT data for the name, when it is not plain text.
        name_data: Option<&'a str>,
        name_ptr: i32,
        name_len: Option<i64>,
        req_ptr: i32,
        req_len: Option<i64>,
        trap_after: bool,
        /// `alloc` returns a bad pointer after this many successful calls.
        alloc_fails_after: Option<u32>,
        extra_import: &'a str,
    }

    impl<'a> Guest<'a> {
        fn new(name: &'a str, request: &'a str, calls: u32) -> Self {
            Self {
                name,
                request,
                calls,
                name_data: None,
                name_ptr: 0,
                name_len: None,
                req_ptr: 1024,
                req_len: None,
                trap_after: false,
                alloc_fails_after: None,
                extra_import: "",
            }
        }

        /// The guest makes up to `calls` identical host calls. It returns
        /// the last response envelope, or `{"code":N}` for a negative code.
        fn wat(&self) -> String {
            let esc = |s: &str| s.replace('\\', "\\\\").replace('"', "\\\"");
            let name_data = self.name_data.map_or_else(|| esc(self.name), str::to_owned);
            let name_len = self
                .name_len
                .unwrap_or_else(|| i64::try_from(self.name.len()).unwrap());
            let req_len = self
                .req_len
                .unwrap_or_else(|| i64::try_from(self.request.len()).unwrap());
            let trap = if self.trap_after { "(unreachable)" } else { "" };
            let alloc_fails = self.alloc_fails_after.map_or_else(String::new, |n| {
                format!(
                    "(global.set $allocs (i32.add (global.get $allocs) (i32.const 1)))
                     (if (i32.gt_u (global.get $allocs) (i32.const {n}))
                       (then (return (i32.const 0x7fffffff))))"
                )
            });
            format!(
                r#"
                (module
                  (import "harvest" "host_call" (func $hc (param i32 i32 i32 i32) (result i64)))
                  {extra}
                  (memory (export "memory") 4)
                  (global $bump (mut i32) (i32.const 131072))
                  (global $allocs (mut i32) (i32.const 0))
                  (data (i32.const 0) "{name_data}")
                  (data (i32.const 256) "{{\"code\":-1}}")
                  (data (i32.const 296) "{{\"code\":-2}}")
                  (data (i32.const 336) "{{\"code\":-3}}")
                  (data (i32.const 1024) "{request}")
                  (func (export "alloc") (param $len i32) (result i32)
                    (local $ptr i32)
                    {alloc_fails}
                    (local.set $ptr (global.get $bump))
                    (global.set $bump (i32.add (global.get $bump) (local.get $len)))
                    (local.get $ptr))
                  (func (export "run") (param i32 i32) (result i64)
                    (local $r i64)
                    (local $i i32)
                    (block $done
                      (loop $next
                        (br_if $done (i32.ge_u (local.get $i) (i32.const {calls})))
                        (local.set $r (call $hc (i32.const {name_ptr}) (i32.const {name_len})
                                                (i32.const {req_ptr}) (i32.const {req_len})))
                        (br_if $done (i64.lt_s (local.get $r) (i64.const 0)))
                        (local.set $i (i32.add (local.get $i) (i32.const 1)))
                        (br $next)))
                    {trap}
                    (if (result i64) (i64.lt_s (local.get $r) (i64.const 0))
                      (then
                        (i64.or
                          (i64.shl
                            (i64.add (i64.const 256)
                              (i64.mul (i64.sub (i64.const -1) (local.get $r)) (i64.const 40)))
                            (i64.const 32))
                          (i64.const 11)))
                      (else (local.get $r)))))
                "#,
                extra = self.extra_import,
                request = esc(self.request),
                calls = self.calls,
                name_ptr = self.name_ptr,
                req_ptr = self.req_ptr,
            )
        }
    }

    fn compile(store: &WasmEngine, guest: &Guest<'_>) -> Arc<Module> {
        let bytes = wat::parse_str(guest.wat()).expect("wat must assemble");
        let hash = WasmEngine::compute_hash(&bytes);
        store
            .get_or_compile(&hash, &bytes)
            .expect("module must compile")
    }

    fn limits() -> WasmLimits {
        WasmLimits {
            fuel: DEFAULT_FUEL,
            max_wall_clock: Duration::from_secs(10),
            ..WasmLimits::default()
        }
    }

    fn run(guest: &Guest<'_>, grants: &HostCallGrants, prior: HostCallJournal) -> JournaledRun {
        let store = WasmEngine::new();
        let module = compile(&store, guest);
        invoke_journaled(
            &store,
            &module,
            &Value::Null,
            grants,
            &limits(),
            None,
            prior,
            None,
        )
    }

    /// Grant `text.upper` and count each handler run.
    fn upper_grant(runs: &Arc<AtomicU32>) -> HostCallGrants {
        let runs = Arc::clone(runs);
        HostCallGrants::new().grant("text.upper", move |call| {
            runs.fetch_add(1, Ordering::SeqCst);
            let text = call.request["text"].as_str().unwrap_or_default();
            Ok(json!({ "text": text.to_uppercase() }))
        })
    }

    /// Grant `counter.next`. Each successful run is one side effect. With
    /// `fail_third` set, the third call fails once as transient.
    fn counter_grant(effects: &Arc<AtomicU32>, fail_third: &Arc<AtomicBool>) -> HostCallGrants {
        let effects = Arc::clone(effects);
        let fail_third = Arc::clone(fail_third);
        HostCallGrants::new().grant("counter.next", move |_call| {
            let n = effects.load(Ordering::SeqCst) + 1;
            if n == 3 && fail_third.swap(false, Ordering::SeqCst) {
                return Err(HostCallError::Transient("counter is down".into()));
            }
            effects.store(n, Ordering::SeqCst);
            Ok(json!({ "n": n }))
        })
    }

    /// Assert a non-retryable divergence.
    fn assert_divergence(out: &JournaledRun) {
        let failure = out.result.as_ref().unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_WASM_JOURNAL_DIVERGENCE);
        assert!(failure.non_retryable());
    }

    /// Assert an in-band `HOST_CALL_INVALID` that ran no handler and
    /// journaled nothing.
    fn assert_invalid(guest: &Guest<'_>) {
        let runs = Arc::new(AtomicU32::new(0));
        let out = run(guest, &upper_grant(&runs), HostCallJournal::default());
        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_INVALID }));
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(out.journal.entries, []);
    }

    const UPPER_REQ: &str = r#"{"text":"hi"}"#;

    #[test]
    fn a_live_host_call_is_journaled() {
        let runs = Arc::new(AtomicU32::new(0));
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let out = run(&guest, &upper_grant(&runs), HostCallJournal::default());

        assert_eq!(out.result.unwrap(), json!({ "ok": { "text": "HI" } }));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!((out.replayed, out.live), (0, 1));
        assert_eq!(
            out.journal.entries,
            vec![HostCallEntry {
                seq: 0,
                name: "text.upper".into(),
                request: UPPER_REQ.into(),
                outcome: HostCallOutcome::Ok {
                    response: r#"{"text":"HI"}"#.into()
                },
            }]
        );
    }

    #[test]
    fn a_replay_serves_the_journal_without_running_the_handler() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let first = run(&guest, &grants, HostCallJournal::default());
        let second = run(&guest, &grants, first.journal.clone());

        assert_eq!(second.result.unwrap(), first.result.unwrap());
        assert_eq!(runs.load(Ordering::SeqCst), 1, "a replay ran the handler");
        assert_eq!((second.replayed, second.live), (1, 0));
        assert_eq!(second.journal, first.journal);
    }

    #[test]
    fn a_failed_attempt_resumes_from_its_journal_prefix() {
        let effects = Arc::new(AtomicU32::new(0));
        let fail_third = Arc::new(AtomicBool::new(true));
        let grants = counter_grant(&effects, &fail_third);
        let guest = Guest::new("counter.next", "{}", 3);

        let first = run(&guest, &grants, HostCallJournal::default());
        let failure = first.result.unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_HOST_CALL_FAILED);
        assert!(!failure.non_retryable());
        assert_eq!(first.journal.entries.len(), 2);

        let second = run(&guest, &grants, first.journal);
        assert_eq!(second.result.unwrap(), json!({ "ok": { "n": 3 } }));
        assert_eq!((second.replayed, second.live), (2, 1));
        assert_eq!(effects.load(Ordering::SeqCst), 3, "an effect ran twice");
        assert_eq!(second.journal.entries.len(), 3);
    }

    #[test]
    fn a_persisted_journal_replays_floats_byte_for_byte() {
        // This f64 does not survive a parse and print through `Value`.
        let request = r#"{"x":-1.1193133179981887e-17}"#;
        let grants = HostCallGrants::new().grant("num.echo", |call| Ok(call.request.clone()));
        let guest = Guest::new("num.echo", request, 1);
        let first = run(&guest, &grants, HostCallJournal::default());
        assert_eq!(first.journal.entries[0].request, request);

        // Persist the journal the way heartbeat details do, then reload it.
        let stored = serde_json::to_value(&first.journal).unwrap().to_string();
        let reloaded: HostCallJournal = serde_json::from_str(&stored).unwrap();
        let second = run(&guest, &grants, reloaded);
        assert_eq!(second.result.unwrap(), first.result.unwrap());
        assert_eq!(second.replayed, 1);
    }

    #[test]
    fn an_ungranted_host_call_is_denied_in_band_and_journaled() {
        let runs = Arc::new(AtomicU32::new(0));
        let guest = Guest::new("net.fetch", r#"{"url":"https://example.com"}"#, 1);
        let out = run(&guest, &upper_grant(&runs), HostCallJournal::default());

        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_DENIED }));
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(out.journal.entries.len(), 1);
        assert_eq!(out.journal.entries[0].name, "net.fetch");
        assert_eq!(out.journal.entries[0].outcome, HostCallOutcome::Denied);
    }

    #[test]
    fn a_replayed_denial_stays_denied_after_a_new_grant() {
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let denied = run(
            &guest,
            &HostCallGrants::new().grant("other", |_call| Ok(json!(null))),
            HostCallJournal::default(),
        );
        let runs = Arc::new(AtomicU32::new(0));
        let out = run(&guest, &upper_grant(&runs), denied.journal);

        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_DENIED }));
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(out.replayed, 1);
    }

    #[test]
    fn no_grant_means_the_host_call_import_is_not_linked() {
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let out = run(&guest, &HostCallGrants::new(), HostCallJournal::default());

        let failure = out.result.unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_SANDBOX_DENIED);
        assert!(failure.non_retryable());
        assert_eq!(out.journal.entries, []);
    }

    #[test]
    fn a_divergent_request_on_replay_is_non_retryable() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let mut journal = run(&guest, &grants, HostCallJournal::default()).journal;
        journal.entries[0].request = r#"{"text":"bye"}"#.into();

        let out = run(&guest, &grants, journal.clone());
        assert_divergence(&out);
        assert_eq!(
            runs.load(Ordering::SeqCst),
            1,
            "a divergent replay ran live"
        );
        assert_eq!(out.journal, journal, "a divergence changed the journal");
    }

    #[test]
    fn a_divergent_name_on_replay_is_non_retryable() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs).grant("text.lower", |_call| Ok(json!(null)));
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let mut journal = run(&guest, &grants, HostCallJournal::default()).journal;
        journal.entries[0].name = "text.lower".into();

        let out = run(&guest, &grants, journal);
        assert_divergence(&out);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_revoked_grant_is_a_divergence_on_replay() {
        let runs = Arc::new(AtomicU32::new(0));
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let journal = run(&guest, &upper_grant(&runs), HostCallJournal::default()).journal;

        let revoked = HostCallGrants::new().grant("other", |_call| Ok(json!(null)));
        let out = run(&guest, &revoked, journal);
        assert_divergence(&out);
        assert_eq!(out.replayed, 0);
    }

    #[test]
    fn revoking_every_grant_is_a_divergence_on_replay() {
        let runs = Arc::new(AtomicU32::new(0));
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let journal = run(&guest, &upper_grant(&runs), HostCallJournal::default()).journal;

        let out = run(&guest, &HostCallGrants::new(), journal);
        assert_divergence(&out);
        assert_eq!(out.replayed, 0);
    }

    /// A recorded denial needs no grant, so it replays with none.
    #[test]
    fn a_recorded_denial_replays_with_no_grant() {
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let other = HostCallGrants::new().grant("other", |_call| Ok(json!(null)));
        let journal = run(&guest, &other, HostCallJournal::default()).journal;
        assert_eq!(journal.entries[0].outcome, HostCallOutcome::Denied);

        let out = run(&guest, &HostCallGrants::new(), journal);
        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_DENIED }));
        assert_eq!(out.replayed, 1);
    }

    #[test]
    fn an_unconsumed_journal_entry_is_a_divergence() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let mut journal = run(&guest, &grants, HostCallJournal::default()).journal;
        let mut extra = journal.entries[0].clone();
        extra.seq = 1;
        journal.entries.push(extra);

        assert_divergence(&run(&guest, &grants, journal));
    }

    #[test]
    fn a_failed_replay_with_entries_left_stays_retryable() {
        let effects = Arc::new(AtomicU32::new(0));
        let grants = counter_grant(&effects, &Arc::new(AtomicBool::new(false)));
        let journal = run(
            &Guest::new("counter.next", "{}", 2),
            &grants,
            HostCallJournal::default(),
        )
        .journal;
        let mut trapping = Guest::new("counter.next", "{}", 1);
        trapping.trap_after = true;

        let out = run(&trapping, &grants, journal.clone());
        let failure = out.result.unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_WASM_TRAP);
        assert!(!failure.non_retryable());
        assert_eq!(out.journal, journal);
    }

    #[test]
    fn a_malformed_journal_is_rejected_before_the_guest_runs() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let mut journal = run(&guest, &grants, HostCallJournal::default()).journal;
        journal.entries[0].seq = 5;

        let out = run(&guest, &grants, journal.clone());
        assert_divergence(&out);
        assert_eq!((out.replayed, out.live), (0, 0));
        assert_eq!(out.journal, journal);
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn an_oversized_recorded_outcome_is_a_malformed_journal() {
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let guest = Guest::new("text.upper", UPPER_REQ, 1);
        let mut journal = run(&guest, &grants, HostCallJournal::default()).journal;
        journal.entries[0].outcome = HostCallOutcome::Ok {
            response: format!("\"{}\"", "x".repeat(MAX_HOST_CALL_BYTES)),
        };

        let out = run(&guest, &grants, journal);
        assert_divergence(&out);
        assert_eq!(out.replayed, 0);
    }

    #[test]
    fn a_journal_over_the_call_budget_is_malformed() {
        let entry = |seq| HostCallEntry {
            seq,
            name: "counter.next".into(),
            request: "{}".into(),
            outcome: HostCallOutcome::Ok {
                response: "{}".into(),
            },
        };
        let full = HostCallJournal {
            entries: (0..MAX_HOST_CALLS).map(entry).collect(),
        };
        assert_eq!(journal_defect(&full, HostCallLimits::default()), None);

        let over = HostCallJournal {
            entries: (0..=MAX_HOST_CALLS).map(entry).collect(),
        };
        assert!(journal_defect(&over, HostCallLimits::default()).is_some());
    }

    /// The bound of each field holds before the journal total is counted.
    #[test]
    fn an_oversized_entry_fails_before_the_journal_total() {
        let journal = HostCallJournal {
            entries: vec![HostCallEntry {
                seq: 0,
                name: "text.upper".into(),
                request: "{}".into(),
                outcome: HostCallOutcome::Err {
                    message: "\u{1}".repeat(MAX_JOURNAL_BYTES),
                },
            }],
        };
        let defect = journal_defect(&journal, HostCallLimits::default())
            .expect("an oversized entry is a defect");
        assert!(defect.starts_with("journal entry 0"), "{defect}");
    }

    /// The encoder stops at the bound, so an oversized response is never
    /// held whole as text.
    #[test]
    fn an_oversized_response_stops_encoding_at_the_bound() {
        struct Endless(std::cell::Cell<usize>);
        impl Serialize for Endless {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeSeq;
                let mut seq = serializer.serialize_seq(None)?;
                for _ in 0..10_000 {
                    self.0.set(self.0.get() + 1);
                    seq.serialize_element(&"\u{1}".repeat(1024))?;
                }
                seq.end()
            }
        }

        let endless = Endless(std::cell::Cell::new(0));
        let outcome = bounded_response(&endless, MAX_HOST_CALL_BYTES);
        assert!(
            matches!(outcome, HostCallOutcome::Err { .. }),
            "{outcome:?}"
        );
        let per_item = escaped_len(&"\u{1}".repeat(1024));
        assert!(endless.0.get() <= MAX_HOST_CALL_BYTES / per_item + 2);

        let small = bounded_response(&serde_json::json!({ "ok": "\u{1}" }), MAX_HOST_CALL_BYTES);
        assert_eq!(
            small,
            HostCallOutcome::Ok {
                response: r#"{"ok":"\u0001"}"#.into()
            }
        );
    }

    #[test]
    fn escaped_len_matches_serde_json() {
        let mut samples: Vec<String> = (0u8..=0x7f).map(|b| char::from(b).to_string()).collect();
        samples.extend(
            [
                "",
                "plain",
                "a\"b\\c",
                "\u{7f}\u{80}é漢🦀",
                "\u{0}\u{1f}\n\t\r\u{8}\u{c}",
            ]
            .map(String::from),
        );
        samples.push(samples.concat());
        for text in &samples {
            let expected = serde_json::to_string(text).unwrap().len();
            assert_eq!(escaped_len(text), expected, "{text:?}");
        }
    }

    #[test]
    fn a_journaled_run_links_no_ambient_import() {
        for import in [
            r#"(import "env" "now_millis" (func $now (result i64)))"#,
            r#"(import "env" "random_u64" (func $rand (result i64)))"#,
            r#"(import "env" "env_get" (func $env (param i32 i32 i32 i32) (result i32)))"#,
        ] {
            let runs = Arc::new(AtomicU32::new(0));
            let mut guest = Guest::new("text.upper", UPPER_REQ, 1);
            guest.extra_import = import;
            let out = run(&guest, &upper_grant(&runs), HostCallJournal::default());
            assert_eq!(
                out.result.unwrap_err().error_type(),
                ERROR_TYPE_SANDBOX_DENIED,
                "{import}"
            );
        }
    }

    #[test]
    fn a_fatal_handler_error_is_journaled_and_replayed() {
        let runs = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&runs);
        let grants = HostCallGrants::new().grant("user.lookup", move |_call| {
            counted.fetch_add(1, Ordering::SeqCst);
            Err(HostCallError::Fatal("no such user".into()))
        });
        let guest = Guest::new("user.lookup", r#"{"id":7}"#, 1);

        let first = run(&guest, &grants, HostCallJournal::default());
        assert_eq!(first.result.unwrap(), json!({ "err": "no such user" }));
        assert_eq!(
            first.journal.entries[0].outcome,
            HostCallOutcome::Err {
                message: "no such user".into()
            }
        );

        let second = run(&guest, &grants, first.journal);
        assert_eq!(second.result.unwrap(), json!({ "err": "no such user" }));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_transient_handler_error_is_retryable_and_not_journaled() {
        let grants = HostCallGrants::new().grant("queue.push", |_call| {
            Err(HostCallError::Transient("broker unavailable".into()))
        });
        let guest = Guest::new("queue.push", "{}", 1);
        let out = run(&guest, &grants, HostCallJournal::default());

        let failure = out.result.unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_HOST_CALL_FAILED);
        assert!(!failure.non_retryable());
        assert!(failure.message.contains("broker unavailable"));
        assert_eq!(out.journal.entries, []);
    }

    #[test]
    fn an_oversized_request_is_rejected_before_the_handler() {
        // Valid JSON, one byte over the bound, so only the length check
        // rejects it.
        let pad = |len: usize| format!("{UPPER_REQ}{}", " ".repeat(len - UPPER_REQ.len()));
        let over = pad(MAX_HOST_CALL_BYTES + 1);
        assert_invalid(&Guest::new("text.upper", &over, 1));

        let runs = Arc::new(AtomicU32::new(0));
        let at = pad(MAX_HOST_CALL_BYTES);
        let out = run(
            &Guest::new("text.upper", &at, 1),
            &upper_grant(&runs),
            HostCallJournal::default(),
        );
        assert_eq!(out.result.unwrap(), json!({ "ok": { "text": "HI" } }));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn each_bad_call_is_invalid_and_not_journaled() {
        let long_name = "n".repeat(MAX_HOST_CALL_NAME_BYTES + 1);
        assert_invalid(&Guest::new(&long_name, UPPER_REQ, 1));

        let mut negative = Guest::new("text.upper", UPPER_REQ, 1);
        negative.req_len = Some(-1);
        assert_invalid(&negative);

        let mut out_of_bounds = Guest::new("text.upper", UPPER_REQ, 1);
        out_of_bounds.req_ptr = 4 * 65_536 - 4;
        assert_invalid(&out_of_bounds);

        let mut not_utf8 = Guest::new("text.upper", UPPER_REQ, 1);
        not_utf8.name_data = Some("\\ff\\fe");
        not_utf8.name_len = Some(2);
        assert_invalid(&not_utf8);

        assert_invalid(&Guest::new("text.upper", "{not json", 1));
    }

    #[test]
    fn an_oversized_response_is_journaled_as_an_error() {
        let grants = HostCallGrants::new().grant("blob.read", |_call| {
            Ok(Value::String("x".repeat(MAX_HOST_CALL_BYTES - 1)))
        });
        let guest = Guest::new("blob.read", "{}", 1);
        let out = run(&guest, &grants, HostCallJournal::default());

        let output = out.result.unwrap();
        assert!(output.get("err").is_some(), "got {output}");
        assert!(matches!(
            out.journal.entries[0].outcome,
            HostCallOutcome::Err { .. }
        ));
    }

    #[test]
    fn a_response_at_the_bound_is_served() {
        // Two quotes plus the body make exactly the bound.
        let grants = HostCallGrants::new().grant("blob.read", |_call| {
            Ok(Value::String("x".repeat(MAX_HOST_CALL_BYTES - 2)))
        });
        let out = run(
            &Guest::new("blob.read", "{}", 1),
            &grants,
            HostCallJournal::default(),
        );
        assert!(out.result.unwrap().get("ok").is_some());
    }

    #[test]
    fn an_error_message_is_bounded_after_json_escaping() {
        let grants = HostCallGrants::new().grant("noisy", |_call| {
            Err(HostCallError::Fatal("\u{1}é".repeat(MAX_HOST_CALL_BYTES)))
        });
        let out = run(
            &Guest::new("noisy", "{}", 1),
            &grants,
            HostCallJournal::default(),
        );
        let HostCallOutcome::Err { message } = &out.journal.entries[0].outcome else {
            panic!("expected an error outcome");
        };
        assert!(escaped_len(message) <= MAX_HOST_CALL_BYTES);
        assert_ne!(message, "");
        assert!(out.result.unwrap().get("err").is_some());
    }

    #[test]
    fn the_host_call_budget_bounds_the_journal() {
        let effects = Arc::new(AtomicU32::new(0));
        let grants = counter_grant(&effects, &Arc::new(AtomicBool::new(false)));
        let guest = Guest::new("counter.next", "{}", UNTIL_CODE);
        let out = run(&guest, &grants, HostCallJournal::default());

        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_LIMIT }));
        assert_eq!(out.journal.entries.len(), MAX_HOST_CALLS as usize);
        assert_eq!(effects.load(Ordering::SeqCst), MAX_HOST_CALLS);

        // A replay of the full journal hits the same budget and runs nothing.
        let replay = run(&guest, &grants, out.journal);
        assert_eq!(replay.result.unwrap(), json!({ "code": HOST_CALL_LIMIT }));
        assert_eq!(replay.replayed, MAX_HOST_CALLS as usize);
        assert_eq!(effects.load(Ordering::SeqCst), MAX_HOST_CALLS);
    }

    #[test]
    fn the_journal_byte_budget_bounds_host_memory() {
        // 60 KB of valid JSON per call, until the budget stops it.
        let big = format!("[{}0]", "0,".repeat(30_000));
        let grants = HostCallGrants::new().grant("noop", |_call| Ok(json!(null)));
        let out = run(
            &Guest::new("noop", &big, UNTIL_CODE),
            &grants,
            HostCallJournal::default(),
        );

        assert_eq!(out.result.unwrap(), json!({ "code": HOST_CALL_LIMIT }));
        assert!(out.journal.byte_size() <= MAX_JOURNAL_BYTES);
        let persisted = serde_json::to_string(&out.journal).unwrap().len();
        assert!(persisted <= MAX_JOURNAL_BYTES);
        assert!(out.journal.entries.len() < MAX_HOST_CALLS as usize);
        assert_eq!(
            journal_defect(&out.journal, HostCallLimits::default()),
            None
        );
    }

    #[test]
    fn a_panicking_handler_is_contained_as_a_wasm_trap() {
        let grants = HostCallGrants::new().grant("bad.handler", |_call| panic!("handler bug"));
        let guest = Guest::new("bad.handler", "{}", 1);
        let out = run(&guest, &grants, HostCallJournal::default());

        let failure = out.result.unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_WASM_TRAP);
        assert_eq!(out.journal.entries, []);
    }

    #[test]
    fn the_handler_receives_the_journal_sequence_number() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let grants = HostCallGrants::new().grant("seq.echo", move |call| {
            record.lock().unwrap().push(call.seq);
            Ok(json!(call.seq))
        });
        let guest = Guest::new("seq.echo", "{}", 3);

        let mut prior = run(&guest, &grants, HostCallJournal::default()).journal;
        assert_eq!(*seen.lock().unwrap(), vec![0, 1, 2]);

        prior.entries.truncate(1);
        let resumed = run(&guest, &grants, prior);
        assert_eq!(resumed.result.unwrap(), json!({ "ok": 2 }));
        assert_eq!(*seen.lock().unwrap(), vec![0, 1, 2, 1, 2]);
    }

    #[test]
    fn a_cancelled_run_skips_the_handler() {
        // Call the host path directly: a guest run could hit the epoch
        // trap first, and then this check would not run.
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let session = Mutex::new(Session::default());
        let cancel = CancellationToken::new();
        cancel.cancel();

        let failure = next_outcome(
            &session,
            &grants,
            Some(&cancel),
            "text.upper".into(),
            UPPER_REQ.into(),
            MAX_HOST_CALL_BYTES,
        )
        .unwrap_err();
        assert_eq!(failure.error_type(), ERROR_TYPE_RESOURCE_EXHAUSTED);
        assert!(!failure.non_retryable());
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(lock(&session).entries, []);
    }

    #[test]
    fn a_guest_trap_keeps_the_calls_it_made_in_the_journal() {
        let effects = Arc::new(AtomicU32::new(0));
        let grants = counter_grant(&effects, &Arc::new(AtomicBool::new(false)));
        let mut guest = Guest::new("counter.next", "{}", 2);
        guest.trap_after = true;
        let out = run(&guest, &grants, HostCallJournal::default());

        assert_eq!(out.result.unwrap_err().error_type(), ERROR_TYPE_WASM_TRAP);
        assert_eq!(out.journal.entries.len(), 2);
        assert_eq!(out.live, 2);
    }

    #[test]
    fn a_failed_response_write_keeps_the_call_in_the_journal() {
        // `alloc` succeeds for the input, then fails for the response.
        let runs = Arc::new(AtomicU32::new(0));
        let grants = upper_grant(&runs);
        let mut guest = Guest::new("text.upper", UPPER_REQ, 1);
        guest.alloc_fails_after = Some(1);

        let first = run(&guest, &grants, HostCallJournal::default());
        assert_eq!(first.result.unwrap_err().error_type(), ERROR_TYPE_WASM_TRAP);
        assert_eq!(first.live, 1);
        assert!(matches!(
            first.journal.entries[0].outcome,
            HostCallOutcome::Ok { .. }
        ));

        let retry = run(
            &Guest::new("text.upper", UPPER_REQ, 1),
            &grants,
            first.journal,
        );
        assert_eq!(retry.result.unwrap(), json!({ "ok": { "text": "HI" } }));
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the side effect ran twice");
    }

    /// Measure one journaled host call, live and replayed. Not a CI gate.
    #[test]
    fn host_call_limits_refuse_zero_and_values_over_a_ceiling() {
        assert_eq!(
            HostCallLimits::new(MAX_HOST_CALLS, MAX_HOST_CALL_BYTES, MAX_JOURNAL_BYTES),
            Some(HostCallLimits::default())
        );
        assert!(HostCallLimits::new(0, 1, 1).is_none());
        assert!(HostCallLimits::new(1, 0, 1).is_none());
        assert!(HostCallLimits::new(1, HOST_CALL_BYTES_FLOOR - 1, 1).is_none());
        assert!(HostCallLimits::new(1, HOST_CALL_BYTES_FLOOR, 1).is_some());
        assert!(HostCallLimits::new(1, 1, 0).is_none());
        assert!(HostCallLimits::new(HOST_CALLS_CEILING + 1, 1, 1).is_none());
        assert!(HostCallLimits::new(1, HOST_CALL_BYTES_CEILING + 1, 1).is_none());
        assert!(HostCallLimits::new(1, 1, JOURNAL_BYTES_CEILING + 1).is_none());
        let wide = HostCallLimits::new(
            HOST_CALLS_CEILING,
            HOST_CALL_BYTES_CEILING,
            JOURNAL_BYTES_CEILING,
        )
        .unwrap();
        assert_eq!(wide.max_calls(), HOST_CALLS_CEILING);
        assert_eq!(wide.max_call_bytes(), HOST_CALL_BYTES_CEILING);
        assert_eq!(wide.max_journal_bytes(), JOURNAL_BYTES_CEILING);
    }

    #[test]
    fn bounded_message_ends_for_every_cap() {
        for cap in 0..4 {
            let message = bounded_message("\u{1}abc".repeat(8), cap);
            assert!(message.is_empty() || escaped_len(&message) <= cap, "{cap}");
        }
    }

    #[test]
    fn the_smallest_limit_journals_an_oversized_response_that_replays() {
        let store = WasmEngine::new();
        let module = compile(&store, &Guest::new("blob", "{}", 1));
        let grants = HostCallGrants::new().grant("blob", |_| Ok(Value::String("x".repeat(500))));
        let floor = HostCallLimits::new(4, HOST_CALL_BYTES_FLOOR, MAX_JOURNAL_BYTES).unwrap();
        let invoke = |prior| {
            invoke_journaled_with_limits(
                &store,
                &module,
                &serde_json::json!(null),
                &grants,
                &WasmLimits::default(),
                floor,
                None,
                prior,
                None,
            )
        };
        let live = invoke(HostCallJournal::default());
        assert!(live.result.is_ok(), "{:?}", live.result);
        let HostCallOutcome::Err { message } = &live.journal.entries[0].outcome else {
            panic!("an oversized response is an error");
        };
        assert!(escaped_len(message) <= HOST_CALL_BYTES_FLOOR, "{message}");
        let replay = invoke(live.journal.clone());
        assert!(replay.result.is_ok(), "{:?}", replay.result);
        assert_eq!(replay.replayed, 1);
    }

    #[test]
    fn wider_limits_serve_a_response_over_the_default_bound() {
        let store = WasmEngine::new();
        let module = compile(&store, &Guest::new("blob", "{}", 1));
        let big = "x".repeat(MAX_HOST_CALL_BYTES + 100);
        let response = big.clone();
        let grants =
            HostCallGrants::new().grant("blob", move |_| Ok(Value::String(response.clone())));
        let narrow = invoke_journaled(
            &store,
            &module,
            &serde_json::json!(null),
            &grants,
            &WasmLimits::default(),
            None,
            HostCallJournal::default(),
            None,
        );
        assert!(narrow.result.is_ok());
        assert!(matches!(
            narrow.journal.entries[0].outcome,
            HostCallOutcome::Err { .. }
        ));
        let wide = HostCallLimits::new(16, MAX_HOST_CALL_BYTES * 4, MAX_JOURNAL_BYTES * 4).unwrap();
        let run = invoke_journaled_with_limits(
            &store,
            &module,
            &serde_json::json!(null),
            &grants,
            &WasmLimits::default(),
            wide,
            None,
            HostCallJournal::default(),
            None,
        );
        assert!(run.result.is_ok());
        assert_eq!(
            run.journal.entries[0].outcome,
            HostCallOutcome::Ok {
                response: format!("\"{big}\"")
            }
        );
    }

    #[test]
    #[ignore = "microbenchmark: run with --ignored --nocapture"]
    fn host_call_overhead_microbenchmark() {
        const CALLS: u32 = 200;
        const RUNS: usize = 31;
        let grants = HostCallGrants::new().grant("noop", |_call| Ok(json!({})));
        let store = WasmEngine::new();
        let one = compile(&store, &Guest::new("noop", "{}", 1));
        let many = compile(&store, &Guest::new("noop", "{}", CALLS));
        let invoke = |module: &Module, prior: HostCallJournal| {
            invoke_journaled(
                &store,
                module,
                &Value::Null,
                &grants,
                &limits(),
                None,
                prior,
                None,
            )
        };
        let median = |module: &Module, prior: &HostCallJournal| {
            let mut samples: Vec<Duration> = (0..RUNS)
                .map(|_| {
                    let prior = prior.clone();
                    let start = Instant::now();
                    let out = invoke(module, prior);
                    let elapsed = start.elapsed();
                    out.result.expect("a benchmark run must succeed");
                    elapsed
                })
                .collect();
            samples.sort();
            samples[RUNS / 2]
        };
        let empty = HostCallJournal::default();
        let one_journal = invoke(&one, empty.clone()).journal;
        let many_journal = invoke(&many, empty.clone()).journal;
        let per_call = |many: Duration, one: Duration| many.saturating_sub(one) / (CALLS - 1);

        let live_one = median(&one, &empty);
        let live = per_call(median(&many, &empty), live_one);
        let replay = per_call(median(&many, &many_journal), median(&one, &one_journal));
        println!("one-call run {live_one:?}; live call {live:?}; replayed call {replay:?}");
        assert!(live < Duration::from_millis(1), "a live call took {live:?}");
        assert!(
            replay < Duration::from_millis(1),
            "a replayed call took {replay:?}"
        );
    }

    #[test]
    fn byte_size_bounds_the_serialized_journal() {
        let journal = HostCallJournal {
            entries: vec![
                HostCallEntry {
                    seq: 0,
                    name: "a\u{1}".into(),
                    request: "{\"q\":\"\\\"x\\\"\"}\n".into(),
                    outcome: HostCallOutcome::Err {
                        message: "\u{1}".repeat(1000),
                    },
                },
                HostCallEntry {
                    seq: 1,
                    name: "b".into(),
                    request: "[\"\\\\\"]".into(),
                    outcome: HostCallOutcome::Ok {
                        response: "{\"k\":\"\\\"\"}".into(),
                    },
                },
                HostCallEntry {
                    seq: 2,
                    name: "c".into(),
                    request: "null".into(),
                    outcome: HostCallOutcome::Denied,
                },
            ],
        };
        for entry in &journal.entries {
            let serialized = serde_json::to_string(entry).unwrap().len();
            assert!(serialized <= entry.byte_size(), "{serialized} > {entry:?}");
        }
        let serialized = serde_json::to_string(&journal).unwrap().len();
        assert!(serialized <= journal.byte_size());
    }

    #[test]
    fn the_journal_round_trips_through_json() {
        let journal = HostCallJournal {
            entries: vec![
                HostCallEntry {
                    seq: 0,
                    name: "a".into(),
                    request: r#"{"k":1}"#.into(),
                    outcome: HostCallOutcome::Ok {
                        response: "[1,2]".into(),
                    },
                },
                HostCallEntry {
                    seq: 1,
                    name: "b".into(),
                    request: "null".into(),
                    outcome: HostCallOutcome::Err {
                        message: "nope".into(),
                    },
                },
                HostCallEntry {
                    seq: 2,
                    name: "c".into(),
                    request: "\"x\"".into(),
                    outcome: HostCallOutcome::Denied,
                },
            ],
        };
        let value = serde_json::to_value(&journal).unwrap();
        assert_eq!(
            value["entries"][0]["outcome"],
            json!({ "kind": "ok", "response": "[1,2]" })
        );
        assert_eq!(value["entries"][2]["outcome"], json!({ "kind": "denied" }));
        let back: HostCallJournal = serde_json::from_value(value).unwrap();
        assert_eq!(back, journal);
        assert_eq!(journal_defect(&back, HostCallLimits::default()), None);
    }
}
