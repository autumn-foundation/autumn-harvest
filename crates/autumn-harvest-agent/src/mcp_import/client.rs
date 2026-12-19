//! The client of an imported MCP server (issue #3055).
//!
//! [`McpImportClient`] lists the tools of one server and calls them. An
//! [`ImportTransport`] carries each JSON-RPC request, so the client holds no
//! network code and a test server needs no network. The transport has the
//! shape of `autumn_harvest::remote_task::RemoteTaskTransport`.
//!
//! Only an activity calls the client. A workflow never does, so replay never
//! reaches a server.
//!
//! The server is untrusted (section 5.1 of
//! `docs/design/DESIGN-2972-4-mcp.md`). So the client reads no hint, and it
//! never turns a fault into a success:
//!
//! - `tools/list` follows each `nextCursor`, inside one deadline and fixed
//!   bounds. It returns each definition raw, so a pin check hashes what the
//!   server sent. A listing that names one tool twice is refused, because a
//!   pin check could not tell which definition the server runs.
//! - `tools/call` sends plain params, with no task capability and no start
//!   key. A result with `isError: true` comes back whole. The adapter
//!   decides what it means.
//! - A fault after the send, a timeout, a cancel and an answer that is not a
//!   plain tool result are each an unknown outcome
//!   ([`ImportError::Unknown`]). The call may have landed.
//! - `notifications/tools/list_changed` marks the listing stale
//!   ([`ListChanges`]). The next [`McpImportClient::tools`] lists again.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::remote_task::{
    RemoteFuture, RemoteProtocol, RemoteTaskRequest, RemoteTaskStart, mcp,
};
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::drift::Demotions;
use crate::authorization::{AuthorizationRequest, Principal};
use crate::error::{AgentError, ErrorKind};
use crate::tool::ToolContext;

/// The method of the notification that a server sends when its tool list
/// changes.
pub const LIST_CHANGED: &str = "notifications/tools/list_changed";

/// The most pages that one listing reads.
///
/// A hostile server can send a new cursor on each page. The bound ends
/// such a listing even when the call has no deadline.
pub const MAX_LIST_PAGES: usize = 64;

/// The most tools that one listing holds.
///
/// It is a guard against untrusted input (issue #3163). A hostile server
/// can list tools without end inside [`MAX_LIST_PAGES`]. Each tool costs
/// memory in the worker and a definition in each request, so the listing
/// fails rather than grow the run without bound.
pub const MAX_LISTED_TOOLS: usize = 1024;

/// The most bytes of server error text that an error keeps.
///
/// The text is untrusted. It can reach the model and the history, so the
/// client cuts it.
pub const MAX_ERROR_TEXT: usize = 1024;

/// The time limit of a request whose [`Bounds`] has no deadline: one
/// minute.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_mins(1);

/// A fault that the transport reports.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportFault {
    /// The server answered with a JSON-RPC error object.
    #[error("the server answered with JSON-RPC error {code}: {message}")]
    Rpc {
        /// The JSON-RPC error code.
        code: i64,
        /// The error message of the server.
        message: String,
    },
    /// No answer arrived, or the transport could not read the answer.
    ///
    /// Report it whenever the request may have reached the server. The
    /// client reads it as an unknown outcome.
    #[error("no readable answer: {0}")]
    NoAnswer(String),
}

/// A client transport of imported MCP servers.
///
/// It sends one JSON-RPC request and returns the `result` member of the
/// answer. It resolves the server name, and it owns the connection, the
/// session and the protocol headers. A transport that receives
/// `notifications/tools/list_changed` passes it to [`ListChanges::observe`].
///
/// Implement it with `Box::pin(async move { ... })`. The client drops the
/// future at the deadline, so a method must be safe to drop at any await.
pub trait ImportTransport: Send + Sync {
    /// Send `tools/list` with `params` to `server`.
    fn tools_list<'a>(
        &'a self,
        server: &'a str,
        params: Value,
    ) -> RemoteFuture<'a, Result<Value, TransportFault>>;

    /// Send `tools/call` with `params` to `server`.
    fn tools_call<'a>(
        &'a self,
        server: &'a str,
        params: Value,
    ) -> RemoteFuture<'a, Result<Value, TransportFault>>;

    /// The account that `principal` must connect before a call to `server`,
    /// or `None` when the call may go (issue #3060).
    ///
    /// The adapter asks before each send, and the answer must not send
    /// anything to the server. Read the credential store of the transport
    /// here. A request returned here parks the call, and the answer
    /// `connected` runs it again with the same key. The default asks for
    /// nothing.
    fn authorization<'a>(
        &'a self,
        server: &'a str,
        principal: Option<&'a Principal>,
    ) -> RemoteFuture<'a, Option<AuthorizationRequest>> {
        let _ = (server, principal);
        Box::pin(std::future::ready(None))
    }
}

/// The count of `notifications/tools/list_changed` of one server.
///
/// Clone it and give the clone to the transport. The count never goes
/// back, so a listing that records it can tell whether a change came after
/// its first page.
#[derive(Debug, Clone, Default)]
pub struct ListChanges(Arc<AtomicU64>);

impl ListChanges {
    /// A count of zero.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Read one JSON-RPC message. Count it when it is
    /// `notifications/tools/list_changed`.
    ///
    /// A message with an `id` is a request, not a notification, so it is
    /// not counted. Returns `true` when the message is counted.
    pub fn observe(&self, message: &Value) -> bool {
        let notification = message.get("id").is_none()
            && message.get("method").and_then(Value::as_str) == Some(LIST_CHANGED);
        if notification {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
        notification
    }

    /// Count a new session of the server as a change (issue #3057).
    ///
    /// A server that restarted may define its tools anew. It sends no
    /// notification for a change made before the session began. So a
    /// transport calls this at each new session, and the next listing
    /// checks each pin again.
    pub fn session_started(&self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    /// The count so far.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

/// The time limits of one request.
#[derive(Debug, Clone, Default)]
pub struct Bounds {
    /// The time by which the request must end. `None` uses the client
    /// timeout.
    pub deadline: Option<Instant>,
    /// A cancel that ends the request at once.
    pub cancel: CancellationToken,
}

impl Bounds {
    /// Bounds with this deadline and cancel.
    #[must_use]
    pub const fn new(deadline: Option<Instant>, cancel: CancellationToken) -> Self {
        Self { deadline, cancel }
    }

    /// The deadline and the cancel of a tool call.
    #[must_use]
    pub fn of(ctx: &ToolContext) -> Self {
        Self::new(ctx.deadline, ctx.cancel.clone())
    }
}

/// Why the client did not send a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotSent {
    /// The arguments of a call are not a JSON object.
    Arguments,
    /// The deadline passed before the send.
    Expired,
    /// The cancel fired before the send.
    Cancelled,
}

impl NotSent {
    const fn text(self) -> &'static str {
        match self {
            Self::Arguments => "the arguments are not a JSON object",
            Self::Expired => "the deadline passed before the send",
            Self::Cancelled => "the call was cancelled before the send",
        }
    }
}

/// Why the outcome of a request is unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownFault {
    /// The transport reported no readable answer.
    Transport,
    /// The deadline passed before an answer.
    Timeout,
    /// The cancel fired before an answer.
    Cancelled,
    /// The answer is not a plain tool result or tool list.
    Malformed,
}

/// Why a listing is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListingFault {
    /// A page is not an object with a `tools` array.
    NotAList,
    /// A listed tool is not an object with a non-empty string `name`.
    Nameless,
    /// The listing names this tool twice.
    Duplicate(String),
    /// A `nextCursor` is not a string.
    BadCursor,
    /// A `nextCursor` came back a second time.
    RepeatedCursor,
    /// The listing needs more than [`MAX_LIST_PAGES`] pages.
    TooManyPages,
    /// The listing holds more than [`MAX_LISTED_TOOLS`] tools.
    TooManyTools,
}

/// A failed request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ImportError {
    /// The client did not send the request, so nothing reached the server.
    #[error("the request was not sent: {}", .0.text())]
    NotSent(NotSent),
    /// The server answered with a JSON-RPC error.
    ///
    /// The server is untrusted, so a call may have acted before it.
    #[error("the server answered with error {code}: {message}")]
    Server {
        /// The JSON-RPC error code.
        code: i64,
        /// The error message of the server, cut to [`MAX_ERROR_TEXT`].
        message: String,
    },
    /// No answer that the client can read arrived. A call may have landed.
    #[error("the outcome is unknown ({cause:?}): {message}")]
    Unknown {
        /// Why the outcome is unknown.
        cause: UnknownFault,
        /// What happened, cut to [`MAX_ERROR_TEXT`].
        message: String,
    },
    /// The client refused a tool list.
    #[error("the tool list is refused: {0:?}")]
    Listing(ListingFault),
}

impl ImportError {
    /// Whether a call that failed this way may have acted.
    ///
    /// Only a request that the client did not send is known to have done
    /// nothing.
    #[must_use]
    pub const fn may_have_landed(&self) -> bool {
        !matches!(self, Self::NotSent(_))
    }

    fn unknown(cause: UnknownFault, message: &str) -> Self {
        Self::Unknown {
            cause,
            message: cut(message),
        }
    }

    fn of_fault(fault: TransportFault) -> Self {
        match fault {
            TransportFault::Rpc { code, message } => Self::Server {
                code,
                message: cut(&message),
            },
            TransportFault::NoAnswer(message) => Self::unknown(UnknownFault::Transport, &message),
        }
    }
}

impl From<ImportError> for AgentError {
    /// A request that the client did not send is [`ErrorKind::Refused`]:
    /// it changed nothing. It carries the sealed mark of a refusal before
    /// the send, so the harness trusts it with no entry (issue #3060).
    ///
    /// Each other failure is [`ErrorKind::Tool`], because the call may have
    /// acted. A server error is never `Refused` here: only the adapter maps
    /// one, and only under an entry that trusts a refusal. None is
    /// retryable.
    fn from(err: ImportError) -> Self {
        match err {
            ImportError::NotSent(_) => Self::new(ErrorKind::Refused, err.to_string()).not_sent(),
            ImportError::Server { .. } | ImportError::Unknown { .. } | ImportError::Listing(_) => {
                Self::new(ErrorKind::Tool, err.to_string())
            }
        }
    }
}

/// `text` cut to at most [`MAX_ERROR_TEXT`] bytes, on a char boundary.
fn cut(text: &str) -> String {
    if text.len() <= MAX_ERROR_TEXT {
        return text.to_owned();
    }
    let mut end = MAX_ERROR_TEXT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end).unwrap_or_default().to_owned()
}

/// The tool definitions of one server, as one listing read them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    server: String,
    tools: BTreeMap<String, Value>,
    changes: u64,
}

impl Listing {
    /// The server of the listing.
    #[must_use]
    pub fn server(&self) -> &str {
        &self.server
    }

    /// The raw definition of `tool`, as the server sent it.
    #[must_use]
    pub fn definition(&self, tool: &str) -> Option<&Value> {
        self.tools.get(tool)
    }

    /// Each tool name and raw definition, by name.
    pub fn tools(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.tools
            .iter()
            .map(|(name, definition)| (name.as_str(), definition))
    }

    /// The count of tools.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tools.len()
    }

    /// Whether the server listed no tool.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }

    /// The [`ListChanges`] count before the first page.
    #[must_use]
    pub const fn changes(&self) -> u64 {
        self.changes
    }
}

/// The answer of one `tools/call`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallResult {
    /// The whole `CallToolResult`, as the server sent it.
    pub result: Value,
    /// `true` when the result has `isError: true`.
    pub is_error: bool,
}

/// The client of one imported MCP server.
///
/// Clone it to share it. The clones share the transport, the change count,
/// the last listing and the demoted pairs.
#[derive(Clone)]
pub struct McpImportClient {
    server: String,
    transport: Arc<dyn ImportTransport>,
    changes: ListChanges,
    demotions: Demotions,
    listing: Arc<Mutex<Option<Arc<Listing>>>>,
    timeout: Duration,
}

impl std::fmt::Debug for McpImportClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpImportClient")
            .field("server", &self.server)
            .field("changes", &self.changes.count())
            .field("demotions", &self.demotions.len())
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl McpImportClient {
    /// A client of `server` over `transport`.
    #[must_use]
    pub fn new(server: impl Into<String>, transport: impl ImportTransport + 'static) -> Self {
        Self::shared(server, Arc::new(transport))
    }

    /// A client of `server` over a shared transport.
    #[must_use]
    pub fn shared(server: impl Into<String>, transport: Arc<dyn ImportTransport>) -> Self {
        Self {
            server: server.into(),
            transport,
            changes: ListChanges::new(),
            demotions: Demotions::new(),
            listing: Arc::new(Mutex::new(None)),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Count changes in `changes` instead of a new count.
    ///
    /// Use it when the transport already holds the count.
    #[must_use]
    pub fn with_list_changes(mut self, changes: ListChanges) -> Self {
        self.changes = changes;
        self
    }

    /// Hold demoted pairs in `demotions` instead of a new set.
    ///
    /// Use it when two clients reach one server, so a demotion that one
    /// finds holds for both.
    #[must_use]
    pub fn with_demotions(mut self, demotions: Demotions) -> Self {
        self.demotions = demotions;
        self
    }

    /// Use `timeout` for a request with no deadline.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The server name.
    #[must_use]
    pub fn server(&self) -> &str {
        &self.server
    }

    /// The change count of this server. Give it to the transport.
    #[must_use]
    pub fn list_changes(&self) -> ListChanges {
        self.changes.clone()
    }

    /// The demoted pairs of this client (issue #3057).
    #[must_use]
    pub const fn demotions(&self) -> &Demotions {
        &self.demotions
    }

    /// Whether a change came after the first page of `listing`.
    #[must_use]
    pub fn is_stale(&self, listing: &Listing) -> bool {
        listing.changes != self.changes.count()
    }

    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Arc<Listing>>> {
        self.listing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last listing when no change came after it, or a new listing.
    ///
    /// # Errors
    ///
    /// Returns the [`ImportError`] of [`list_tools`](Self::list_tools).
    pub async fn tools(&self, bounds: &Bounds) -> Result<Arc<Listing>, ImportError> {
        let kept = self.slot().clone();
        if let Some(listing) = kept.filter(|listing| !self.is_stale(listing)) {
            return Ok(listing);
        }
        self.list_tools(bounds).await
    }

    /// List the tools of the server, page by page, inside one deadline.
    ///
    /// # Errors
    ///
    /// - [`ImportError::NotSent`] when the bounds ended before the first
    ///   page.
    /// - [`ImportError::Server`] for a JSON-RPC error.
    /// - [`ImportError::Unknown`] for a transport fault, a timeout or a
    ///   cancel.
    /// - [`ImportError::Listing`] for a page that breaks a rule or a bound.
    pub async fn list_tools(&self, bounds: &Bounds) -> Result<Arc<Listing>, ImportError> {
        let deadline = self.start(bounds)?;
        let changes = self.changes.count();
        let tools = within(deadline, &bounds.cancel, self.pages()).await?;
        let listing = Arc::new(Listing {
            server: self.server.clone(),
            tools,
            changes,
        });
        {
            let mut slot = self.slot();
            if slot.as_ref().is_none_or(|kept| kept.changes <= changes) {
                *slot = Some(Arc::clone(&listing));
            }
        }
        Ok(listing)
    }

    /// Read each page of `tools/list`.
    async fn pages(&self) -> Result<BTreeMap<String, Value>, ImportError> {
        let mut tools = BTreeMap::new();
        let mut cursors = BTreeSet::new();
        let mut cursor: Option<String> = None;
        let mut pages = 0usize;
        loop {
            if pages == MAX_LIST_PAGES {
                return Err(ImportError::Listing(ListingFault::TooManyPages));
            }
            pages += 1;
            let mut params = Map::new();
            if let Some(cursor) = &cursor {
                params.insert("cursor".to_owned(), json!(cursor));
            }
            params.insert("_meta".to_owned(), meta());
            let page = self
                .transport
                .tools_list(&self.server, Value::Object(params))
                .await
                .map_err(ImportError::of_fault)?;
            let listed = page
                .get("tools")
                .and_then(Value::as_array)
                .ok_or(ImportError::Listing(ListingFault::NotAList))?;
            for definition in listed {
                let name = definition
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or(ImportError::Listing(ListingFault::Nameless))?;
                if tools.contains_key(name) {
                    let name = name.to_owned();
                    return Err(ImportError::Listing(ListingFault::Duplicate(name)));
                }
                if tools.len() == MAX_LISTED_TOOLS {
                    return Err(ImportError::Listing(ListingFault::TooManyTools));
                }
                tools.insert(name.to_owned(), definition.clone());
            }
            let next = match page.get("nextCursor") {
                None | Some(Value::Null) => return Ok(tools),
                Some(Value::String(next)) => next.clone(),
                Some(_) => return Err(ImportError::Listing(ListingFault::BadCursor)),
            };
            if !cursors.insert(next.clone()) {
                return Err(ImportError::Listing(ListingFault::RepeatedCursor));
            }
            cursor = Some(next);
        }
    }

    /// The account that `principal` must connect before a call, or `None`
    /// when the call may go (issue #3060).
    ///
    /// It asks [`ImportTransport::authorization`], which sends nothing to
    /// the server. So a check that the bounds end is
    /// [`ImportError::NotSent`].
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::NotSent`] when the bounds end before the
    /// check does.
    pub async fn authorization(
        &self,
        principal: Option<&Principal>,
        bounds: &Bounds,
    ) -> Result<Option<AuthorizationRequest>, ImportError> {
        let deadline = self.start(bounds)?;
        tokio::select! {
            biased;
            () = bounds.cancel.cancelled() => Err(ImportError::NotSent(NotSent::Cancelled)),
            () = tokio::time::sleep_until(deadline) => Err(ImportError::NotSent(NotSent::Expired)),
            request = self.transport.authorization(&self.server, principal) => Ok(request),
        }
    }

    /// Call `tool` with `arguments`, inside `bounds`.
    ///
    /// The params are plain: no task capability and no start key. The
    /// client checks the arguments, the deadline and the cancel before the
    /// send.
    ///
    /// # Errors
    ///
    /// - [`ImportError::NotSent`] for arguments that are not an object, or
    ///   bounds that ended before the send.
    /// - [`ImportError::Server`] for a JSON-RPC error.
    /// - [`ImportError::Unknown`] for a transport fault, a timeout, a
    ///   cancel, or an answer that is not a plain tool result.
    pub async fn call_tool(
        &self,
        tool: &str,
        arguments: Value,
        bounds: &Bounds,
    ) -> Result<CallResult, ImportError> {
        if !arguments.is_object() {
            return Err(ImportError::NotSent(NotSent::Arguments));
        }
        let deadline = self.start(bounds)?;
        let params = json!({"name": tool, "arguments": arguments, "_meta": meta()});
        let send = async {
            self.transport
                .tools_call(&self.server, params)
                .await
                .map_err(ImportError::of_fault)
        };
        let result = within(deadline, &bounds.cancel, send).await?;
        plain_result(&self.server, tool, &result)
    }

    /// The deadline of a request, or the reason not to send it.
    fn start(&self, bounds: &Bounds) -> Result<Instant, ImportError> {
        if bounds.cancel.is_cancelled() {
            return Err(ImportError::NotSent(NotSent::Cancelled));
        }
        let now = Instant::now();
        let deadline = bounds.deadline.unwrap_or(now + self.timeout);
        if deadline <= now {
            return Err(ImportError::NotSent(NotSent::Expired));
        }
        Ok(deadline)
    }
}

/// The `_meta` of a plain request: the protocol version only.
///
/// It names no client capability, so the server cannot answer with a task.
fn meta() -> Value {
    json!({ mcp::PROTOCOL_VERSION_META: mcp::PROTOCOL_VERSION })
}

/// Run `request` until it ends, the deadline passes or the cancel fires.
///
/// Lesson (e) of phase 4: the request ends at the deadline, with no grace
/// after it. A dropped request may have reached the server, so a timeout
/// and a cancel are unknown outcomes.
async fn within<T>(
    deadline: Instant,
    cancel: &CancellationToken,
    request: impl Future<Output = Result<T, ImportError>>,
) -> Result<T, ImportError> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(ImportError::unknown(
            UnknownFault::Cancelled,
            "the request was cancelled before an answer",
        )),
        () = tokio::time::sleep_until(deadline) => Err(ImportError::unknown(
            UnknownFault::Timeout,
            "the deadline passed before an answer",
        )),
        answer = request => answer,
    }
}

/// Read a `tools/call` result as a plain tool result.
///
/// It reuses `remote_task::mcp::parse_tools_call_result`. A task handle is
/// malformed here, because the call asked for no task. An `isError` that
/// is not a bool and a `content` that is not an array are malformed too.
/// Each malformed answer is an unknown outcome, never a success.
fn plain_result(server: &str, tool: &str, result: &Value) -> Result<CallResult, ImportError> {
    let malformed = |why: &str| ImportError::unknown(UnknownFault::Malformed, why);
    if !result.is_object() {
        return Err(malformed("the tools/call result is not an object"));
    }
    if result.get("isError").is_some_and(|flag| !flag.is_boolean()) {
        return Err(malformed("the isError of the result is not a bool"));
    }
    if result
        .get("content")
        .is_some_and(|content| !content.is_array())
    {
        return Err(malformed("the content of the result is not an array"));
    }
    // The parser reads only the server of the request, for a task handle.
    // So the request carries no copy of the arguments.
    let request = RemoteTaskRequest {
        server: server.to_owned(),
        protocol: RemoteProtocol::Mcp,
        tool: tool.to_owned(),
        arguments: Value::Null,
    };
    match mcp::parse_tools_call_result(&request, result) {
        Ok(RemoteTaskStart::Completed(outcome)) => Ok(CallResult {
            result: outcome.result,
            is_error: outcome.is_error,
        }),
        Ok(RemoteTaskStart::Task(_)) => Err(malformed(
            "the server answered a plain call with a task, so the call may run",
        )),
        Err(err) => Err(malformed(&err.message)),
    }
}
