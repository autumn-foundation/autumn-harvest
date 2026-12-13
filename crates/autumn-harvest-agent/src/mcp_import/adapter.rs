//! The adapter of an imported MCP tool (issue #3056).
//!
//! [`McpTool`] is the [`Tool`] of one `(server, tool)` pair. Register it with
//! [`AgentHarness::tool`](crate::harness::AgentHarness::tool). Sections 3,
//! 5.1 and 8 of `docs/design/DESIGN-2972-4-mcp.md` hold the rules.
//!
//! - With no manifest entry, the tool is `(External, Irreversible)`, not
//!   retriable, with `idempotent()` and `reconciles()` false. That is the
//!   top cell, so a server hint cannot raise it further.
//! - A matching entry sets the class and the flags. Its class is `Residue`
//!   at best (O25), and its basis is `Declared` at best, because the adapter
//!   has no builtin marker and no confinement.
//! - A server hint only raises the scope of an entry. It never lowers a
//!   scope or a class, and it never sets a flag. So `idempotentHint: true`
//!   cannot opt a tool into a re-run after a reclaim.
//! - An entry applies only when the live definitions match its pins. A
//!   definition off its pin demotes the pair, so the tool gates as top.
//! - The pins are checked again at each first list and after each
//!   `tools/list_changed` (issue #3057). Between a notification and its
//!   recheck the definitions are unknown, so the pair reads as top. A diff
//!   demotes the pair until a new pin ([`Demotions`]).
//! - The adapter type is the sealed pinned value. Only [`McpTool::new`]
//!   builds one, from a checked entry whose pins match. The derivation of a
//!   call class reads it as a trusted basis for R (hub section 1.5). A
//!   wrapper that forwards an adapter is another type, so it gains nothing.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};

use super::client::{Bounds, ImportError, Listing, McpImportClient};
use super::drift::{Demotions, Drift};
use super::fill::{fill, model_schema};
use super::manifest::{Entry, Manifest, PinError};
use crate::error::{AgentError, ErrorKind};
use crate::model::BoxFuture;
use crate::reversibility::{Executed, Reversibility, mcp_key};
use crate::tool::{Tool, ToolContext, ToolEffect};

/// The most bytes of a server description that the model sees.
///
/// The description is untrusted text that goes into each prompt of the run.
/// So the adapter cuts it, on a char boundary.
pub const MAX_DESCRIPTION: usize = 4096;

/// The most bytes of the error text of an `isError` result.
const MAX_ERROR_TEXT: usize = super::client::MAX_ERROR_TEXT;

/// The JSON-RPC error codes that reject a request as such (issue #3060).
///
/// They are the parse error, the invalid request, the unknown method and
/// the invalid params. MCP answers an unknown tool and bad arguments with
/// the invalid params code. Only an entry with `trusts_refusal` reads one of
/// them as [`ErrorKind::Refused`]. Any other code can come after the tool
/// ran, so it stays [`ErrorKind::Tool`] under every entry.
pub const REFUSAL_CODES: [i64; 4] = [-32700, -32600, -32601, -32602];

/// The annotations that a server sends with a tool definition.
///
/// Each hint is `None` when the server did not send it as a bool. The
/// server is untrusted, so a hint can only raise a scope
/// ([`granted`]). A missing hint raises nothing. MCP reads a missing
/// `destructiveHint` as true, so a default reading would void every entry
/// of a server that sends no hints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Hints {
    /// `readOnlyHint`: the tool changes nothing.
    pub read_only: Option<bool>,
    /// `destructiveHint`: the tool may overwrite or delete data.
    pub destructive: Option<bool>,
    /// `idempotentHint`: a repeat with the same arguments changes nothing
    /// more. The adapter never reads it as a grant.
    pub idempotent: Option<bool>,
    /// `openWorldHint`: the tool reaches entities outside the server.
    pub open_world: Option<bool>,
}

impl Hints {
    /// The hints of the tool object `definition`, as `tools/list` returns
    /// it.
    #[must_use]
    pub fn of(definition: &Value) -> Self {
        let hint = |key: &str| {
            definition
                .get("annotations")
                .and_then(|annotations| annotations.get(key))
                .and_then(Value::as_bool)
        };
        Self {
            read_only: hint("readOnlyHint"),
            destructive: hint("destructiveHint"),
            idempotent: hint("idempotentHint"),
            open_world: hint("openWorldHint"),
        }
    }
}

/// Why the adapter of a tool cannot be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AdapterError {
    /// The listing holds no tool of that name.
    #[error("the MCP server {server} lists no tool {tool}")]
    NotListed {
        /// The server of the listing.
        server: String,
        /// The tool that the listing does not hold.
        tool: String,
    },
    /// The listing is of another server than the client.
    #[error("the listing of {listing} does not belong to the client of {client}")]
    OtherServer {
        /// The server of the client.
        client: String,
        /// The server of the listing.
        listing: String,
    },
}

/// The answer of one call that the adapter sent.
struct Sent {
    /// The whole `CallToolResult` of a success.
    output: Value,
    /// The precondition that the call carried, for the echo.
    precondition: Option<crate::reversibility::Precondition>,
}

/// The [`Tool`] of one imported `(server, tool)` pair.
///
/// Build it with [`McpTool::new`] from a listing of the server. Each call
/// goes to the server through its [`McpImportClient`].
#[derive(Debug, Clone)]
pub struct McpTool {
    /// The client of the server.
    client: Arc<McpImportClient>,
    /// The name of the tool on the server.
    tool: String,
    /// The name that the model calls.
    name: String,
    /// The cut description of the server.
    description: String,
    /// The input schema of the server, or an empty object schema, less
    /// the params that the harness fills (issue #3059).
    schema: Value,
    /// The hints of the server.
    hints: Hints,
    /// The manifest entry of the pair, if the manifest holds one. It
    /// applies only when the pair is checked and not demoted.
    pinned_entry: Option<Box<Entry>>,
    /// The [`Listing::changes`] count of the newest listing that checked
    /// the pins. The clones of the adapter share it. A count below the
    /// count of the client means that a change came after that listing.
    checked: Arc<AtomicU64>,
}

impl McpTool {
    /// The adapter of `tool` as `listing` defines it, under `manifest`.
    ///
    /// The entry of `(server, tool)` applies only when the forward
    /// definition, and the inverse definition of an entry with an inverse,
    /// match their pins. Otherwise the build demotes the pair, the tool
    /// gates as `(External, Irreversible)`, and
    /// [`pin_error`](Self::pin_error) says why. A pair that the client
    /// already demoted stays demoted.
    ///
    /// The model name is the tool name. Give another one with
    /// [`with_name`](Self::with_name) when two servers list the same name.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::OtherServer`] for a listing of another
    /// server, and [`AdapterError::NotListed`] when the listing holds no
    /// such tool.
    pub fn new(
        client: Arc<McpImportClient>,
        listing: &super::client::Listing,
        tool: &str,
        manifest: &Manifest,
    ) -> Result<Self, AdapterError> {
        if listing.server() != client.server() {
            return Err(AdapterError::OtherServer {
                client: client.server().to_owned(),
                listing: listing.server().to_owned(),
            });
        }
        let definition = listing
            .definition(tool)
            .ok_or_else(|| AdapterError::NotListed {
                server: listing.server().to_owned(),
                tool: tool.to_owned(),
            })?;
        let description = definition
            .get("description")
            .and_then(Value::as_str)
            .map(cut_description)
            .unwrap_or_default();
        let pinned_entry = manifest
            .entry(listing.server(), tool)
            .cloned()
            .map(Box::new);
        let schema = definition
            .get("inputSchema")
            .filter(|schema| schema.is_object())
            .cloned()
            .unwrap_or_else(|| json!({"type": "object"}));
        let schema = model_schema(schema, pinned_entry.as_deref());
        let adapter = Self {
            hints: Hints::of(definition),
            pinned_entry,
            checked: Arc::new(AtomicU64::new(listing.changes())),
            client,
            tool: tool.to_owned(),
            name: tool.to_owned(),
            description,
            schema,
        };
        adapter.check(listing);
        Ok(adapter)
    }

    /// Check the pins of the pair against `listing` (issue #3057).
    ///
    /// A diff demotes the pair with [`Demotions::demote`]. No listing
    /// lifts a demotion: only a new pin does. A listing that is stale when
    /// it ends leaves the pair unchecked, so it still reads as top.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::OtherServer`] for a listing of another
    /// server. It checks nothing then.
    pub fn recheck(&self, listing: &Listing) -> Result<(), AdapterError> {
        if listing.server() != self.client.server() {
            return Err(AdapterError::OtherServer {
                client: self.client.server().to_owned(),
                listing: listing.server().to_owned(),
            });
        }
        self.check(listing);
        Ok(())
    }

    /// List the tools again if a change came after the last check, and
    /// check the pins (issue #3057).
    ///
    /// The client serves its last listing when no change came after it, so
    /// many adapters of one server share one listing.
    ///
    /// # Errors
    ///
    /// Returns the [`ImportError`] of the listing. The pair then stays
    /// unchecked, so it still reads as top.
    pub async fn refresh(&self, bounds: &Bounds) -> Result<(), ImportError> {
        let listing = self.client.tools(bounds).await?;
        self.check(&listing);
        Ok(())
    }

    /// Check the pins against `listing`, a listing of the server of the
    /// client.
    ///
    /// The demotion comes before the new count, so a reader never sees the
    /// pair as checked before its demotion.
    fn check(&self, listing: &Listing) {
        if let Some(entry) = &self.pinned_entry {
            let inverse = entry
                .inverse()
                .and_then(|inverse| listing.definition(inverse.tool()));
            let checked = listing
                .definition(&self.tool)
                .map_or(Err(PinError::ForwardMissing), |forward| {
                    entry.check_definitions(forward, inverse)
                });
            if let Err(err) = checked {
                self.demotions().demote(entry, Drift::Definition(err));
            }
        }
        self.checked.fetch_max(listing.changes(), Ordering::AcqRel);
    }

    /// The demoted pairs of the client.
    fn demotions(&self) -> &Demotions {
        self.client.demotions()
    }

    /// Whether a change came after the newest listing that checked the
    /// pins. A stale pair reads as top until [`refresh`](Self::refresh).
    #[must_use]
    pub fn is_stale(&self) -> bool {
        self.checked.load(Ordering::Acquire) != self.client.list_changes().count()
    }

    /// Demote the pair of this adapter for `cause`: the one call of
    /// [`Demotions::demote`] with the entry of the adapter.
    ///
    /// Returns `false` when the manifest holds no entry of the pair, or
    /// when the pair is already demoted.
    #[must_use = "it returns whether the pair was not demoted before"]
    pub fn demote(&self, cause: Drift) -> bool {
        self.pinned_entry
            .as_deref()
            .is_some_and(|entry| self.demotions().demote(entry, cause))
    }

    /// Why the pair is demoted, or `None` when it is not.
    #[must_use]
    pub fn demotion(&self) -> Option<Drift> {
        self.pinned_entry
            .as_deref()
            .and_then(|entry| self.demotions().demotion(entry))
    }

    /// The adapter with the model name `name`. The server still gets its
    /// own tool name.
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// The adapter as a shared tool, for
    /// [`AgentHarness::tool`](crate::harness::AgentHarness::tool).
    #[must_use]
    pub fn shared(self) -> Arc<dyn Tool> {
        Arc::new(self)
    }

    /// The server of the tool.
    #[must_use]
    pub fn server(&self) -> &str {
        self.client.server()
    }

    /// The name of the tool on the server.
    #[must_use]
    pub fn tool(&self) -> &str {
        &self.tool
    }

    /// The hints that the server sent.
    #[must_use]
    pub const fn hints(&self) -> Hints {
        self.hints
    }

    /// The entry that applies, or `None` when the tool gates as top.
    ///
    /// Every path that reads the entry reads it here: the class, the
    /// flags and the trusted R basis. So a stale or demoted pair reads as
    /// top on each of them. The entry applies when the manifest holds one,
    /// no change came after its check, and the pair is not demoted.
    #[must_use]
    pub fn entry(&self) -> Option<&Entry> {
        let entry = self.pinned_entry.as_deref()?;
        if self.is_stale() || self.demotions().is_demoted(entry) {
            return None;
        }
        Some(entry)
    }

    /// The tool key of the entry that applies, or `None` when the tool gates
    /// as top (issue #3058).
    ///
    /// The key is [`mcp_key`] of the server, the tool on the server and the
    /// live entry digest. An `mcp` waiver matches only this key. So a stale
    /// or demoted pair, and a pair with no entry, match no waiver. A new pin
    /// has a new digest, so a waiver of the old pin voids. An alias keeps
    /// the key of its pair.
    #[must_use]
    pub fn key(&self) -> Option<String> {
        self.entry()
            .map(|entry| mcp_key(self.server(), &self.tool, entry.entry_digest()))
    }

    /// Why the entry of the pair does not apply, when a live definition was
    /// off its pin. A pair that an undo demoted has no pin error, and
    /// [`demotion`](Self::demotion) gives its cause (issue #3062).
    #[must_use]
    pub fn pin_error(&self) -> Option<PinError> {
        match self.demotion()? {
            Drift::Definition(err) => Some(err),
            Drift::Undo(_) => None,
        }
    }

    /// The digest of the manifest entry of the pair, whether or not it
    /// applies (issue #3062). An undo reads it to find the pair that the
    /// forward call recorded. It grants nothing.
    pub(crate) fn pinned_digest(&self) -> Option<&str> {
        self.pinned_entry.as_deref().map(Entry::entry_digest)
    }

    /// The digest of the entry that applies, or `None` when the tool gates
    /// as top (issue #3061).
    ///
    /// The model-turn activity records it with the class of the call. It
    /// reads through [`entry`](Self::entry), so a stale or demoted pair has
    /// none.
    #[must_use]
    pub fn entry_digest(&self) -> Option<&str> {
        self.entry().map(Entry::entry_digest)
    }

    /// Fill the harness params of `input`, then call the tool on the
    /// server.
    ///
    /// The fill reads the manifest entry of the pair even while the pair
    /// is stale or demoted. It grants nothing: it only refuses a model value
    /// and sends a value of the harness. So a drift never lets the model aim
    /// the call. The refusal comes first, so a refused call sends no
    /// listing either.
    ///
    /// The transport then says whether the principal must connect an
    /// account (issue #3060). That is the only place where the adapter asks
    /// for an authorization, and it comes before the send. An answer of the
    /// server that asks for one is a failure after the send, so it maps as
    /// [`failure`](Self::failure) maps any other (R8).
    ///
    /// A pinned pair that is stale is checked again before the send (issue
    /// #3057). The activity read the class of this call before the call, so
    /// the check does not change that class. A diff demotes the pair for
    /// the next turn. An unchanged pair applies its entry again at the next
    /// turn. A failed listing leaves the pair stale, and the call still
    /// goes.
    ///
    /// A call on the effect route carries the entry digest that its turn
    /// recorded (issue #3061). The adapter compares it with its live entry
    /// after the recheck, and refuses the send when they differ. Then the
    /// decision read another entry, or the pair drifted. So the bound and
    /// the inverse of the call are not the ones that the decision saw.
    async fn send(&self, input: Value, ctx: &ToolContext) -> Result<Sent, AgentError> {
        let filled = fill(self.pinned_entry.as_deref(), input, ctx)?;
        let bounds = Bounds::of(ctx);
        if let Some(request) = self
            .client
            .authorization(ctx.principal.as_ref(), &bounds)
            .await?
        {
            return Err(AgentError::authorization_required(request));
        }
        if self.pinned_entry.is_some()
            && self.is_stale()
            && let Err(err) = self.refresh(&bounds).await
        {
            tracing::warn!(
                server = self.client.server(),
                tool = %self.tool,
                error = %err,
                "the pins of an imported MCP tool could not be checked again",
            );
        }
        if let Some(recorded) = ctx.entry_digest.as_deref()
            && self.entry_digest() != Some(recorded)
        {
            return Err(AgentError::refused(format!(
                "the manifest entry of the MCP tool {} changed after the decision; \
                 call the tool again",
                self.tool
            ))
            .not_sent());
        }
        let answer = match self
            .client
            .call_tool(&self.tool, filled.arguments, &bounds)
            .await
        {
            Ok(answer) => answer,
            Err(err) => return Err(self.failure(err)),
        };
        // An `isError` result is an error of the tool run, so the tool ran.
        // It stays `Tool` under every entry, `trusts_refusal` included.
        if answer.is_error {
            let text = error_text(&answer.result);
            return Err(AgentError::new(
                ErrorKind::Tool,
                format!("the MCP tool {} reported an error: {text}", self.tool),
            ));
        }
        Ok(Sent {
            output: answer.result,
            precondition: filled.precondition,
        })
    }

    /// The error of a call that the client could not complete (issue
    /// #3060).
    ///
    /// The server is untrusted, so its error code proves nothing by itself.
    /// A server error is [`ErrorKind::Tool`], never `Refused`, and the
    /// activity records an unknown outcome. Only an entry that applies and
    /// trusts a refusal reads a code of [`REFUSAL_CODES`] as `Refused`. A
    /// stale or demoted pair applies no entry, so it trusts nothing. A
    /// request that the client did not send maps as `From<ImportError>`
    /// does: `Refused`, with the mark of a refusal before the send.
    fn failure(&self, err: ImportError) -> AgentError {
        if let ImportError::Server { code, .. } = &err
            && REFUSAL_CODES.contains(code)
            && self.entry().is_some_and(Entry::trusts_refusal)
        {
            return AgentError::refused(format!(
                "the MCP tool {} refused the call: {err}",
                self.tool
            ));
        }
        err.into()
    }

    /// The scope and the class of the tool.
    fn cell(&self) -> (ToolEffect, Reversibility) {
        self.entry().map_or(
            (ToolEffect::External, Reversibility::Irreversible),
            |entry| {
                granted(
                    entry.scope(),
                    entry.class(),
                    entry.inverse().is_some(),
                    self.hints,
                )
            },
        )
    }
}

/// The scope and the class of an entry that grants `scope` and `class`,
/// after the cap of O25 and the server `hints`.
///
/// - The class is `Residue` at best, because MCP is never `Clean`. A class
///   that this binary does not know reads as `Irreversible`.
/// - A grant below `Irreversible` with no inverse reads as `Irreversible`,
///   because nothing compensates it.
/// - `openWorldHint: true` raises the scope to `External`.
/// - `readOnlyHint: false` or `destructiveHint: true` raises a scope below
///   `Write` to `Write`. Both say that the tool changes data.
/// - No hint lowers the scope, and no hint changes the class. MCP defines
///   `destructiveHint` apart from compensation, so a destructive call can
///   still be compensable.
#[must_use]
pub fn granted(
    scope: ToolEffect,
    class: Reversibility,
    inverse: bool,
    hints: Hints,
) -> (ToolEffect, Reversibility) {
    let class = match class {
        Reversibility::Clean | Reversibility::Residue if inverse => Reversibility::Residue,
        Reversibility::Clean
        | Reversibility::Residue
        | Reversibility::Irreversible
        | Reversibility::Unknown => Reversibility::Irreversible,
    };
    let mut scope = scope;
    if hints.read_only == Some(false) || hints.destructive == Some(true) {
        scope = scope.max(ToolEffect::Write);
    }
    if hints.open_world == Some(true) {
        scope = ToolEffect::External;
    }
    (scope, class)
}

/// Whether `tool` is an adapter whose entry applies: the sealed pinned
/// value.
///
/// The check reads the concrete type of `tool`. A wrapper that holds an
/// adapter is another type, so it is not pinned.
#[must_use]
pub fn pinned(tool: &dyn Tool) -> bool {
    imported(tool).is_some_and(|adapter| adapter.entry().is_some())
}

/// The adapter that `tool` is, or `None` for any other tool.
///
/// The check reads the concrete type of `tool`, as [`pinned`] does. A
/// wrapper that holds an adapter is another type, so it is compiled-in
/// code of the operator and reads as a native tool.
#[must_use]
pub fn imported(tool: &dyn Tool) -> Option<&McpTool> {
    let any: &dyn Any = tool;
    any.downcast_ref::<McpTool>()
}

/// The digest of the entry that applies to `tool`, when `tool` is an
/// adapter whose entry applies (issue #3061). Any other tool has none.
///
/// The check reads the concrete type of `tool`, as [`pinned`] does.
#[must_use]
pub fn live_entry_digest(tool: &dyn Tool) -> Option<&str> {
    imported(tool).and_then(McpTool::entry_digest)
}

/// `text` cut to at most [`MAX_DESCRIPTION`] bytes, on a char boundary.
fn cut_description(text: &str) -> String {
    cut(text, MAX_DESCRIPTION)
}

/// `text` cut to at most `max` bytes, on a char boundary.
fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end).unwrap_or_default().to_owned()
}

/// The text parts of the `content` of an `isError` result, cut.
fn error_text(result: &Value) -> String {
    let mut text = String::new();
    let parts = result.get("content").and_then(Value::as_array);
    for part in parts.into_iter().flatten() {
        if let Some(line) = part.get("text").and_then(Value::as_str) {
            if !text.is_empty() {
                text.push('\n');
            }
            text.push_str(line);
        }
        if text.len() > MAX_ERROR_TEXT {
            break;
        }
    }
    cut(&text, MAX_ERROR_TEXT)
}

impl Tool for McpTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn input_schema(&self) -> Value {
        self.schema.clone()
    }

    /// Call the tool on the server.
    ///
    /// A success returns the whole `CallToolResult`. An `isError` result is
    /// [`ErrorKind::Tool`], because the call may have acted. A server error
    /// is `Tool` too, unless the entry trusts a refusal and the code is in
    /// [`REFUSAL_CODES`] (issue #3060). A request that was never sent is
    /// [`ErrorKind::Refused`].
    ///
    /// The transport may ask for an authorization before the send. No
    /// answer of the server asks for one (R8).
    ///
    /// The harness fills the key and precondition params of the entry
    /// (issue #3059). A model value for either one is
    /// [`ErrorKind::Refused`], before the send.
    ///
    /// A server can change a definition after any check, the send
    /// included. So a pin binds the definition that a check saw, never the
    /// code that the server runs.
    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(async move { self.send(input, ctx).await.map(|sent| sent.output) })
    }

    /// Call the tool as [`execute`](Tool::execute) does, and echo the
    /// precondition that the call carried (issue #3059).
    ///
    /// The echo names the precondition that the adapter put in the
    /// precondition param of the entry. It proves the wiring only: the
    /// server is untrusted, so the echo never proves that the server
    /// applied the precondition. A call that carried none echoes none, so
    /// the effect route records a missing echo for a sent precondition.
    /// The adapter returns no undo token.
    fn execute_effect<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        Box::pin(async move {
            let sent = self.send(input, ctx).await?;
            let executed = Executed::new(sent.output);
            Ok(match sent.precondition {
                Some(precondition) => executed.with_precondition_echo(precondition),
                None => executed,
            })
        })
    }

    fn effect(&self) -> ToolEffect {
        self.cell().0
    }

    fn reversibility(&self) -> Reversibility {
        self.cell().1
    }

    /// The `idempotent` flag of the entry. With no entry it is `false`. A
    /// server hint never sets it.
    fn idempotent(&self) -> bool {
        self.entry().is_some_and(Entry::idempotent)
    }

    /// The `retriable` flag of the entry. With no entry it is `false`.
    fn retriable(&self) -> bool {
        self.entry().is_some_and(Entry::retriable)
    }

    /// The `reconciles` flag of the entry. With no entry it is `false`, and
    /// `idempotent` does not imply it.
    ///
    /// The reconcile is the default of [`Tool`]: an idempotent tool runs
    /// the call again, and any other tool answers `Unknowable`. Neither
    /// answer is `NotLanded`.
    fn reconciles(&self) -> bool {
        self.entry().is_some_and(Entry::reconciles)
    }
}
