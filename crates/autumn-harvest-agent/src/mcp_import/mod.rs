//! Imported MCP tools: the operator manifest (issue #3054) and the client
//! (issue #3055).
//!
//! Phase 4 of issue #2972 imports the tools of an MCP server. The server is
//! untrusted, so its hints can only raise the class of a tool. Only an
//! operator entry lowers one. `docs/design/DESIGN-2972-4-mcp.md` holds the
//! rules, in sections 3, 5.1 and 6.
//!
//! - [`Manifest`] holds the operator entries, keyed `(server, tool)`. It
//!   comes from operator config ([`Manifest::from_json`]) or operator code
//!   ([`Manifest::load`]). No database table holds it (O26).
//! - [`Manifest::load`] refuses an entry that could aim an inverse at an
//!   object that the forward did not touch. These are a constant, model
//!   text, a free param, an unconfirmed `$.result` target and a wider
//!   inverse. It also
//!   refuses a `Clean` grant, because MCP is never `Clean` (O25).
//! - Each entry pins the canonical digests of its forward and inverse
//!   definitions. [`Entry::check_definitions`] compares a live definition
//!   with its pin. [`Entry::entry_digest`] hashes the whole entry, so a
//!   waiver or a demotion keyed by it ends when the entry changes.
//! - The module [`canonical`] defines the canonical form of a definition.
//! - [`McpImportClient`] lists and calls the tools of one server over an
//!   [`ImportTransport`]. It returns raw definitions, so a pin check hashes
//!   what the server sent. A fault after the send is an unknown outcome,
//!   never a success. `notifications/tools/list_changed` marks the last
//!   listing stale ([`ListChanges`]).

pub mod canonical;
pub mod client;
mod manifest;

pub use client::{
    Bounds, CallResult, ImportError, ImportTransport, ListChanges, Listing, ListingFault,
    McpImportClient, NotSent, TransportFault, UnknownFault,
};
pub use manifest::{
    Entry, EntryConfig, InverseConfig, InverseEntry, MODEL_TEXT_ROOTS, Manifest, ManifestConfig,
    ManifestError, PinError, Pointer, Refusal, Source,
};

#[cfg(test)]
mod fake_server;
#[cfg(test)]
mod tests;
