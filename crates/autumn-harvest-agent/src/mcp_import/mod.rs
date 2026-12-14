//! Imported MCP tools.
//!
//! This module holds the operator manifest (issue #3054), the client (issue
//! #3055) and the adapter (issue #3056). It also holds the drift of a pair
//! (issue #3057), the filled params (issue #3059) and the failure map (issue
//! #3060). The recorded entry digest is issue #3061, the undo check is
//! issue #3062, and the proof of an inverse target is issue #3063.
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
//! - [`McpTool`] is the [`Tool`](crate::tool::Tool) of one `(server, tool)`
//!   pair. With no entry it is `(External, Irreversible)`, not retriable,
//!   with no flag. A server hint only raises it. An entry whose pins match
//!   sets its class, `Residue` at best, and its flags. Such an adapter is a
//!   trusted basis for R ([`pinned`]).
//! - The adapter checks the pins again at each first list and after each
//!   `tools/list_changed`. A diff demotes the pair to
//!   `(External, Irreversible)` until a new pin. [`Demotions::demote`] is
//!   the one call that demotes a pair, keyed `(server, tool, entry_digest)`.
//! - The adapter fills the key and precondition params of an entry, and it
//!   refuses a model value for them before the send ([`fill`]).
//! - The adapter maps each server error and each `isError` result to
//!   `ErrorKind::Tool`, so the outcome is unknown (issue #3060). Only an
//!   entry with `trusts_refusal` reads a code of [`REFUSAL_CODES`] as
//!   `Refused`. Only the transport asks for an authorization, before the
//!   send.
//! - The model-turn activity records the entry digest of an imported call
//!   with its class ([`live_entry_digest`], issue #3061). The workflow
//!   copies it into the request, so a replay never reads the live manifest.
//!   The adapter refuses the send when its live entry has another digest.
//! - An undo checks the recorded digest, the digest of its token and the
//!   live digest before its inverse (issue #3062). A mismatch or a failed
//!   inverse demotes the recorded pair ([`UndoFault`]).
//! - The adapter admits an inverse only with a proof ([`Proof`], issue
//!   #3063). A classify read captures the prior state before the forward,
//!   so a no-op mints a token that discards nothing ([`proof::no_op`]). A readback by the forward key confirms each
//!   `$.result` target before the inverse. Without a proof, the forward
//!   gates as `Irreversible` and its undo is `Unsupported`.

pub mod adapter;
pub mod canonical;
pub mod client;
pub mod drift;
pub mod fill;
mod manifest;
pub mod proof;
pub(crate) mod undo;

pub use adapter::{
    AdapterError, Hints, MAX_DESCRIPTION, McpTool, REFUSAL_CODES, granted, imported,
    live_entry_digest, pinned,
};
pub use client::{
    Bounds, CallResult, ImportError, ImportTransport, ListChanges, Listing, ListingFault,
    McpImportClient, NotSent, TransportFault, UnknownFault,
};
pub use drift::{Demotions, Drift, UndoFault};
pub use fill::{FillError, Filled};
pub use manifest::{
    ClassifyConfig, ClassifyEntry, Entry, EntryConfig, InverseConfig, InverseEntry,
    MODEL_TEXT_ROOTS, Manifest, ManifestConfig, ManifestError, PinError, Pointer, Proof, ReadEntry,
    ReadbackConfig, Refusal, Source,
};

#[cfg(test)]
mod fake_server;
#[cfg(test)]
mod tests;
