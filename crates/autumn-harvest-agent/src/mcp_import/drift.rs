//! The drift of an imported pair (issue #3057).
//!
//! A server can change a definition after the operator pinned it. Section
//! 5.1 of `docs/design/DESIGN-2972-4-mcp.md` demotes such a pair to
//! `(External, Irreversible)` until a new pin.
//!
//! - [`Demotions`] holds the demoted pairs of a client. Its one call,
//!   [`Demotions::demote`], demotes a pair. A recheck that finds a diff
//!   calls it, and so can any later check that finds a pair untrue.
//! - A demotion is keyed by the identity of its entry: the server, the tool
//!   and the entry digest (lesson f of phase 4). A new pin changes the entry
//!   digest, so a new pin is a new key, and the old key stays demoted.
//! - No call clears a demotion. Only a new pin ends it, because a server
//!   that changed a definition once can change it again.
//! - No database table holds a demotion (O26). A restart forgets it, so the
//!   first listing after a restart checks both digests again.
//! - An undo that does not match the entry of its forward, or whose inverse
//!   fails, demotes the pair too (issue #3062, [`Drift::Undo`]).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::manifest::{Entry, PinError};

/// Why a pair is demoted.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Drift {
    /// A live definition is off its pin, or the server no longer lists it.
    Definition(PinError),
    /// An undo of a call of the pair found the pair untrue (issue #3062).
    Undo(UndoFault),
}

impl std::fmt::Display for Drift {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Definition(err) => write!(f, "{err}"),
            Self::Undo(fault) => write!(f, "{fault}"),
        }
    }
}

/// How an undo found its pair untrue (issue #3062).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UndoFault {
    /// The undo token names an entry other than the entry that the forward
    /// call recorded.
    Mismatch,
    /// The inverse call failed, so the inverse of the entry did not take the
    /// effect back.
    Failed,
    /// The key readback gave another target than the result of the forward
    /// (issue #3063). The server named a target that its own read by the
    /// forward key does not confirm (R28).
    Unconfirmed,
}

impl std::fmt::Display for UndoFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Mismatch => "an undo token names another entry than its forward call",
            Self::Failed => "the inverse call of an undo failed",
            Self::Unconfirmed => "the key readback of an undo gave another target",
        })
    }
}

/// The identity of one entry: its server, its tool and its entry digest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Pair {
    server: String,
    tool: String,
    entry_digest: String,
}

impl Pair {
    fn of(entry: &Entry) -> Self {
        Self {
            server: entry.server().to_owned(),
            tool: entry.tool().to_owned(),
            entry_digest: entry.entry_digest().to_owned(),
        }
    }
}

/// The demoted pairs of a client, each with the first cause found.
///
/// Clone it to share it. The clones share one set. Each
/// [`McpImportClient`](super::McpImportClient) holds one, and its clones
/// share it. Give one set to two clients with
/// [`McpImportClient::with_demotions`](super::McpImportClient::with_demotions).
#[derive(Debug, Clone, Default)]
pub struct Demotions(Arc<Mutex<BTreeMap<Pair, Drift>>>);

impl Demotions {
    /// An empty set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn set(&self) -> std::sync::MutexGuard<'_, BTreeMap<Pair, Drift>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Demote the pair of `entry` for `cause`. This is the one call that
    /// demotes a pair.
    ///
    /// The pair then reads as `(External, Irreversible)` with no flag,
    /// until an entry with a new digest pins it again. A pair that is
    /// already demoted keeps its first cause. Returns `true` when the pair
    /// was not demoted before.
    pub fn demote(&self, entry: &Entry, cause: Drift) -> bool {
        let mut set = self.set();
        let pair = Pair::of(entry);
        if set.contains_key(&pair) {
            return false;
        }
        tracing::warn!(
            server = entry.server(),
            tool = entry.tool(),
            entry_digest = entry.entry_digest(),
            %cause,
            "an imported MCP tool is demoted until a new pin",
        );
        set.insert(pair, cause);
        true
    }

    /// The cause of the demotion of the pair of `entry`, or `None` when the
    /// pair is not demoted.
    #[must_use]
    pub fn demotion(&self, entry: &Entry) -> Option<Drift> {
        self.set().get(&Pair::of(entry)).cloned()
    }

    /// Whether the pair of `entry` is demoted.
    #[must_use]
    pub fn is_demoted(&self, entry: &Entry) -> bool {
        self.set().contains_key(&Pair::of(entry))
    }

    /// The count of demoted pairs.
    #[must_use]
    pub fn len(&self) -> usize {
        self.set().len()
    }

    /// Whether no pair is demoted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set().is_empty()
    }
}
