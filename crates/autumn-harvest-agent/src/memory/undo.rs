//! The compensation of a memory edit under its legacy key (issue #3051).
//!
//! Section 5.5 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. The memory store keeps its legacy [`EditKey`] in v1, because its
//! dedupe depends on it. A crash re-run on a new worker must match a write
//! that an old worker made. So the compensation looks up an entry by that
//! key, never by the effect key of the call.
//!
//! - A tracked edit stamps its legacy key on each entry that it writes, in
//!   [`MemoryBlock::writers`]. The undo of an `add` removes only an entry
//!   that carries the key. The text alone is no guard, because an earlier
//!   run can hold the same text.
//! - An `add` of text that is already there changes nothing. Its change is
//!   [`MemoryChange::Unchanged`], and its undo gives `AlreadyRestored`.
//! - A `replace` and a `remove` keep the old entry: its text, its flow
//!   labels, its writer and its place. The undo puts them back, because an
//!   edit must never drop a label.
//! - A tracked `replace` onto the text of another entry is refused. The
//!   writer of an entry is keyed by its text, so the edit would take the
//!   writer of the other entry. Its undo could then leave an effect behind.
//! - A clear of the scope moves its generation on. The undo of a `replace`
//!   or a `remove` then gives `Conflict`, so it never brings back text that
//!   a reset or an erasure removed.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::{EditKey, MemoryBlock, MemoryOp, apply_labelled_op, check_fits, find_unique};
use crate::error::AgentError;
use crate::reversibility::CompensationStatus;

/// One entry as an edit found it before it changed it (issue #3051).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MemoryEntry {
    /// The text of the entry.
    pub text: String,
    /// The flow labels of the entry.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub labels: BTreeSet<String>,
    /// The legacy key of the edit that wrote the entry, if a tracked edit
    /// wrote it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
    /// The place of the entry in its block.
    #[serde(default)]
    pub index: usize,
}

/// What one tracked edit changed (issue #3051).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MemoryChange {
    /// The `add` appended its text.
    Appended,
    /// The `add` found its text already there, and changed no entry.
    Unchanged,
    /// The `replace` changed this entry.
    Replaced {
        /// The entry before the edit.
        old: MemoryEntry,
    },
    /// The `remove` deleted this entry.
    Removed {
        /// The entry before the edit.
        old: MemoryEntry,
    },
    /// A change that this binary does not know. Its undo does nothing.
    #[serde(other)]
    Unknown,
}

/// The undo of one tracked edit, as its token holds it (issue #3051).
///
/// It sits in the token of the forward call, which is payload data, so an
/// erasure of the run reaches the old text. It holds no key: the undo
/// recomputes the legacy key from the forward call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct MemoryUndo {
    /// The label of the block that the edit changed.
    pub block: String,
    /// The generation of the scope at the edit. `None` for a store that
    /// keeps no generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// What the edit changed.
    pub change: MemoryChange,
}

impl MemoryUndo {
    /// The undo of `change` to the block `block` at `generation`.
    #[must_use]
    pub fn new(block: impl Into<String>, generation: Option<u64>, change: MemoryChange) -> Self {
        Self {
            block: block.into(),
            generation,
            change,
        }
    }
}

/// The result of a tracked edit (issue #3051).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Tracked {
    /// The block after the edit.
    pub block: MemoryBlock,
    /// The undo of the edit. `None` when the store cannot tell what the
    /// edit changed, so the call keeps no token.
    pub undo: Option<MemoryUndo>,
}

impl Tracked {
    /// The result `block`, with the undo `undo`.
    #[must_use]
    pub const fn new(block: MemoryBlock, undo: Option<MemoryUndo>) -> Self {
        Self { block, undo }
    }
}

/// The result of the undo of one edit (issue #3051).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MemoryUndone {
    /// The undo put the state before the edit back.
    Restored,
    /// No part of the edit is left, so the undo changed nothing.
    AlreadyRestored,
    /// The scope changed in a way that the undo must not overwrite. It
    /// changed nothing.
    Conflict,
}

impl From<MemoryUndone> for CompensationStatus {
    fn from(undone: MemoryUndone) -> Self {
        match undone {
            MemoryUndone::Restored => Self::Restored,
            MemoryUndone::AlreadyRestored => Self::AlreadyRestored,
            MemoryUndone::Conflict => Self::Conflict,
        }
    }
}

/// Apply `op` to `block` with the labels `labels`, as
/// [`apply_labelled_op`] does, and stamp the legacy key `writer` on the
/// entry that it writes (issue #3051). Returns what the edit changed.
///
/// # Errors
///
/// The errors of [`apply_labelled_op`], and a `Refused` error for a
/// `replace` onto the text of another entry. The block is then unchanged.
pub fn apply_tracked_op(
    block: &mut MemoryBlock,
    op: &MemoryOp,
    labels: &BTreeSet<String>,
    writer: &EditKey,
) -> Result<MemoryChange, AgentError> {
    let change = match op {
        MemoryOp::Add { text, .. } => {
            let text = text.trim();
            if block.entries.iter().any(|entry| entry == text) {
                MemoryChange::Unchanged
            } else {
                MemoryChange::Appended
            }
        }
        MemoryOp::Replace { old, text, .. } => {
            let index = find_unique(block, old)?;
            let text = text.trim();
            let collides = block
                .entries
                .iter()
                .enumerate()
                .any(|(at, entry)| at != index && entry == text);
            if collides {
                return Err(AgentError::refused(format!(
                    "the new text is already an entry of block {}; remove the old entry instead",
                    block.label
                )));
            }
            MemoryChange::Replaced {
                old: entry_at(block, index),
            }
        }
        MemoryOp::Remove { old, .. } => MemoryChange::Removed {
            old: entry_at(block, find_unique(block, old)?),
        },
    };
    apply_labelled_op(block, op, labels)?;
    if let (
        MemoryChange::Appended | MemoryChange::Replaced { .. },
        MemoryOp::Add { text, .. } | MemoryOp::Replace { text, .. },
    ) = (&change, op)
    {
        block
            .writers
            .insert(text.trim().to_owned(), writer.as_str().to_owned());
    }
    Ok(change)
}

/// The change of a tracked edit whose key `op` already applied, for a
/// re-run (issue #3051).
///
/// `appended` is what the first run of an `add` stored with its key. A key
/// that an old worker or an untracked write stored has none, so the change
/// is unknown. The first run of a `replace` or a `remove` kept the old
/// entry only in its token, so a re-run of one is unknown too. An unknown
/// change keeps no token, which fails closed.
#[must_use]
pub const fn rerun_change(op: &MemoryOp, appended: Option<bool>) -> Option<MemoryChange> {
    match (op, appended) {
        (MemoryOp::Add { .. }, Some(true)) => Some(MemoryChange::Appended),
        (MemoryOp::Add { .. }, Some(false)) => Some(MemoryChange::Unchanged),
        _ => None,
    }
}

/// Whether a tracked edit with `change` stores that it appended, for a
/// re-run. Only an `add` stores it.
#[must_use]
pub const fn appended(change: &MemoryChange) -> Option<bool> {
    match change {
        MemoryChange::Appended => Some(true),
        MemoryChange::Unchanged => Some(false),
        MemoryChange::Replaced { .. } | MemoryChange::Removed { .. } | MemoryChange::Unknown => {
            None
        }
    }
}

/// Undo the tracked edit `undo` of the call with the legacy key `writer`
/// on `blocks`, at the scope generation `generation` (issue #3051).
///
/// - An `Appended` undo removes the entry that carries `writer`. With no
///   such entry, no part of the edit is left.
/// - A `Replaced` undo puts the old entry back in place of the entry that
///   carries `writer`.
/// - A `Removed` undo puts the old entry back at its place. A block that
///   holds its text already changes nothing.
/// - A `Replaced` or `Removed` undo after a clear gives `Conflict`. So
///   does an old entry that no longer fits the size limit, and an unknown
///   block or change.
/// - A `Replaced` undo whose old text another entry holds gives
///   `Conflict`, so no two entries share one writer key.
#[must_use]
pub fn undo_op(
    blocks: &mut [MemoryBlock],
    undo: &MemoryUndo,
    writer: &EditKey,
    generation: Option<u64>,
) -> MemoryUndone {
    let Some(block) = blocks.iter_mut().find(|block| block.label == undo.block) else {
        return MemoryUndone::Conflict;
    };
    let cleared = undo
        .generation
        .zip(generation)
        .is_some_and(|(then, now)| then != now);
    match &undo.change {
        MemoryChange::Unchanged => MemoryUndone::AlreadyRestored,
        MemoryChange::Appended => match written_by(block, writer) {
            Some(index) => {
                let text = block.entries.remove(index);
                forget(block, &text);
                MemoryUndone::Restored
            }
            None => MemoryUndone::AlreadyRestored,
        },
        MemoryChange::Replaced { .. } | MemoryChange::Removed { .. } if cleared => {
            MemoryUndone::Conflict
        }
        MemoryChange::Replaced { old } => {
            let Some(index) = written_by(block, writer) else {
                return MemoryUndone::AlreadyRestored;
            };
            // A newer entry with the old text would share its writer key, so
            // a later undo of that entry could leave it behind.
            let taken = block
                .entries
                .iter()
                .enumerate()
                .any(|(at, entry)| at != index && *entry == old.text);
            if taken || check_fits(block, Some(index), &old.text).is_err() {
                return MemoryUndone::Conflict;
            }
            let Some(slot) = block.entries.get_mut(index) else {
                return MemoryUndone::Conflict;
            };
            let new = std::mem::replace(slot, old.text.clone());
            forget(block, &new);
            put_back(block, old);
            MemoryUndone::Restored
        }
        MemoryChange::Removed { old } => {
            if block.entries.contains(&old.text) {
                return MemoryUndone::AlreadyRestored;
            }
            if check_fits(block, None, &old.text).is_err() {
                return MemoryUndone::Conflict;
            }
            let index = old.index.min(block.entries.len());
            block.entries.insert(index, old.text.clone());
            put_back(block, old);
            MemoryUndone::Restored
        }
        MemoryChange::Unknown => MemoryUndone::Conflict,
    }
}

/// The entry at `index` of `block`, with its labels and its writer.
fn entry_at(block: &MemoryBlock, index: usize) -> MemoryEntry {
    let text = block.entries.get(index).cloned().unwrap_or_default();
    MemoryEntry {
        labels: block.labels.get(&text).cloned().unwrap_or_default(),
        writer: block.writers.get(&text).cloned(),
        text,
        index,
    }
}

/// The place of the entry that the legacy key `writer` wrote.
fn written_by(block: &MemoryBlock, writer: &EditKey) -> Option<usize> {
    block.entries.iter().position(|entry| {
        block
            .writers
            .get(entry)
            .is_some_and(|key| key == writer.as_str())
    })
}

/// Drop the labels and the writer of `text` when no entry holds it.
fn forget(block: &mut MemoryBlock, text: &str) {
    if !block.entries.iter().any(|entry| entry == text) {
        block.labels.remove(text);
        block.writers.remove(text);
    }
}

/// Give the restored entry `old` its labels and its writer back. A label
/// of another entry with the same text stays.
fn put_back(block: &mut MemoryBlock, old: &MemoryEntry) {
    if !old.labels.is_empty() {
        block
            .labels
            .entry(old.text.clone())
            .or_default()
            .extend(old.labels.iter().cloned());
    }
    match &old.writer {
        Some(writer) => {
            block.writers.insert(old.text.clone(), writer.clone());
        }
        None => {
            block.writers.remove(&old.text);
        }
    }
}

#[cfg(test)]
#[path = "undo_tests.rs"]
mod tests;
