//! Tests of [`ExternalStash`] against a plain `VecDeque` (issue #2346).

use super::external_stash::{ExternalStash, StashEntry};
use proptest::prelude::*;
use std::collections::VecDeque;

/// A stash entry. The tag tells two entries with one id apart.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    id: u8,
    tag: u16,
    open: bool,
}

impl StashEntry for Entry {
    type Id = u8;

    fn id(&self) -> u8 {
        self.id
    }
}

/// One stash call. The ids come from a small pool, so they repeat.
#[derive(Debug, Clone)]
enum Step {
    Push(u8),
    /// Closes the first entry with the id.
    CloseFirst(u8),
    /// Closes the first open entry with the id.
    CloseFirstOpen(u8),
    /// Removes the first entry with the id.
    RemoveId(u8),
    /// Removes the first entry whose tag has this remainder mod 3, as a
    /// match by target does.
    RemoveTag(u16),
    Contains(u8),
}

fn step() -> impl Strategy<Value = Step> {
    let id = || 0..4_u8;
    prop_oneof![
        4 => id().prop_map(Step::Push),
        1 => id().prop_map(Step::CloseFirst),
        1 => id().prop_map(Step::CloseFirstOpen),
        2 => id().prop_map(Step::RemoveId),
        2 => (0..3_u16).prop_map(Step::RemoveTag),
        1 => id().prop_map(Step::Contains),
    ]
}

/// Closes `entry` and returns its tag.
fn close(entry: &mut Entry) -> u16 {
    entry.open = false;
    entry.tag
}

proptest! {
    /// Under any order of calls, the stash gives the result of a plain
    /// search, and it keeps the same entries in the same order.
    #[test]
    fn the_stash_matches_a_plain_search(steps in proptest::collection::vec(step(), 1..200)) {
        let mut stash = ExternalStash::new();
        let mut model: VecDeque<Entry> = VecDeque::new();
        let mut next_tag = 0;
        for step in steps {
            let (got, want) = match step {
                Step::Push(id) => {
                    next_tag += 1;
                    let entry = Entry { id, tag: next_tag, open: true };
                    stash.push_back(entry.clone());
                    model.push_back(entry);
                    (None, None)
                }
                Step::CloseFirst(id) => (
                    stash.first_mut(id, |_| true).map(close),
                    model.iter_mut().find(|e| e.id == id).map(close),
                ),
                Step::CloseFirstOpen(id) => (
                    stash.first_mut(id, |e| e.open).map(close),
                    model.iter_mut().find(|e| e.id == id && e.open).map(close),
                ),
                Step::RemoveId(id) => (
                    stash.remove_first(|e| e.id == id).map(|e| e.tag),
                    model
                        .iter()
                        .position(|e| e.id == id)
                        .and_then(|at| model.remove(at))
                        .map(|e| e.tag),
                ),
                Step::RemoveTag(rest) => (
                    stash.remove_first(|e| e.tag % 3 == rest).map(|e| e.tag),
                    model
                        .iter()
                        .position(|e| e.tag % 3 == rest)
                        .and_then(|at| model.remove(at))
                        .map(|e| e.tag),
                ),
                Step::Contains(id) => (
                    stash.contains(id).then_some(0),
                    model.iter().any(|e| e.id == id).then_some(0),
                ),
            };
            prop_assert_eq!(got, want);
            prop_assert_eq!(stash.len(), model.len());
            prop_assert_eq!(stash.is_empty(), model.is_empty());
            prop_assert_eq!(format!("{stash:?}"), format!("{model:?}"));
            for (at, entry) in model.iter().enumerate() {
                prop_assert_eq!(&stash[at], entry);
            }
        }
    }
}

/// After a remove in the middle, the position guess misses, and the
/// binary search finds the entry.
#[test]
fn a_search_after_a_middle_remove_finds_the_entry() {
    let mut stash = ExternalStash::new();
    for (id, tag) in [(1, 1), (2, 2), (3, 3), (4, 4)] {
        stash.push_back(Entry {
            id,
            tag,
            open: true,
        });
    }
    assert_eq!(stash.remove_first(|e| e.id == 2).map(|e| e.tag), Some(2));
    assert_eq!(stash.first_mut(4, |_| true).map(|e| e.tag), Some(4));
    assert_eq!(stash.first_mut(1, |_| true).map(|e| e.tag), Some(1));
    assert_eq!(stash.first_mut(2, |_| true), None);
    assert!(!stash.contains(2));
}

/// A remove of the first entry of a repeated id moves the first entry
/// of that id to the next one.
#[test]
fn a_repeated_id_keeps_its_next_entry_after_a_remove() {
    let mut stash = ExternalStash::new();
    for (id, tag) in [(7, 1), (8, 2), (7, 3), (7, 4)] {
        stash.push_back(Entry {
            id,
            tag,
            open: true,
        });
    }
    assert_eq!(stash.remove_first(|e| e.id == 7).map(|e| e.tag), Some(1));
    assert_eq!(stash.first_mut(7, |_| true).map(|e| e.tag), Some(3));
    assert_eq!(stash.remove_first(|e| e.tag == 4).map(|e| e.tag), Some(4));
    assert_eq!(stash.first_mut(7, |_| true).map(|e| e.tag), Some(3));
    assert_eq!(stash.remove_first(|e| e.id == 7).map(|e| e.tag), Some(3));
    assert!(!stash.contains(7));
    assert!(stash.contains(8));
}
