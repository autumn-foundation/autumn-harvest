//! Unit tests of the memory undo (issue #3051).

use std::collections::BTreeSet;

use super::{
    MemoryChange, MemoryUndo, MemoryUndone, appended, apply_tracked_op, rerun_change, undo_op,
};
use crate::memory::{EditKey, MemoryBlock, MemoryOp, apply_labelled_op};

fn block() -> MemoryBlock {
    MemoryBlock::new("memory", "notes", 40)
}

fn add(text: &str) -> MemoryOp {
    MemoryOp::Add {
        block: "memory".into(),
        text: text.into(),
    }
}

fn labels(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn undo(change: MemoryChange) -> MemoryUndo {
    MemoryUndo::new("memory", Some(0), change)
}

#[test]
fn a_tracked_add_stamps_its_writer_and_a_repeat_is_unchanged() {
    let mut b = block();
    let key = EditKey::new("r:1:a");
    let change = apply_tracked_op(&mut b, &add(" tea "), &BTreeSet::new(), &key).unwrap();
    assert_eq!(change, MemoryChange::Appended);
    assert_eq!(b.writers["tea"], "r:1:a");
    let other = EditKey::new("r:2:b");
    let again = apply_tracked_op(&mut b, &add("tea"), &BTreeSet::new(), &other).unwrap();
    assert_eq!(again, MemoryChange::Unchanged);
    assert_eq!(b.writers["tea"], "r:1:a", "a no-op keeps the first writer");
    assert_eq!(appended(&change), Some(true));
    assert_eq!(appended(&again), Some(false));
}

#[test]
fn a_failed_tracked_edit_changes_nothing() {
    let mut b = block();
    let key = EditKey::new("k");
    let remove = MemoryOp::Remove {
        block: "memory".into(),
        old: "milk".into(),
    };
    assert!(apply_tracked_op(&mut b, &remove, &BTreeSet::new(), &key).is_err());
    assert!(apply_tracked_op(&mut b, &add(&"x".repeat(41)), &BTreeSet::new(), &key).is_err());
    assert_eq!(b, block());
}

#[test]
fn an_appended_undo_removes_only_the_entry_of_its_writer() {
    let mut b = block();
    apply_labelled_op(&mut b, &add("coffee"), &labels(&["mail"])).unwrap();
    let key = EditKey::new("r:1:a");
    let change = apply_tracked_op(&mut b, &add("tea"), &labels(&["web"]), &key).unwrap();
    let mut blocks = vec![b];
    let other = EditKey::new("r:9:z");
    assert_eq!(
        undo_op(&mut blocks, &undo(change.clone()), &other, Some(0)),
        MemoryUndone::AlreadyRestored,
        "another key matches no entry"
    );
    assert_eq!(
        undo_op(&mut blocks, &undo(change.clone()), &key, Some(0)),
        MemoryUndone::Restored
    );
    assert_eq!(blocks[0].entries, ["coffee"]);
    assert!(!blocks[0].labels.contains_key("tea"));
    assert_eq!(blocks[0].writers.len(), 0);
    assert_eq!(
        undo_op(&mut blocks, &undo(change), &key, Some(0)),
        MemoryUndone::AlreadyRestored
    );
}

#[test]
fn a_replaced_undo_restores_the_text_labels_and_writer() {
    let mut b = block();
    let first = EditKey::new("r:0:x");
    apply_tracked_op(&mut b, &add("tea"), &labels(&["mail"]), &first).unwrap();
    let key = EditKey::new("r:1:a");
    let replace = MemoryOp::Replace {
        block: "memory".into(),
        old: "tea".into(),
        text: "green tea".into(),
    };
    let change = apply_tracked_op(&mut b, &replace, &labels(&["web"]), &key).unwrap();
    assert_eq!(b.writers["green tea"], "r:1:a");
    assert!(
        !b.writers.contains_key("tea"),
        "the old writer goes with its text"
    );
    let mut blocks = vec![b];
    assert_eq!(
        undo_op(&mut blocks, &undo(change), &key, Some(0)),
        MemoryUndone::Restored
    );
    let b = &blocks[0];
    assert_eq!(b.entries, ["tea"]);
    assert_eq!(b.labels["tea"], labels(&["mail"]));
    assert_eq!(b.writers["tea"], "r:0:x");
    assert!(!b.labels.contains_key("green tea"));
}

#[test]
fn a_removed_undo_goes_back_to_its_place_once() {
    let mut b = block();
    for text in ["a", "b", "c"] {
        apply_labelled_op(&mut b, &add(text), &labels(&["l"])).unwrap();
    }
    let key = EditKey::new("r:1:a");
    let remove = MemoryOp::Remove {
        block: "memory".into(),
        old: "b".into(),
    };
    let change = apply_tracked_op(&mut b, &remove, &BTreeSet::new(), &key).unwrap();
    let mut blocks = vec![b];
    assert_eq!(
        undo_op(&mut blocks, &undo(change.clone()), &key, Some(0)),
        MemoryUndone::Restored
    );
    assert_eq!(blocks[0].entries, ["a", "b", "c"]);
    assert_eq!(blocks[0].labels["b"], labels(&["l"]));
    assert_eq!(
        undo_op(&mut blocks, &undo(change), &key, Some(0)),
        MemoryUndone::AlreadyRestored
    );
}

#[test]
fn a_clear_a_full_block_or_an_unknown_change_is_a_conflict() {
    let mut b = block();
    apply_labelled_op(&mut b, &add("tea"), &BTreeSet::new()).unwrap();
    let key = EditKey::new("r:1:a");
    let remove = MemoryOp::Remove {
        block: "memory".into(),
        old: "tea".into(),
    };
    let change = apply_tracked_op(&mut b, &remove, &BTreeSet::new(), &key).unwrap();
    let mut blocks = vec![b.clone()];
    assert_eq!(
        undo_op(&mut blocks, &undo(change.clone()), &key, Some(1)),
        MemoryUndone::Conflict,
        "a clear moved the generation on"
    );
    assert_eq!(blocks[0].entries.len(), 0);

    apply_labelled_op(&mut blocks[0], &add(&"x".repeat(39)), &BTreeSet::new()).unwrap();
    assert_eq!(
        undo_op(&mut blocks, &undo(change.clone()), &key, Some(0)),
        MemoryUndone::Conflict,
        "the old entry no longer fits"
    );

    let mut blocks = vec![b];
    assert_eq!(
        undo_op(&mut blocks, &undo(MemoryChange::Unknown), &key, Some(0)),
        MemoryUndone::Conflict
    );
    let elsewhere = MemoryUndo::new("user", Some(0), change);
    assert_eq!(
        undo_op(&mut blocks, &elsewhere, &key, Some(0)),
        MemoryUndone::Conflict
    );
}

#[test]
fn a_rerun_knows_only_a_tracked_add() {
    assert_eq!(
        rerun_change(&add("t"), Some(true)),
        Some(MemoryChange::Appended)
    );
    assert_eq!(
        rerun_change(&add("t"), Some(false)),
        Some(MemoryChange::Unchanged)
    );
    assert_eq!(rerun_change(&add("t"), None), None, "an old worker write");
    let remove = MemoryOp::Remove {
        block: "memory".into(),
        old: "t".into(),
    };
    assert_eq!(rerun_change(&remove, Some(true)), None);
}

#[test]
fn an_untracked_edit_drops_the_writer_of_a_text_it_removes() {
    let mut b = block();
    let key = EditKey::new("r:1:a");
    apply_tracked_op(&mut b, &add("tea"), &BTreeSet::new(), &key).unwrap();
    let remove = MemoryOp::Remove {
        block: "memory".into(),
        old: "tea".into(),
    };
    apply_labelled_op(&mut b, &remove, &BTreeSet::new()).unwrap();
    assert_eq!(b.writers.len(), 0);
    apply_labelled_op(&mut b, &add("tea"), &BTreeSet::new()).unwrap();
    let mut blocks = vec![b];
    let change = MemoryChange::Appended;
    assert_eq!(
        undo_op(&mut blocks, &undo(change), &key, Some(0)),
        MemoryUndone::AlreadyRestored,
        "the entry of another writer stays"
    );
    assert_eq!(blocks[0].entries, ["tea"]);
}

#[test]
fn the_undo_round_trips_and_refuses_an_unknown_field() {
    let change = MemoryChange::Removed {
        old: super::MemoryEntry {
            text: "tea".into(),
            labels: labels(&["web"]),
            writer: None,
            index: 2,
        },
    };
    let undo = MemoryUndo::new("memory", Some(3), change);
    let wire = serde_json::to_value(&undo).unwrap();
    assert_eq!(
        wire,
        serde_json::json!({
            "block": "memory",
            "generation": 3,
            "change": {"kind": "removed", "old": {"text": "tea", "labels": ["web"], "index": 2}}
        })
    );
    assert_eq!(serde_json::from_value::<MemoryUndo>(wire).unwrap(), undo);
    let unknown = serde_json::json!({"block": "m", "change": {"kind": "moved"}, "extra": 1});
    assert!(serde_json::from_value::<MemoryUndo>(unknown).is_err());
    let later = serde_json::json!({"block": "m", "change": {"kind": "moved"}});
    assert_eq!(
        serde_json::from_value::<MemoryUndo>(later).unwrap().change,
        MemoryChange::Unknown
    );
}

#[test]
fn a_replace_onto_the_text_of_another_entry_is_refused_and_keeps_each_writer() {
    let mut b = block();
    apply_labelled_op(&mut b, &add("tea"), &BTreeSet::new()).unwrap();
    let k1 = EditKey::new("r:1:k1");
    let first = apply_tracked_op(&mut b, &add("milk"), &BTreeSet::new(), &k1).unwrap();
    let before = b.clone();
    let k2 = EditKey::new("r:1:k2");
    let replace = MemoryOp::Replace {
        block: "memory".into(),
        old: "tea".into(),
        text: "milk".into(),
    };
    let err = apply_tracked_op(&mut b, &replace, &BTreeSet::new(), &k2).unwrap_err();
    assert_eq!(err.kind(), crate::error::ErrorKind::Refused);
    assert_eq!(b, before, "a refused replace changes nothing");
    assert_eq!(b.writers["milk"], "r:1:k1");
    let mut blocks = vec![b];
    assert_eq!(
        undo_op(&mut blocks, &undo(first), &k1, Some(0)),
        MemoryUndone::Restored
    );
    assert_eq!(blocks[0].entries, vec!["tea".to_owned()]);
}

#[test]
fn a_replace_with_its_own_text_is_still_tracked() {
    let mut b = block();
    apply_labelled_op(&mut b, &add("tea"), &BTreeSet::new()).unwrap();
    let key = EditKey::new("r:1:k");
    let replace = MemoryOp::Replace {
        block: "memory".into(),
        old: "tea".into(),
        text: " tea ".into(),
    };
    let change = apply_tracked_op(&mut b, &replace, &BTreeSet::new(), &key).unwrap();
    assert!(matches!(change, MemoryChange::Replaced { .. }));
    assert_eq!(b.writers["tea"], "r:1:k");
}

#[test]
fn a_replaced_undo_onto_the_text_of_a_newer_entry_is_a_conflict() {
    let mut b = block();
    apply_labelled_op(&mut b, &add("tea"), &BTreeSet::new()).unwrap();
    let k1 = EditKey::new("r:1:k1");
    let replace = MemoryOp::Replace {
        block: "memory".into(),
        old: "tea".into(),
        text: "milk".into(),
    };
    let replaced = apply_tracked_op(&mut b, &replace, &BTreeSet::new(), &k1).unwrap();
    let k2 = EditKey::new("r:2:k2");
    let added = apply_tracked_op(&mut b, &add("tea"), &BTreeSet::new(), &k2).unwrap();
    let before = b.clone();
    let mut blocks = vec![b];
    assert_eq!(
        undo_op(&mut blocks, &undo(replaced), &k1, Some(0)),
        MemoryUndone::Conflict
    );
    assert_eq!(blocks[0], before, "a conflict changes nothing");
    assert_eq!(blocks[0].writers["tea"], "r:2:k2");
    assert_eq!(
        undo_op(&mut blocks, &undo(added), &k2, Some(0)),
        MemoryUndone::Restored
    );
    assert_eq!(blocks[0].entries, vec!["milk".to_owned()]);
}
