//! A workflow table that serves each stored DAG name.
//!
//! A stored DAG named `sweep` runs as the workflow type
//! `harvest_stored_dag@sweep`. One handler, `harvest_stored_dag`, runs every
//! such type. So each stored DAG name gets its own schedule row, its own run
//! list and its own limits, and a new name needs no new registration.
//!
//! [`WorkflowTable`] is the map of the registered workflows. A lookup of a
//! stored DAG type finds the `harvest_stored_dag` entry when no entry has the
//! whole name. Other names resolve only to themselves.

use std::collections::HashMap;
use std::ops::{Deref, DerefMut};

/// The workflow type that runs every stored DAG.
pub const STORED_DAG_WORKFLOW: &str = "harvest_stored_dag";

/// The text between [`STORED_DAG_WORKFLOW`] and a stored DAG name in a
/// workflow type.
pub const STORED_DAG_TYPE_PREFIX: &str = "harvest_stored_dag@";

/// The workflow type of the stored DAG `name`.
#[must_use]
pub fn stored_dag_workflow_type(name: &str) -> String {
    format!("{STORED_DAG_TYPE_PREFIX}{name}")
}

/// The stored DAG name in a workflow type, or `None` for another type.
///
/// An empty name is not a stored DAG type.
#[must_use]
pub fn stored_dag_name(workflow_type: &str) -> Option<&str> {
    workflow_type
        .strip_prefix(STORED_DAG_TYPE_PREFIX)
        .filter(|name| !name.is_empty())
}

/// The registered name that serves `workflow_type`: the type itself, or
/// [`STORED_DAG_WORKFLOW`] for a stored DAG type.
#[must_use]
pub fn handler_name(workflow_type: &str) -> &str {
    if stored_dag_name(workflow_type).is_some() {
        STORED_DAG_WORKFLOW
    } else {
        workflow_type
    }
}

/// The registered workflows, keyed by name.
///
/// The table reads like a `HashMap`. Only [`WorkflowTable::get`] and
/// [`WorkflowTable::contains_key`] differ: they also resolve a stored DAG
/// type (see [`handler_name`]).
#[derive(Debug, Clone)]
pub struct WorkflowTable<V>(HashMap<String, V>);

impl<V> WorkflowTable<V> {
    /// An empty table.
    #[must_use]
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    /// The entry that serves `workflow_type`.
    #[must_use]
    pub fn get(&self, workflow_type: &str) -> Option<&V> {
        self.0.get(workflow_type).or_else(|| {
            let base = handler_name(workflow_type);
            if base.len() == workflow_type.len() {
                None
            } else {
                self.0.get(base)
            }
        })
    }

    /// Whether an entry serves `workflow_type`.
    #[must_use]
    pub fn contains_key(&self, workflow_type: &str) -> bool {
        self.get(workflow_type).is_some()
    }

    /// The map, without the stored DAG lookup.
    #[must_use]
    pub const fn as_map(&self) -> &HashMap<String, V> {
        &self.0
    }

    /// The map, without the stored DAG lookup.
    #[must_use]
    pub fn into_map(self) -> HashMap<String, V> {
        self.0
    }
}

impl<V> Default for WorkflowTable<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> Deref for WorkflowTable<V> {
    type Target = HashMap<String, V>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<V> DerefMut for WorkflowTable<V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<V> From<HashMap<String, V>> for WorkflowTable<V> {
    fn from(map: HashMap<String, V>) -> Self {
        Self(map)
    }
}

impl<V> FromIterator<(String, V)> for WorkflowTable<V> {
    fn from_iter<I: IntoIterator<Item = (String, V)>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl<'a, V> IntoIterator for &'a WorkflowTable<V> {
    type Item = (&'a String, &'a V);
    type IntoIter = std::collections::hash_map::Iter<'a, String, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> WorkflowTable<u8> {
        [
            (STORED_DAG_WORKFLOW.to_owned(), 1),
            ("orders".to_owned(), 2),
            ("harvest_stored_dag@pinned".to_owned(), 3),
        ]
        .into_iter()
        .collect()
    }

    #[test]
    fn a_stored_dag_type_resolves_to_the_trampoline() {
        let t = table();
        assert_eq!(t.get("harvest_stored_dag@sweep"), Some(&1));
        assert!(t.contains_key("harvest_stored_dag@sweep"));
    }

    #[test]
    fn an_exact_entry_wins_over_the_trampoline() {
        assert_eq!(table().get("harvest_stored_dag@pinned"), Some(&3));
    }

    #[test]
    fn other_names_resolve_only_to_themselves() {
        let t = table();
        assert_eq!(t.get("orders"), Some(&2));
        assert_eq!(t.get("orders@x"), None);
        assert_eq!(t.get("harvest_stored_dag@"), None);
        assert_eq!(t.get("missing"), None);
    }

    #[test]
    fn no_trampoline_means_no_stored_dag_types() {
        let t: WorkflowTable<u8> = std::iter::once(("orders".to_owned(), 2)).collect();
        assert_eq!(t.get("harvest_stored_dag@sweep"), None);
    }

    #[test]
    fn names_parse_both_ways() {
        assert_eq!(
            stored_dag_workflow_type("sweep"),
            "harvest_stored_dag@sweep"
        );
        assert_eq!(stored_dag_name("harvest_stored_dag@sweep"), Some("sweep"));
        assert_eq!(stored_dag_name("harvest_stored_dag@"), None);
        assert_eq!(stored_dag_name("harvest_stored_dag"), None);
        assert_eq!(handler_name("harvest_stored_dag@a@b"), STORED_DAG_WORKFLOW);
        assert_eq!(handler_name("orders"), "orders");
    }
}
