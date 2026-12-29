//! The upload check of a stored DAG.

use std::collections::{BTreeSet, HashMap};

use crate::dag::DagDefinition;
use crate::dag_linter::{
    DagLinter, DagWarning, DuplicateNodeNameRule, ExcessiveParallelismRule, MissingRetryPolicyRule,
    MissingTimeoutRule,
};
use crate::info::ActivityInfo;

use super::StoredDagError;
use super::document::StoredDagDocument;

/// The most nodes in one level before the linter warns.
const PARALLELISM_WARNING: usize = 50;

/// The activity names that a document may use.
///
/// A stored DAG names its activities in data, so the compiler cannot check
/// them. The upload checks them against this catalog instead. A name that no
/// worker serves is an upload error, not a failed run.
///
/// The catalog is also the grant of a publisher: give a publisher a catalog
/// with only the activities that it may call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivityCatalog {
    names: BTreeSet<String>,
}

impl ActivityCatalog {
    /// A catalog of the activities that a worker registers.
    #[must_use]
    pub fn from_activity_infos(infos: &[ActivityInfo]) -> Self {
        Self::from_names(infos.iter().map(|info| info.name))
    }

    /// A catalog of these names, for example the active WASM activities.
    #[must_use]
    pub fn from_names<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            names: names.into_iter().map(Into::into).collect(),
        }
    }

    /// Add these names to the catalog.
    #[must_use]
    pub fn with_names<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.names.extend(names.into_iter().map(Into::into));
        self
    }

    /// True when the catalog has `name`.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.names.contains(name)
    }

    /// The names, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }
}

/// A document that passed [`check_document`].
///
/// Only [`check_document`] makes one, so its parts always agree: the store
/// can trust the name, the canonical JSON and the hash.
#[derive(Debug, Clone)]
pub struct CheckedDag {
    document: StoredDagDocument,
    canonical_json: String,
    hash: String,
    definition: DagDefinition,
    warnings: Vec<DagWarning>,
}

impl CheckedDag {
    /// The parsed document.
    #[must_use]
    pub const fn document(&self) -> &StoredDagDocument {
        &self.document
    }

    /// Its canonical JSON form. The store keeps this text.
    #[must_use]
    pub fn canonical_json(&self) -> &str {
        &self.canonical_json
    }

    /// The SHA-256 of the canonical form.
    #[must_use]
    pub fn hash(&self) -> &str {
        &self.hash
    }

    /// The built definition.
    #[must_use]
    pub const fn definition(&self) -> &DagDefinition {
        &self.definition
    }

    /// Findings of the DAG linter. They do not refuse the upload.
    #[must_use]
    pub fn warnings(&self) -> &[DagWarning] {
        &self.warnings
    }
}

/// The linter rules of an upload: a missing retry, a missing timeout, a
/// wide level and a repeated node name.
#[must_use]
pub fn default_linter() -> DagLinter {
    DagLinter::new()
        .with_rule(MissingRetryPolicyRule::new())
        .with_rule(MissingTimeoutRule::new())
        .with_rule(ExcessiveParallelismRule::new(PARALLELISM_WARNING))
        .with_rule(DuplicateNodeNameRule::new())
}

/// Check a JSON document for upload.
///
/// The check parses the text, builds the DAG with every check of
/// [`StoredDagDocument::compile`], and checks each activity and each
/// compensator against `catalog`. It then runs [`default_linter`]. A linter
/// finding is a warning, not an error.
///
/// # Errors
///
/// Returns the first problem as a [`StoredDagError`].
pub fn check_document(text: &str, catalog: &ActivityCatalog) -> Result<CheckedDag, StoredDagError> {
    let document = StoredDagDocument::from_json(text)?;
    let definition = document.compile()?;
    for task in &document.tasks {
        let node = task.node_name().unwrap_or_default();
        let names = task.activity.iter().chain(task.compensate.iter());
        for activity in names {
            if !catalog.contains(activity) {
                return Err(StoredDagError::UnknownActivity {
                    node: node.to_string(),
                    activity: activity.clone(),
                });
            }
        }
    }
    let warnings = default_linter().analyze(&definition, &HashMap::new());
    let canonical_json = document.canonical_json()?;
    let hash = super::document::hash_text(&canonical_json);
    Ok(CheckedDag {
        document,
        canonical_json,
        hash,
        definition,
        warnings,
    })
}
