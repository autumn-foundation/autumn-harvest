//! The bounded `build_id` label (issue #1814).

use super::labels::BUILD_ID_LABEL_ESCAPE_PREFIX;
use super::labels::BUILD_ID_LABEL_NONE;
use super::labels::BUILD_ID_LABEL_OTHER;
use super::labels::MAX_BUILD_ID_LABEL_LEN;
use super::labels::MAX_BUILD_ID_LABELS;

/// A cap on the distinct `build_id` label values (issue #1814).
///
/// The cap admits the first `max` distinct build ids. A later build id gets
/// [`BUILD_ID_LABEL_OTHER`].
#[derive(Debug)]
pub struct BuildIdLabelCap {
    max: usize,
    admitted: std::sync::RwLock<std::collections::HashSet<Box<str>>>,
}

impl BuildIdLabelCap {
    /// Make a cap that admits `max` distinct build ids.
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self {
            max,
            admitted: std::sync::RwLock::default(),
        }
    }

    /// Return the label value for `raw`.
    ///
    /// An empty `raw` gets [`BUILD_ID_LABEL_NONE`]. A real build id that
    /// equals a sentinel, or starts with [`BUILD_ID_LABEL_ESCAPE_PREFIX`],
    /// gets that prefix added, so the encoding is one-to-one. A label longer
    /// than [`MAX_BUILD_ID_LABEL_LEN`] bytes gets [`BUILD_ID_LABEL_OTHER`].
    #[must_use]
    pub fn label<'a>(&self, raw: &'a str) -> std::borrow::Cow<'a, str> {
        use std::borrow::Cow;

        if raw.is_empty() {
            return Cow::Borrowed(BUILD_ID_LABEL_NONE);
        }
        let escape = raw == BUILD_ID_LABEL_NONE
            || raw == BUILD_ID_LABEL_OTHER
            || raw.starts_with(BUILD_ID_LABEL_ESCAPE_PREFIX);
        let label: Cow<'a, str> = if escape {
            Cow::Owned(format!("{BUILD_ID_LABEL_ESCAPE_PREFIX}{raw}"))
        } else {
            Cow::Borrowed(raw)
        };
        if label.len() > MAX_BUILD_ID_LABEL_LEN {
            return Cow::Borrowed(BUILD_ID_LABEL_OTHER);
        }
        let admitted = self
            .admitted
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(label.as_ref());
        if admitted {
            return label;
        }
        let mut set = self
            .admitted
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Check again under the write lock: another thread can admit the
        // label between the two locks.
        if set.contains(label.as_ref()) {
            return label;
        }
        if set.len() >= self.max {
            return Cow::Borrowed(BUILD_ID_LABEL_OTHER);
        }
        set.insert(label.as_ref().into());
        label
    }
}

/// Return the capped `build_id` label value for `raw` (issue #1814).
///
/// One process-wide [`BuildIdLabelCap`] of [`MAX_BUILD_ID_LABELS`] holds the
/// admitted values.
#[must_use]
pub fn build_id_label(raw: &str) -> std::borrow::Cow<'_, str> {
    static CAP: std::sync::LazyLock<BuildIdLabelCap> =
        std::sync::LazyLock::new(|| BuildIdLabelCap::new(MAX_BUILD_ID_LABELS));
    CAP.label(raw)
}
