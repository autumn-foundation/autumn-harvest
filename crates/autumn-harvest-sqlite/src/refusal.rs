//! One option that this backend refuses.
//!
//! Each refusal site keeps a table of these. The site refuses through the
//! table, and the parity guard reads the same table. So the guard sees each
//! refusal that the code makes.

/// One refused option of a `T`: its name, a hint, and the test.
pub(crate) struct Refusal<T> {
    /// The stable name of the option, such as `concurrency`.
    pub(crate) feature: &'static str,
    /// The supported alternative, or why none exists.
    pub(crate) hint: &'static str,
    /// Whether `T` sets the option.
    pub(crate) refused: fn(&T) -> bool,
}

impl<T> Refusal<T> {
    /// A refusal with no hint.
    pub(crate) const fn new(feature: &'static str, refused: fn(&T) -> bool) -> Self {
        Self {
            feature,
            hint: "",
            refused,
        }
    }

    /// This refusal with `hint`.
    pub(crate) const fn hint(self, hint: &'static str) -> Self {
        Self { hint, ..self }
    }
}

/// The first refusal of `table` that `value` meets.
pub(crate) fn first<'t, T>(table: &'t [Refusal<T>], value: &T) -> Option<&'t Refusal<T>> {
    table.iter().find(|refusal| (refusal.refused)(value))
}
