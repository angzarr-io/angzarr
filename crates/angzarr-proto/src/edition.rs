//! The edition rule (ruling 417): no edition is known, so whatever names one is
//! refused, before anything is read, recorded or run.

use crate::v1::Cover;

impl Cover {
    /// The edition this names, which nobody knows: whoever is handed it refuses
    /// it, INVALID_ARGUMENT. `None` for main, the unset edition; the empty name
    /// is an unknown edition as any other.
    pub fn unknown_edition(&self) -> Option<&str> {
        self.edition.as_deref()
    }
}

#[cfg(test)]
#[path = "edition.test.rs"]
mod tests;
