//! The edition rule (ruling 417): no edition is known, so a message or a read
//! that names one is refused, before anything is read or recorded.

use angzarr_proto::v1::Cover;

/// The edition `cover` names, which nobody knows: whoever is handed `cover`
/// refuses it, INVALID_ARGUMENT. `None` for main, the unset edition; the empty
/// name is an unknown edition as any other.
pub fn unknown_edition(cover: &Cover) -> Option<&str> {
    cover.edition.as_deref()
}

#[cfg(test)]
#[path = "edition.test.rs"]
mod tests;
