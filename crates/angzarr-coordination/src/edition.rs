//! The edition-ended skip (the owner's ruling Q4): a fact refused because
//! its edition has ended settles its step, skipped, and its chain goes on.

use angzarr_proto::v1::AngzarrReason;

/// Whether a fact refused under the reason key `reason` settles its step,
/// skipped: `ANGZARR_REASON_EDITION_ENDED`, its stream's edition has ended,
/// so no retry can land it and holding its source would hold it forever.
/// Any other refusal is the runtime's to settle or hold.
pub fn skips_fact(reason: &str) -> bool {
    reason == AngzarrReason::EditionEnded.as_str_name()
}

#[cfg(test)]
#[path = "edition.test.rs"]
mod tests;
