//! Only the edition-ended refusal skips a fact: any other refusal skipped
//! would lose a fact a retry or a fix could still land.

use super::*;

/// The owner's ruling Q4: a fact to an ended edition is skipped.
#[test]
fn a_fact_refused_for_its_ended_edition_is_skipped() {
    assert!(skips_fact(AngzarrReason::EditionEnded.as_str_name()));
}

/// A fact refused for another reason, its edition not forked among them,
/// is not skipped by this rule.
#[test]
fn a_fact_refused_for_another_reason_is_not_skipped() {
    assert!(!skips_fact(AngzarrReason::EditionNotForked.as_str_name()));
    assert!(!skips_fact(AngzarrReason::StoreUnavailable.as_str_name()));
    assert!(!skips_fact(""));
}
