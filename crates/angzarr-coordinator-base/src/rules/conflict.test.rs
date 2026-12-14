//! A conflict mode decides which stale commands are judged on their window
//! rather than refused: judged wrongly, a client's write lands on history it
//! never saw, or a safe one is refused.

use super::*;
use crate::rules::support::{names, pair, Declared};

const MODES: [ConflictMode; 3] = [
    ConflictMode::Unspecified,
    ConflictMode::AggregateHandles,
    ConflictMode::Commutative,
];

/// The mismatch, as a judgement.
fn mismatched(expected: u64, head: u64) -> Result<(), Verdict> {
    Err(mismatch(expected, head))
}

/// Decision 14.122: the mismatch names the expected sequence and the head,
/// so the client can tell how far behind or ahead it was.
#[test]
fn the_mismatch_names_the_expected_sequence_and_the_head() {
    assert_eq!(
        mismatch(3, 7),
        Verdict::of(
            AngzarrReason::ExpectedSequenceMismatch,
            [
                (args::EXPECTED, "3".to_string()),
                (args::ACTUAL, "7".to_string())
            ],
        )
    );
}

/// Every mode accepts the head itself.
#[test]
fn in_every_mode_the_head_is_accepted() {
    for mode in MODES {
        assert_eq!(judge(4, 4, mode, 1000), Ok(()), "{mode:?}");
    }
}

/// An expected sequence ahead of the head names history that does not
/// exist: the mismatch in every mode.
#[test]
fn in_every_mode_an_expected_sequence_ahead_of_the_head_is_the_mismatch() {
    for mode in MODES {
        assert_eq!(judge(5, 4, mode, 1000), mismatched(5, 4), "{mode:?}");
    }
}

/// STRICT (unspecified) accepts only the head: one behind is the mismatch.
#[test]
fn strict_refuses_a_stale_expected_sequence() {
    assert_eq!(
        judge(3, 4, ConflictMode::Unspecified, 1000),
        mismatched(3, 4)
    );
}

/// The other modes judge a stale command on its window, up to the cap and
/// no further: a window of exactly the cap is judged, one longer is the
/// mismatch, so the window read stays bounded.
#[test]
fn a_window_longer_than_the_cap_is_the_mismatch() {
    for mode in [ConflictMode::AggregateHandles, ConflictMode::Commutative] {
        assert_eq!(judge(2, 4, mode, 2), Ok(()), "{mode:?}");
        assert_eq!(judge(1, 4, mode, 2), mismatched(1, 4), "{mode:?}");
    }
}

/// Only COMMUTATIVE checks the window's pairs, and an empty window has none
/// to check.
#[test]
fn only_a_commutative_command_with_a_window_is_checked() {
    let declared = Declared::default();
    let window = names(&["W"]);
    let answered = names(&["A"]);
    for mode in [ConflictMode::Unspecified, ConflictMode::AggregateHandles] {
        assert_eq!(
            commuting(&declared, "agg", mode, &window, &answered),
            Ok(None)
        );
    }
    let empty: [String; 0] = [];
    assert_eq!(
        commuting(
            &declared,
            "agg",
            ConflictMode::Commutative,
            &empty,
            &answered
        ),
        Ok(None)
    );
}

/// Every pair of a window type and an answered type declared commuting:
/// accepted, the pairs checked returned for the runtime to log.
#[test]
fn a_commutative_answer_whose_every_pair_commutes_is_accepted() {
    let declared = Declared {
        commuting: vec![("W1", "A"), ("W2", "A")],
        ..Declared::default()
    };
    let checked = commuting(
        &declared,
        "agg",
        ConflictMode::Commutative,
        &names(&["W1", "W2"]),
        &names(&["A"]),
    );
    assert_eq!(checked, Ok(Some(vec![pair("W1", "A"), pair("W2", "A")])));
}

/// One pair not declared commuting: CONFLICT_NOT_COMMUTATIVE naming the
/// window's types and the answered ones.
#[test]
fn a_commutative_answer_with_a_pair_not_declared_is_refused() {
    let declared = Declared {
        commuting: vec![("W1", "A")],
        ..Declared::default()
    };
    let checked = commuting(
        &declared,
        "agg",
        ConflictMode::Commutative,
        &names(&["W1", "W2"]),
        &names(&["A", "B"]),
    );
    assert_eq!(
        checked,
        Err(Verdict::of(
            AngzarrReason::ConflictNotCommutative,
            [
                (args::WINDOW_EVENT_TYPES, "W1, W2".to_string()),
                (args::COMMAND_EVENT_TYPES, "A, B".to_string()),
            ],
        ))
    );
}

/// Pairs are another aggregate's declarations only if it declares them.
#[test]
fn pairs_are_judged_on_the_command_s_own_aggregate() {
    let declared = Declared {
        commuting: vec![("W", "A")],
        ..Declared::default()
    };
    let window = names(&["W"]);
    let answered = names(&["A"]);
    let mode = ConflictMode::Commutative;
    assert!(commuting(&declared, "other", mode, &window, &answered).is_err());
}

/// Each name once, first occurrence first: the verdict names each type
/// once.
#[test]
fn distinct_keeps_each_name_once_in_order() {
    assert_eq!(distinct(["b", "a", "b", "c", "a"]), names(&["b", "a", "c"]));
    assert!(distinct([]).is_empty());
}
