//! What the store ports' own types answer, beyond the conformance suite.

/// Why: a replay's outcome is stored and exported by its name, and only a
/// replay that landed (APPLIED or DUPLICATE) releases its letter's hold
/// and stops it counting (decisions 14.162 and 14.165). A name read back
/// as another outcome would record a failed replay as applied; a FAILED
/// or PENDING replay taken as landed would release a stream still owed.
#[test]
fn each_replay_outcome_is_read_back_by_its_name_and_only_applied_or_duplicate_landed() {
    use crate::ReplayOutcome;
    for outcome in ReplayOutcome::ALL {
        assert_eq!(ReplayOutcome::named(outcome.name()), Some(outcome));
        assert!(outcome.name().starts_with("REPLAY_OUTCOME_"));
    }
    assert_eq!(ReplayOutcome::named("REPLAY_OUTCOME_UNSPECIFIED"), None);
    let landed: Vec<_> = (ReplayOutcome::ALL.into_iter())
        .filter(|o| o.landed())
        .collect();
    assert_eq!(landed, [ReplayOutcome::Applied, ReplayOutcome::Duplicate]);
}
