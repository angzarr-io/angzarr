//! The default caps are part of the contract a runtime's caller relies on:
//! a changed default changes which stale commands are judged and how often
//! a raced command is re-run.

use super::*;

/// pipeline.md §5: a window of up to a thousand events is judged by
/// default.
#[test]
fn the_default_window_is_a_thousand_events() {
    assert_eq!(DEFAULT_WINDOW_CAP, 1000);
}

/// Decision 14.84: ten runs of a raced command, the first included.
#[test]
fn the_default_race_cap_is_ten_runs() {
    assert_eq!(DEFAULT_RACE_RUNS.get(), 10);
}
