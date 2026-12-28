use super::*;

/// Why: a full place stops the handler for every stream, so the word of it comes while
/// there is time to mend the streams that wait, and not before there is a reason.
#[test]
fn the_alert_comes_at_half() {
    let taken = [0, 49_999, 50_000, 100_000].map(|unanswered| half_taken(unanswered, 100_000));
    assert_eq!(taken, [false, false, true, true]);
}
