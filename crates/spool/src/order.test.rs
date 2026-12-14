//! The shared decisions, at their edges.

use super::*;

fn waiting(sequence: u64, group: &str, not_before: u64) -> Waiting<u64> {
    Waiting {
        sequence,
        group: group.to_string(),
        not_before,
        handle: sequence,
    }
}

/// WHY: a claim takes each key's head, never a later entry of a key, and
/// of the heads the oldest; a blocked key and a head not yet due hold
/// their key back.
#[test]
fn a_claim_takes_the_oldest_head_of_a_key_free_to_go() {
    let all = || {
        vec![
            waiting(5, "a", 0),
            waiting(2, "a", 0),
            waiting(3, "b", 0),
            waiting(4, "", 0),
        ]
    };
    assert_eq!(next(all(), &BTreeSet::new(), 0), Some(2));
    let blocked = BTreeSet::from(["a".to_string()]);
    assert_eq!(next(all(), &blocked, 0), Some(3));
    let mut later = all();
    later[1].not_before = 10;
    assert_eq!(next(later, &BTreeSet::new(), 9), Some(3));
    let mut due = all();
    due[1].not_before = 10;
    assert_eq!(next(due, &BTreeSet::new(), 10), Some(2));
    assert_eq!(next::<u64>(Vec::new(), &BTreeSet::new(), 0), None);
}

/// WHY: each settle's effect, per guarantee: only `Unconfirmed` differs.
#[test]
fn a_settle_does_what_its_guarantee_says() {
    for guarantee in [Guarantee::AtLeastOnce, Guarantee::AtMostOnce] {
        assert_eq!(
            action(guarantee, Settle::Handled),
            Action::Spend(Settled::Spent)
        );
        assert_eq!(
            action(
                guarantee,
                Settle::Held {
                    after: Some(Duration::from_secs(1))
                }
            ),
            Action::Hold(Some(Duration::from_secs(1)))
        );
        assert_eq!(action(guarantee, Settle::DeadLettered), Action::Dead);
    }
    assert_eq!(
        action(Guarantee::AtMostOnce, Settle::Unconfirmed),
        Action::Spend(Settled::SpentUnconfirmed)
    );
    assert_eq!(
        action(Guarantee::AtLeastOnce, Settle::Unconfirmed),
        Action::Hold(None)
    );
}

/// WHY: times before the epoch, and holds past the end of a u64, stay in
/// range rather than wrapping (which would claim at once, or never).
#[test]
fn times_saturate() {
    assert_eq!(nanos(UNIX_EPOCH - Duration::from_secs(1)), 0);
    assert_eq!(nanos(time_of(12)), 12);
    assert_eq!(not_before(5, None), 0);
    assert_eq!(not_before(5, Some(Duration::from_nanos(7))), 12);
    assert_eq!(
        not_before(u64::MAX - 1, Some(Duration::from_secs(1))),
        u64::MAX
    );
    assert_eq!(not_before(0, Some(Duration::MAX)), u64::MAX);
}

/// WHY: exactly once is refused, typed; the others are kept as asked.
#[test]
fn only_exactly_once_is_unsupported() {
    assert_eq!(supported(Guarantee::AtMostOnce), Ok(Guarantee::AtMostOnce));
    assert_eq!(
        supported(Guarantee::AtLeastOnce),
        Ok(Guarantee::AtLeastOnce)
    );
    assert_eq!(
        supported(Guarantee::ExactlyOnce),
        Err(QueueError::Unsupported {
            guarantee: "exactly-once".to_string()
        })
    );
}
