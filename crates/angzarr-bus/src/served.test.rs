//! What a bus served: how many items its handlers returned handled, and
//! each failure, named by subscription, stream and sequence.

use super::*;
use angzarr_proto::v1::{Cover, Uuid};
use coded_diagnostic::Report as Cause;

fn failed(subscription: &str, sequence: Option<u64>) -> Failed {
    Failed {
        subscription: subscription.to_string(),
        stream: Cover {
            aggregate: "mutant".to_string(),
            root: Some(Uuid::from_bytes([2; 16])),
            edition: None,
        },
        sequence,
        cause: Cause::new("angzarr-bus-test-failed"),
        status: None,
        outcome: Outcome::Held,
    }
}

fn unread() -> Unstarted {
    Unstarted::MarksUnread {
        subscription: "projector".to_string(),
        ext_err_txt: "angzarr-ports-store-unavailable".to_string(),
    }
}

/// Why: an error is a code and args, never English, and its en-US message
/// uses exactly its args: the catalog is checked against every variant.
#[test]
fn an_unstarted_subscription_is_its_code_and_args_with_its_message() {
    assert_eq!(
        unread().to_string(),
        "angzarr-bus-marks-unread subscription=projector \
         ext_err_txt=angzarr-ports-store-unavailable"
    );
    let (name, text) = crate::EN_US;
    assert_eq!(name, "angzarr-bus");
    let overflowed = Unstarted::CursorOverflowed {
        subscription: "projector".to_string(),
    };
    assert_eq!(
        overflowed.to_string(),
        "angzarr-bus-cursor-overflowed subscription=projector"
    );
    let mut samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> =
        vec![Box::new(unread()), Box::new(overflowed)];
    samples.extend(anomalies().map(|a| Box::new(a) as Box<dyn coded_diagnostic::Diagnostic>));
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}

/// One anomaly of each kind, on stream `mutant/<root>`.
fn anomalies() -> [Anomaly; 3] {
    let of = |kind| Anomaly {
        subscription: "projector".to_string(),
        stream: failed("projector", None).stream,
        kind,
    };
    [
        of(Anomalous::Unmoved {
            sequence: 4,
            mark: 4,
        }),
        of(Anomalous::Behind {
            recorded: 5,
            mark: 2,
        }),
        of(Anomalous::Ahead { mark: 9, head: 5 }),
    ]
}

/// Why (decision 14.172 as amended): an anomaly is reported outward, to a
/// host's log and its metrics by code, so each kind is its own stable code
/// and its args name the subscription, the stream and both marks; never
/// English.
#[test]
fn an_anomaly_is_its_kinds_code_and_args() {
    let root = Uuid::from_bytes([2; 16]).to_string();
    let shown = anomalies().map(|anomaly| anomaly.to_string());
    assert_eq!(
        shown,
        [
            format!("angzarr-bus-mark-unmoved subscription=projector stream=mutant/{root} sequence=4 mark=4"),
            format!("angzarr-bus-mark-behind subscription=projector stream=mutant/{root} recorded=5 mark=2"),
            format!("angzarr-bus-mark-ahead subscription=projector stream=mutant/{root} mark=9 head=5"),
        ]
    );
}

/// Why: an anomaly is told, not tallied: a serve with only anomalies is
/// empty (nothing was handled or failed), so a drain's quiet is unmoved.
#[test]
fn an_anomaly_is_not_kept_in_what_a_serve_served() {
    let mut served = Served::new();
    for anomaly in &anomalies() {
        served.record(&Report::Anomaly(anomaly));
    }
    assert_eq!(served, Served::new());
}

/// Why: a subscription kept from starting is part of what a serve tells:
/// it is kept, in order, and a serve with one is not empty.
#[test]
fn an_unstarted_subscription_is_kept_and_makes_the_serve_not_empty() {
    let mut served = Served::new();
    served.record(&Report::Unstarted(&unread()));
    assert_eq!(served.unstarted(), [unread()]);
    assert_eq!(served.handled(), 0);
    assert!(served.failures().is_empty());
    assert!(!served.is_empty());
}

#[test]
fn nothing_served_is_nothing_handled_and_no_failure() {
    let served = Served::new();
    assert_eq!(served.handled(), 0);
    assert!(served.failures().is_empty());
    assert!(served.unstarted().is_empty());
    assert!(served.is_empty());
    assert_eq!(served, Served::default());
}

#[test]
fn what_is_served_adds_up() {
    let mut served = Served::new();
    served.add_handled(2);
    served.add_handled(3);
    served.push(failed("runner", Some(4)));
    served.push(failed("fan-in", None));
    assert_eq!(served.handled(), 5);
    assert!(!served.is_empty());
    assert_eq!(
        served.failures(),
        [failed("runner", Some(4)), failed("fan-in", None)]
    );
}

#[test]
fn a_failure_alone_is_something_served() {
    let mut served = Served::new();
    served.push(failed("runner", Some(0)));
    assert!(!served.is_empty());
    let mut served = Served::new();
    served.add_handled(1);
    assert!(!served.is_empty());
}

fn cover() -> Cover {
    Cover {
        aggregate: "mutant".to_string(),
        root: Some(Uuid::from_bytes([2; 16])),
        edition: None,
    }
}

#[test]
fn test_recording_a_handled_report_counts_one_handled() {
    let mut served = Served::new();
    let stream = cover();
    let report = Report::Handled {
        subscription: "probe",
        stream: &stream,
        sequence: 4,
    };
    served.record(&report);
    served.record(&report);
    assert_eq!(served.handled(), 2);
    assert!(served.failures().is_empty());
}

#[test]
fn test_recording_a_failed_report_keeps_the_failure_in_order() {
    let mut served = Served::new();
    let (first, second) = (failed("a", Some(1)), failed("b", None));
    served.record(&Report::Failed(&first));
    served.record(&Report::Failed(&second));
    assert_eq!(served.handled(), 0);
    assert_eq!(served.failures(), [first, second]);
}

/// Why: a stream held under a retry policy that never gives up (the
/// default) fails again at every retry for as long as it is held, and a
/// host keeps one tally for the life of its process: a tally that kept
/// every one would grow without bound. An item's first held failures are
/// kept, the rest counted; what became of it in the end (passed,
/// dead-lettered) is kept, and so is every other item's failure. Held
/// again after its end (its stream repaired), it is counted anew.
#[test]
fn an_items_holds_past_the_first_few_are_counted_not_kept() {
    let mut served = Served::new();
    let held = failed("runner", Some(4));
    for _ in 0..1000 {
        served.record(&Report::Failed(&held));
    }
    let kept = Served::HELD_KEPT;
    assert_eq!(served.failures(), vec![held.clone(); kept]);
    assert_eq!(served.repeated(), 1000 - kept as u64, "the rest counted");
    let passed = Failed {
        outcome: Outcome::Passed,
        ..held.clone()
    };
    served.record(&Report::Failed(&passed));
    let other = failed("runner", Some(5));
    served.push(other.clone());
    assert_eq!(
        served.failures()[kept..],
        [passed, other],
        "its end kept, and another item's failure"
    );
    served.push(held.clone());
    assert_eq!(
        served.failures().last(),
        Some(&held),
        "held anew after its end"
    );
    assert_eq!(served.repeated(), 1000 - kept as u64);
    for _ in 1..kept {
        served.push(held.clone());
    }
    let handled = Report::Handled {
        subscription: "runner",
        stream: &held.stream,
        sequence: 4,
    };
    served.record(&handled);
    let before = served.failures().len();
    served.push(held.clone());
    assert_eq!(
        served.failures().len(),
        before + 1,
        "held anew once handled"
    );
    assert_eq!(
        served.repeated(),
        1000 - kept as u64,
        "nothing more counted"
    );
}
