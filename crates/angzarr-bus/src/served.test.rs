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
    let samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = vec![Box::new(unread())];
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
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
