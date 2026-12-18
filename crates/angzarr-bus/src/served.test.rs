//! What a serve reports: a subscription kept from starting and an
//! anomaly, each a code and args.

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
