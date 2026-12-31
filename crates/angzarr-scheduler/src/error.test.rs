//! The errors' codes, args and messages.

use angzarr_embedded::coded_diagnostic::catalog;

use super::*;
use crate::EN_US;

/// This crate's own errors, each once.
fn own() -> Vec<SchedulerError> {
    vec![
        SchedulerError::AlarmWithoutName,
        SchedulerError::AlarmNameUnfit {
            bytes: 6_000,
            most: 1_024,
        },
        SchedulerError::AlarmWithoutTarget,
        SchedulerError::NotFired {
            aggregate: "order".to_string(),
            root: "01010101-0101-0101-0101-010101010101".to_string(),
            alarm_id: "payment".to_string(),
            cause: Report::of(&SchedulerError::AlarmWithoutName),
        },
        SchedulerError::List {
            list: "projector-scheduler-list".to_string(),
            cause: Report::of(&SchedulerError::AlarmWithoutName),
        },
    ]
}

/// Why: an operator reads the message, not the code: each error has one, under
/// this crate's name, that uses exactly its args, and there is none for an error
/// that no longer exists.
#[test]
fn every_error_has_its_message() {
    let (name, text) = EN_US;
    assert_eq!(name, "angzarr-scheduler");
    let boxed = |error| Box::new(error) as Box<dyn Diagnostic>;
    let own: Vec<_> = own().into_iter().map(boxed).collect();
    assert_eq!(catalog::check(name, text, &own), []);
}

/// Why: what the registry refuses with has a code and a message of its own: one of
/// the scheduler's in front of it would hide which component is registered twice.
#[test]
fn a_refusal_of_the_registrys_keeps_its_code() {
    let refused = Misconfigured::DuplicateComponent {
        component: "agg-scheduler".to_string(),
    };
    let error = SchedulerError::from(refused.clone());
    assert_eq!(error.code(), refused.code());
    assert_eq!(error.to_string(), refused.to_string());
}
