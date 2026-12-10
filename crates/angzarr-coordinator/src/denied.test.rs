use coded_diagnostic::Diagnostic;

use super::*;

/// Every variant has the audit log's stable reason, its own code, and the
/// args it names.
#[test]
fn each_denial_has_its_reason_code_and_args() {
    let hidden = Hidden {
        aggregate: "player".to_string(),
        arrival: Arrival::Ip,
        reach: Reach::None,
    };
    let cases = [
        (
            Denied::NotExposed(hidden),
            "not_exposed",
            "angzarr-coordinator-denied-not-exposed",
            3,
        ),
        (
            Denied::TypeNotAllowed {
                type_url: "x/Y".to_string(),
            },
            "type_not_allowed",
            "angzarr-coordinator-denied-type-not-allowed",
            1,
        ),
        (
            Denied::BodyKindNotAllowed { kind: "fact" },
            "body_kind_not_allowed",
            "angzarr-coordinator-denied-body-kind-not-allowed",
            1,
        ),
        (
            Denied::NotOwner {
                aggregate: "d".to_string(),
            },
            "not_owner",
            "angzarr-coordinator-denied-not-owner",
            1,
        ),
        (
            Denied::SelectionNotAllowed {
                operation: "subscribe",
            },
            "selection_not_allowed",
            "angzarr-coordinator-denied-selection-not-allowed",
            1,
        ),
        (
            Denied::AdminNotAllowed {
                operation: "end_edition",
            },
            "admin_not_allowed",
            "angzarr-coordinator-denied-admin-not-allowed",
            1,
        ),
    ];
    for (denied, reason, code, args) in cases {
        assert_eq!(denied.reason(), reason);
        assert_eq!(denied.code(), code);
        assert_eq!(denied.args().len(), args, "{code}");
    }
}

/// A denial names what the request named and nothing of a credential.
#[test]
fn a_denial_names_the_request_and_no_credential() {
    let denied = Denied::NotExposed(Hidden {
        aggregate: "player".to_string(),
        arrival: Arrival::Ip,
        reach: Reach::Loopback,
    });
    let names: Vec<&str> = denied.args().iter().map(|(name, _)| *name).collect();
    assert_eq!(names, ["aggregate", "arrival", "reach"]);
    let owner = Denied::NotOwner {
        aggregate: "player".to_string(),
    };
    assert_eq!(owner.args()[0].0, "aggregate");
    assert!(!owner.to_string().to_lowercase().contains("token"));
}

/// Decision 14.143, the owner's ruling 2026-12-10: every denial of the
/// caller is PERMISSION_DENIED naming the operation; an aggregate not
/// served where the request arrived from is not the caller's permission
/// and is answered as a missing aggregate (no PERMISSION_DENIED).
#[test]
fn every_denial_of_the_caller_is_permission_denied_and_reach_is_not() {
    let denied = |operation| Some(crate::PermissionDenied { operation });
    for denial in [
        Denied::TypeNotAllowed {
            type_url: "x/Y".to_string(),
        },
        Denied::BodyKindNotAllowed { kind: "command" },
        Denied::NotOwner {
            aggregate: "table".to_string(),
        },
        Denied::SelectionNotAllowed {
            operation: "events",
        },
        Denied::AdminNotAllowed {
            operation: "end_edition",
        },
    ] {
        assert_eq!(denial.answered("events"), denied("events"), "{denial:?}");
    }
    let unreached = Denied::NotExposed(crate::Hidden {
        aggregate: "table".to_string(),
        arrival: crate::Arrival::Ip,
        reach: crate::Reach::Loopback,
    });
    assert_eq!(unreached.answered("events"), None);
}
