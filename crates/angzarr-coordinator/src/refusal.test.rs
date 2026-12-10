use angzarr_coordinator_base::{Code, Refusal};
use coded_diagnostic::Diagnostic;

use super::*;

/// An operation the endpoint does not take is UNIMPLEMENTED under the
/// edge's own key, with the operation as its arg.
#[test]
fn an_unimplemented_operation_is_keyed_with_its_name() {
    let coded = Unimplemented {
        operation: "record",
    }
    .coded();
    assert_eq!(coded.code, Code::Unimplemented);
    assert_eq!(coded.key, "angzarr-coordinator-unimplemented");
    assert_eq!(
        coded.args.get("operation").map(String::as_str),
        Some("record")
    );
    assert_eq!(coded.args.len(), 1);
    assert_eq!(coded.coded(), coded);
}

/// A bad credential has its own code and names nothing.
#[test]
fn unauthenticated_is_its_own_code_and_names_nothing() {
    assert_eq!(
        Unauthenticated.code(),
        "angzarr-coordinator-unauthenticated"
    );
    assert!(Unauthenticated.args().is_empty());
    assert_eq!(
        Unauthenticated.to_string(),
        "angzarr-coordinator-unauthenticated"
    );
}

/// A bad credential is UNAUTHENTICATED, and its coded form names nothing.
#[test]
fn unauthenticated_is_coded_unauthenticated() {
    let coded = Unauthenticated.coded();
    assert_eq!(coded.code, Code::Unauthenticated);
    assert_eq!(coded.key, "angzarr-coordinator-unauthenticated");
    assert!(coded.args.is_empty());
}

/// C-1069 (the owner's ruling Q10): a command or a fact whose page sets
/// neither provenance arm is malformed, INVALID_ARGUMENT under the edge's
/// key with the input's kind; a book with no page has none either. Either
/// arm is enough: who may claim `produced` is the deployment's to enforce.
#[test]
fn an_input_with_no_provenance_arm_is_invalid_argument() {
    use angzarr_proto::v1::{
        command_page, fact_page, ClientProvenance, CommandPage, FactOrigin, FactPage, Produced,
    };
    let command = |provenance| CommandBook {
        cover: None,
        page: Some(CommandPage {
            provenance,
            ..CommandPage::default()
        }),
    };
    let fact = |provenance| ReferenceBook {
        cover: None,
        page: Some(FactPage {
            provenance,
            ..FactPage::default()
        }),
    };
    let no_command = NoProvenance {
        input: BodyKind::Command,
    };
    let no_fact = NoProvenance {
        input: BodyKind::Fact,
    };
    assert_eq!(NoProvenance::check_command(&command(None)), Err(no_command));
    assert_eq!(
        NoProvenance::check_command(&CommandBook::default()),
        Err(no_command)
    );
    assert_eq!(NoProvenance::check_fact(&fact(None)), Err(no_fact));
    assert_eq!(
        NoProvenance::check_fact(&ReferenceBook::default()),
        Err(no_fact)
    );
    for arm in [
        command_page::Provenance::Client(ClientProvenance::default()),
        command_page::Provenance::Produced(Produced::default()),
    ] {
        assert_eq!(NoProvenance::check_command(&command(Some(arm))), Ok(()));
    }
    for arm in [
        fact_page::Provenance::External(FactOrigin::default()),
        fact_page::Provenance::Produced(Produced::default()),
    ] {
        assert_eq!(NoProvenance::check_fact(&fact(Some(arm))), Ok(()));
    }
    let coded = no_fact.coded();
    assert_eq!(coded.code, Code::InvalidArgument);
    assert_eq!(coded.key, "angzarr-coordinator-no-provenance");
    assert_eq!(coded.args.get("input").map(String::as_str), Some("fact"));
    assert_eq!(
        no_command.to_string(),
        "angzarr-coordinator-no-provenance input=command"
    );
}

/// C-1085, C-1086 (decision 14.143): an operation the caller is not
/// allowed (an administration, a listing) is PERMISSION_DENIED under the
/// edge's own key, naming the operation and nothing the caller sent: the
/// call is refused, never answered as an absent operation or an empty
/// answer.
#[test]
fn an_operation_the_caller_is_not_allowed_is_permission_denied() {
    let coded = PermissionDenied {
        operation: "end_edition",
    }
    .coded();
    assert_eq!(coded.code, Code::PermissionDenied);
    assert_eq!(coded.key, "angzarr-coordinator-permission-denied");
    assert_eq!(
        coded.args.get("operation").map(String::as_str),
        Some("end_edition")
    );
    assert_eq!(coded.args.len(), 1);
}
