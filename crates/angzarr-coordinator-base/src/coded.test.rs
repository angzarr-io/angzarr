use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Report};

use super::*;

fn args<const N: usize>(pairs: [(&str, &str); N]) -> Vec<(String, String)> {
    pairs
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// A refusal is a status, a key and an argument map, and this crate links
/// no tonic to say so (angzarr-coordinator's `tests/it/dependencies.rs` pins
/// the closure, which holds this crate's).
#[test]
fn coded_has_key_args_and_code_without_tonic() {
    let coded = Coded::new(
        Code::Unavailable,
        "ANGZARR_REASON_UPCASTER_UNAVAILABLE",
        args([("aggregate", "player"), ("cause", "annals-io")]),
    );
    assert_eq!(coded.code, Code::Unavailable);
    assert_eq!(coded.key, "ANGZARR_REASON_UPCASTER_UNAVAILABLE");
    assert_eq!(
        coded.args.get("aggregate").map(String::as_str),
        Some("player")
    );
    assert_eq!(
        coded.args.get("cause").map(String::as_str),
        Some("annals-io")
    );
    assert_eq!(coded.args.len(), 2);
    // The status message IS the key (decision 14.37).
    assert_eq!(coded.status_message(), coded.key);
    // A Coded is a Refusal of itself.
    assert_eq!(Refusal::coded(&coded), coded);
}

/// A spec key goes out under the status its `(reason)` option declares
/// (decision 14.65), for EVERY key: the oracle is the generated surface.
#[test]
fn a_spec_key_takes_the_status_its_option_declares() {
    let mut seen = 0;
    for number in 0..200 {
        let Ok(reason) = AngzarrReason::try_from(number) else {
            continue;
        };
        seen += 1;
        let coded = Coded::spec(reason, args([("k", "v")]));
        assert_eq!(coded.key, reason.as_str_name());
        assert_eq!(coded.args.get("k").map(String::as_str), Some("v"));
        let expected = match reason.surface() {
            Some(angzarr_proto::ReasonSurface::GrpcStatus(status)) => {
                Code::try_from(status).expect("a key's status is one of the fifteen")
            }
            Some(angzarr_proto::ReasonSurface::Readiness) | None => Code::Internal,
        };
        assert_eq!(coded.code, expected, "{}", reason.as_str_name());
    }
    assert!(seen > 40, "every key of the enum is walked: {seen}");
}

/// Independent of the generated surface: a few keys, each under the status
/// reasons.proto's comment gives it.
#[test]
fn spec_keys_spot_checked_against_the_spec() {
    let status = |reason| Coded::spec(reason, []).code;
    assert_eq!(
        status(AngzarrReason::UpcasterUnavailable),
        Code::Unavailable
    );
    assert_eq!(status(AngzarrReason::StoreUnavailable), Code::Unavailable);
    assert_eq!(
        status(AngzarrReason::EditionNotForked),
        Code::FailedPrecondition
    );
    assert_eq!(status(AngzarrReason::PayloadUndecodable), Code::DataLoss);
    assert_eq!(
        status(AngzarrReason::NoComponentOfKind),
        Code::Unimplemented
    );
    assert_eq!(
        status(AngzarrReason::SyncNoProjectors),
        Code::InvalidArgument
    );
    // A readiness key never travels as a status: INTERNAL, the bug of
    // answering it.
    assert_eq!(status(AngzarrReason::MissingRulesVersion), Code::Internal);
    // The zero value is never answered either.
    assert_eq!(status(AngzarrReason::Unspecified), Code::Internal);
}

/// Any enum of keys whose `(reason)` option declares its surface (core's
/// AngzarrReason, the distributed transport's DistributedReason) goes out
/// as `Coded::spec` sends a core key: one mapping, so the transports never
/// disagree on a key's status.
#[test]
fn a_surfaced_key_takes_the_status_its_surface_names() {
    let surfaced = |surface| Coded::surfaced("K", surface, args([("k", "v")]));
    let exhausted = surfaced(Some(angzarr_proto::ReasonSurface::GrpcStatus(
        angzarr_proto::google::rpc::Code::ResourceExhausted,
    )));
    assert_eq!(exhausted.code, Code::ResourceExhausted);
    assert_eq!(exhausted.key, "K");
    assert_eq!(exhausted.args.get("k").map(String::as_str), Some("v"));
    let readiness = surfaced(Some(angzarr_proto::ReasonSurface::Readiness));
    assert_eq!(
        readiness.code,
        Code::Internal,
        "a readiness key is no status"
    );
    assert_eq!(
        surfaced(None).code,
        Code::Internal,
        "UNSPECIFIED is never answered"
    );
}

/// A diagnostic's args flatten as angzarr carries them: by name, a wrapped
/// cause as its code under the name and each of its args under
/// `<name>.<arg>`, at any depth.
#[test]
fn a_diagnostics_args_flatten_with_a_nested_cause() {
    let root = Report::new("annals-io").arg("errno", 5u64);
    let middle = Report::new("annals-wrapped")
        .arg("path", "a b")
        .arg("cause", Arg::nested(&root));
    let top = Report::new("angzarr-x-top")
        .arg("count", 3u64)
        .arg("delta", -4i64)
        .arg("name", "player")
        .arg("cause", Arg::nested(&middle));
    assert_eq!(
        flat_args(&top),
        args([
            ("count", "3"),
            ("delta", "-4"),
            ("name", "player"),
            ("cause", "annals-wrapped"),
            ("cause.path", "a b"),
            ("cause.cause", "annals-io"),
            ("cause.cause.errno", "5"),
        ])
    );
    assert_eq!(flat_args(&Report::new("angzarr-x-bare")), []);
}

#[test]
fn a_diagnostic_is_a_coded_under_its_own_code() {
    let report = Report::new("angzarr-x-top").arg("count", 3u64).arg(
        "cause",
        Arg::nested(&Report::new("annals-io").arg("errno", 5u64)),
    );
    let coded = Coded::from_diagnostic(Code::Aborted, &report);
    assert_eq!(coded.code, Code::Aborted);
    assert_eq!(coded.key, "angzarr-x-top");
    assert_eq!(
        coded.args.into_iter().collect::<Vec<_>>(),
        args([("cause", "annals-io"), ("cause.errno", "5"), ("count", "3")])
    );
}

/// What a log shows: the key, then its args, ` name=value` each, in name
/// order; never English.
#[test]
fn a_coded_displays_as_its_key_then_its_args() {
    let coded = Coded::new(Code::Internal, "K", args([("b", "2"), ("a", "1")]));
    assert_eq!(coded.to_string(), "K a=1 b=2");
    assert_eq!(Coded::new(Code::Internal, "K", []).to_string(), "K");
}

/// On the wire a Coded is types.proto's `Diagnostic`: its key as the code
/// and its args as text args, in name order.
#[test]
fn a_coded_is_the_wire_diagnostic() {
    let coded = Coded::new(Code::Internal, "K", args([("a", "1"), ("b", "2")]));
    let wire = angzarr_proto::v1::Diagnostic::from(&coded);
    assert_eq!(wire.code, "K");
    assert_eq!(
        wire.typed_args,
        [
            angzarr_proto::v1::DiagnosticArg::text("a", "1"),
            angzarr_proto::v1::DiagnosticArg::text("b", "2"),
        ]
    );
}

/// A diagnostic with a list of errors is coded with the list's length in
/// its args and each error listed under the list's name, coded as it is
/// alone: a transport whose item is one flat map (gRPC's `ErrorInfo`) then
/// carries one item per error, in order, rather than an encoding inside
/// one.
#[test]
fn a_list_of_errors_is_its_length_and_each_error_listed_in_order() {
    let report = Report::new("outer").arg("at", 7u64).arg(
        "errors",
        Arg::list(&[
            Report::new("first").arg("cause", Arg::nested(&Report::new("io").arg("errno", 5u64))),
            Report::new("then"),
        ]),
    );
    let coded = Coded::from_diagnostic(Code::Aborted, &report);
    assert_eq!(coded.key, "outer");
    assert_eq!(
        coded.args,
        args([("at", "7"), ("errors", "[2]")]).into_iter().collect()
    );
    type Listed<'c> = (&'c str, Vec<(&'c str, Vec<(String, String)>)>);
    let listed: Vec<Listed> = (coded.listed.iter())
        .map(|(name, errors)| {
            let each = errors
                .iter()
                .map(|c| (c.key.as_str(), c.args.clone().into_iter().collect()));
            (name.as_str(), each.collect())
        })
        .collect();
    assert_eq!(
        listed,
        [(
            "errors",
            vec![
                ("first", args([("cause", "io"), ("cause.errno", "5")])),
                ("then", vec![]),
            ]
        )]
    );
    let keys: Vec<&str> = coded.each().into_iter().map(|c| c.key.as_str()).collect();
    assert_eq!(keys, ["outer", "first", "then"]);
}

/// A flat transport (a dead-letter line, a log) carries a list as
/// `coded_diagnostic::display` writes it: its length under its name, then
/// each error as a wrapped cause under `<name>.<index>`, every error kept.
#[test]
fn flat_args_write_a_list_as_its_length_then_each_error_by_index() {
    let report = Report::new("outer").arg(
        "errors",
        Arg::list(&[Report::new("first").arg("at", 3u64), Report::new("then")]),
    );
    assert_eq!(
        flat_args(&report),
        args([
            ("errors", "[2]"),
            ("errors.0", "first"),
            ("errors.0.at", "3"),
            ("errors.1", "then"),
        ])
    );
}

/// The owner's ruling (2026-12-17): on the wire a list of errors is the
/// list arm under its name, a `DiagnosticList` of each error as it is coded
/// alone, even of one error; never its length as text and each error
/// nested under its place.
#[test]
fn a_coded_with_listed_errors_is_the_wire_diagnostic_with_its_list_arm() {
    use angzarr_proto::v1::{diagnostic_arg::Value, Diagnostic, DiagnosticArg, DiagnosticList};
    let report = Report::new("K")
        .arg("at", 7u64)
        .arg("errors", Arg::list(&[Report::new("first").arg("n", 1u64)]));
    let wire = Diagnostic::from(&Coded::from_diagnostic(Code::Internal, &report));
    let first = Diagnostic::with_text_args("first", args([("n", "1")]));
    assert_eq!(
        wire.typed_args,
        [
            DiagnosticArg::text("at", "7"),
            DiagnosticArg {
                name: "errors".to_string(),
                value: Some(Value::List(DiagnosticList { items: vec![first] })),
            },
        ]
    );
}
