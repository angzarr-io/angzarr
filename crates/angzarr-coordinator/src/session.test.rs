//! The command path through the gate: identify, operation allowed, reach,
//! owns, stamp, handle. A caller not allowed the request (its body, its
//! type, a stream it names) is answered PERMISSION_DENIED naming the
//! operation (decision 14.143, owner 2026-12-10: everywhere); an aggregate
//! not served as far as the request arrived from is answered as a missing
//! aggregate is.

use angzarr_coordinator_base::{Answer, Code, Coded};
use angzarr_proto::v1::{CommandBook, ReferenceBook};

use crate::support::{
    arc, block_on, cover, Bare, Endpoint, Failure, Sink, TestGate, COMMAND, FACT, REFUSED,
};
use crate::{
    Arrival, Coordinator, Credential, Denied, NoCommands, NoProvenance, PermissionDenied, Reach,
    Trusted, Unauthenticated, Unimplemented,
};

type Subject = Coordinator<Endpoint, (), TestGate>;

fn coordinator() -> (Subject, std::sync::Arc<Sink>) {
    let sink = arc(Sink::default());
    let coordinator =
        Coordinator::new(Endpoint::new(), (), TestGate::new()).with_audit(sink.clone());
    (coordinator, sink)
}

fn open<'a, C, R>(
    coordinator: &'a Coordinator<C, R, TestGate>,
    token: &str,
    arrival: Arrival,
) -> crate::Session<'a, C, R, TestGate> {
    let credential = Credential::bearer(token);
    block_on(coordinator.open(arrival, Some(&credential))).expect("a good credential opens")
}

/// What a missing aggregate is answered: the endpoint's own unknown-aggregate.
fn missing(aggregate: &str) -> Failure {
    Failure::UnknownAggregate(aggregate.to_string())
}

/// What a caller not allowed `operation` is answered: PERMISSION_DENIED,
/// naming the operation alone.
fn denied(operation: &'static str) -> Failure {
    Failure::Coded(PermissionDenied { operation }.coded())
}

fn fact(aggregate: &str, root: u8, id: u8) -> ReferenceBook {
    crate::support::fact(aggregate, root, FACT, id)
}

fn command(aggregate: &str, root: u8, id: u8) -> CommandBook {
    crate::support::command(aggregate, root, COMMAND, id)
}

fn fact_of(aggregate: &str, root: u8, type_url: &str, id: u8) -> ReferenceBook {
    crate::support::fact(aggregate, root, type_url, id)
}

fn command_of(aggregate: &str, root: u8, type_url: &str, id: u8) -> CommandBook {
    crate::support::command(aggregate, root, type_url, id)
}

#[test]
fn a_fact_on_an_owned_stream_is_applied_and_again_is_duplicate() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-fact", Arrival::Loopback);
    let first = block_on(session.record(fact("table", 1, 7))).unwrap();
    assert!(!first.is_duplicate());
    let again = block_on(session.record(fact("table", 1, 7))).unwrap();
    assert!(again.is_duplicate());
    assert_eq!(coordinator.commands().recorded.lock().unwrap().len(), 2);
    assert_eq!(sink.reasons(), Vec::<&str>::new());
}

#[test]
fn a_fact_on_a_stream_not_owned_is_permission_denied() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-fact", Arrival::Loopback);
    let failure = block_on(session.record(fact("table", 2, 7))).unwrap_err();
    assert_eq!(failure, denied("record"));
    assert!(coordinator.commands().untouched());
    assert_eq!(sink.reasons(), ["not_owner"]);
}

#[test]
fn a_command_body_for_a_fact_only_principal_is_permission_denied() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-fact", Arrival::Loopback);
    let failure = block_on(session.handle(command("table", 1, 7))).unwrap_err();
    assert_eq!(failure, denied("handle"));
    assert!(coordinator.commands().untouched());
    assert_eq!(sink.reasons(), ["body_kind_not_allowed"]);
    assert_eq!(
        sink.denials.lock().unwrap()[0].2,
        Denied::BodyKindNotAllowed { kind: "command" }
    );
}

#[test]
fn a_type_outside_the_allowlist_is_permission_denied() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    for url in [
        "type.example/Other",
        "type.example/joined",
        "type.example/Joined2",
        "",
    ] {
        let failure = block_on(session.record(fact_of("table", 1, url, 7))).unwrap_err();
        assert_eq!(failure, denied("record"), "{url:?}");
    }
    // A command type sent as a fact is not the command's allowance.
    let failure = block_on(session.record(fact_of("table", 1, COMMAND, 7))).unwrap_err();
    assert_eq!(failure, denied("record"));
    assert!(coordinator.commands().untouched());
    assert_eq!(sink.reasons(), ["type_not_allowed"; 5]);
}

/// A caller not allowed a request is told so, PERMISSION_DENIED naming the
/// operation and nothing of why (decision 14.143; the owner accepts that a
/// caller can learn which streams exist by probing): a stream not owned, a
/// body or a type not allowed, no page at all, each alike. An aggregate
/// not served as far as the request arrived from is no caller's
/// permission but the listener's: answered byte for byte as an aggregate
/// nobody serves is.
#[test]
fn a_denial_is_permission_denied_and_an_unreached_aggregate_is_missing() {
    let (coordinator, _sink) = coordinator();
    // What the endpoint answers for an aggregate nobody serves: here, a request
    // an all-allowed principal sends to "ghost".
    let ghost = {
        let fw = Coordinator::new(Endpoint::serving(Default::default()), (), Trusted);
        let session = block_on(fw.open(Arrival::Loopback, None)).unwrap();
        block_on(session.record(fact("table", 1, 1))).unwrap_err()
    };
    assert_eq!(ghost, missing("table"));

    let both = open(&coordinator, "tok-both", Arrival::Loopback);
    let fact_only = open(&coordinator, "tok-fact", Arrival::Loopback);
    let remote = open(&coordinator, "tok-both", Arrival::Ip);
    let denials = [
        // not owned
        (
            block_on(both.record(fact("table", 9, 1))).unwrap_err(),
            "record",
        ),
        // body kind not allowed
        (
            block_on(fact_only.handle(command("table", 1, 1))).unwrap_err(),
            "handle",
        ),
        // type not allowed
        (
            block_on(both.record(fact_of("table", 1, "x/Y", 1))).unwrap_err(),
            "record",
        ),
        // no page at all
        (
            block_on(both.handle(CommandBook {
                cover: Some(cover("table", 1)),
                page: None,
            }))
            .unwrap_err(),
            "handle",
        ),
    ];
    for (denial, operation) in denials {
        assert_eq!(denial, denied(operation));
        assert_eq!(
            crate::angzarr_coordinator_base::Refusal::coded(&denial).code,
            Code::PermissionDenied
        );
    }
    // not exposed to where it arrived from
    let unreached = block_on(remote.record(fact("table", 1, 1))).unwrap_err();
    assert_eq!(unreached, ghost);
    assert_eq!(
        format!("{unreached:?}").into_bytes(),
        format!("{ghost:?}").into_bytes()
    );
    assert!(coordinator.commands().untouched());
}

/// The real reason is the audit log's: it never reaches the caller, and the
/// token reaches neither.
#[test]
fn the_real_reason_reaches_the_audit_sink_and_never_the_caller() {
    let (coordinator, sink) = coordinator();
    let both = open(&coordinator, "tok-both", Arrival::Loopback);
    let fact_only = open(&coordinator, "tok-fact", Arrival::Loopback);
    let remote = open(&coordinator, "tok-both", Arrival::Ip);
    let answers = [
        block_on(both.record(fact("table", 9, 1))).unwrap_err(),
        block_on(fact_only.handle(command("table", 1, 1))).unwrap_err(),
        block_on(both.record(fact_of("table", 1, "x/Y", 1))).unwrap_err(),
        block_on(remote.record(fact("table", 1, 1))).unwrap_err(),
    ];
    assert_eq!(
        sink.reasons(),
        [
            "not_owner",
            "body_kind_not_allowed",
            "type_not_allowed",
            "not_exposed"
        ]
    );
    // The sink was told who and from where.
    let denials = sink.denials.lock().unwrap();
    assert_eq!(denials[0].0, "both");
    assert_eq!(denials[1].0, "fact-only");
    assert_eq!(denials[3].1, Arrival::Ip);
    for answer in &answers {
        let shown = format!("{answer:?}");
        for word in ["not_owner", "owner", "allowed", "exposed", "reach", "x/Y"] {
            assert!(!shown.contains(word), "{shown} names {word}");
        }
    }
}

#[test]
fn the_real_reason_goes_to_the_audit_sink_and_never_the_token() {
    let (coordinator, sink) = coordinator();
    let token = "tok-both";
    let credential = Credential::bearer(token).with_metadata("run", "run-4417");
    let session = block_on(coordinator.open(Arrival::Loopback, Some(&credential))).unwrap();
    let failure = block_on(session.record(fact("table", 9, 1))).unwrap_err();
    assert_eq!(sink.reasons(), ["not_owner"]);
    for shown in [
        sink.text(),
        format!("{failure:?}"),
        format!("{:?}", session.principal()),
    ] {
        assert!(!shown.contains(token), "{shown}");
        assert!(!shown.contains("run-4417"), "{shown}");
    }
    // A bad credential is told to the sink without its secret, too.
    let bad = Credential::bearer("tok-guess-1234");
    assert!(block_on(coordinator.open(Arrival::Ip, Some(&bad))).is_err());
    assert!(!sink.text().contains("tok-guess-1234"));
}

/// A bad credential is the caller's to be told, as UNAUTHENTICATED, and
/// is no hidden aggregate.
#[test]
fn an_unauthenticated_request_is_not_hidden() {
    let (coordinator, sink) = coordinator();
    let result = block_on(coordinator.open(Arrival::Loopback, None));
    assert!(matches!(result, Err(Unauthenticated)));
    let coded = Unauthenticated.coded();
    assert_eq!(coded.code, Code::Unauthenticated);
    assert_ne!(Failure::from(coded), missing("table"));
    // Nothing was denied: the request never reached the checks.
    assert_eq!(sink.reasons(), Vec::<&str>::new());
    assert!(coordinator.commands().untouched());
}

/// A session outlives a token: a revoked identity is UNAUTHENTICATED on its
/// next request, shown, and the endpoint is not reached.
#[test]
fn a_revoked_principal_is_unauthenticated_on_its_next_request_not_hidden() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    assert!(block_on(session.record(fact("table", 1, 1))).is_ok());
    // The interleaving the test is about: revoked between two requests.
    coordinator.gate().revoke("tok-both");
    for failure in [
        block_on(session.record(fact("table", 1, 2))).unwrap_err(),
        block_on(session.handle_async(command("table", 1, 3))).unwrap_err(),
        block_on(session.handle_sync(command("table", 1, 4), Vec::new())).unwrap_err(),
        // Even a request that would have been denied is told as it is.
        block_on(session.record(fact("table", 9, 5))).unwrap_err(),
    ] {
        assert_eq!(failure, Failure::Coded(Unauthenticated.coded()));
        assert_eq!(
            crate::angzarr_coordinator_base::Refusal::coded(&failure).code,
            Code::Unauthenticated
        );
    }
    assert_eq!(coordinator.commands().recorded.lock().unwrap().len(), 1);
    assert_eq!(sink.reasons(), Vec::<&str>::new());
    assert_eq!(sink.unauthenticated.lock().unwrap().len(), 4);
}

/// The gate's order, observably: stamp runs only after the allowlist and
/// ownership allowed the book, once, and the endpoint receives what it
/// stamped (the sender from the identity, never the payload) and still
/// checks it.
#[test]
fn stamp_runs_after_the_gate_and_its_book_is_still_checked_by_the_endpoint() {
    let (coordinator, _sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    // Denied by ownership, by type and by body: stamp is never asked.
    let _ = block_on(session.record(fact("table", 9, 1)));
    let _ = block_on(session.record(fact_of("table", 1, "x/Y", 1)));
    let _ = block_on(session.record(fact("nowhere", 1, 1)));
    assert!(coordinator.gate().stamps.lock().unwrap().is_empty());
    // Allowed: stamped once, over what the caller put in the payload.
    let mut sent = fact("table", 2, 1);
    sent.page.as_mut().unwrap().correlation_id = Some(crate::support::uuid(77));
    block_on(session.record(sent)).unwrap();
    assert_eq!(*coordinator.gate().stamps.lock().unwrap(), ["both"]);
    let recorded = coordinator.commands().recorded.lock().unwrap();
    let received = recorded[0].page.as_ref().unwrap();
    assert_eq!(received.correlation_id, Some(crate::support::uuid(1)));
}

/// A stamp cannot redirect a command to a stream the principal does not own:
/// the stamped book is checked as the original was.
#[test]
fn a_stamp_that_moves_the_stream_is_permission_denied() {
    let (coordinator, sink) = coordinator();
    coordinator
        .gate()
        .redirect
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    let failure = block_on(session.record(fact("table", 1, 1))).unwrap_err();
    assert_eq!(failure, denied("record"));
    assert!(coordinator.commands().untouched());
    assert_eq!(sink.reasons(), ["not_owner"]);
}

/// A command and a fact reach the endpoint by their own verbs, each through
/// the gate, with either provenance (decision 14.121: there is no
/// framework-only entry point, and who may claim `produced` is the
/// deployment's to enforce).
#[test]
fn a_command_is_handled_and_a_fact_recorded_with_either_provenance() {
    use angzarr_proto::v1::{command_page, fact_page, Produced};
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    let mut produced = command("table", 1, 1);
    produced.page.as_mut().unwrap().provenance =
        Some(command_page::Provenance::Produced(Produced::default()));
    let mut produced_fact = fact("table", 1, 2);
    produced_fact.page.as_mut().unwrap().provenance =
        Some(fact_page::Provenance::Produced(Produced::default()));
    assert!(block_on(session.handle(command("table", 1, 3)))
        .unwrap()
        .accepted()
        .is_some());
    assert!(block_on(session.handle(produced))
        .unwrap()
        .accepted()
        .is_some());
    assert!(!block_on(session.record(fact("table", 1, 4)))
        .unwrap()
        .is_duplicate());
    assert!(!block_on(session.record(produced_fact))
        .unwrap()
        .is_duplicate());
    assert_eq!(coordinator.commands().handled.lock().unwrap().len(), 2);
    assert_eq!(coordinator.commands().recorded.lock().unwrap().len(), 2);
    assert_eq!(sink.reasons(), Vec::<&str>::new());
}

/// A refusal is the business's answer, OK (decision 14.124): the typed
/// refusal passes through the edge as the refused arm, never a status.
#[test]
fn a_refusal_is_an_ok_answer_through_the_edge() {
    let coordinator = Coordinator::new(Endpoint::new(), (), Trusted);
    let session = block_on(coordinator.open(Arrival::Loopback, None)).unwrap();
    let answer = block_on(session.handle(command_of("table", 1, REFUSED, 1))).unwrap();
    assert_eq!(
        answer.refused().map(|any| any.type_url.as_str()),
        Some(REFUSED)
    );
    let synced =
        block_on(session.handle_sync(command_of("table", 1, REFUSED, 2), vec!["p".into()]))
            .unwrap();
    assert!(matches!(synced, Answer::Refused(_)));
}

/// The sync forms take the projectors to wait for to the endpoint as named;
/// a fact's answer is accepted alone.
#[test]
fn the_sync_forms_pass_the_projectors_on() {
    let coordinator = Coordinator::new(Endpoint::new(), (), Trusted);
    let session = block_on(coordinator.open(Arrival::Loopback, None)).unwrap();
    let synced = block_on(session.handle_sync(command("table", 1, 1), vec!["p".into()])).unwrap();
    assert!(synced.accepted().is_some());
    let recorded =
        block_on(session.record_sync(fact("table", 1, 2), vec!["q".into(), "r".into()])).unwrap();
    assert!(!recorded.answered.is_duplicate());
    assert_eq!(
        *coordinator.commands().synced.lock().unwrap(),
        [
            vec!["p".to_string()],
            vec!["q".to_string(), "r".to_string()]
        ]
    );
}

/// C-1069: an input the gate admits whose page sets neither provenance arm
/// is malformed, INVALID_ARGUMENT, shown (the aggregate is the caller's to
/// see), and never reaches the endpoint, on every verb.
#[test]
fn an_input_with_no_provenance_arm_is_invalid_argument_on_every_verb() {
    let coordinator = Coordinator::new(Endpoint::new(), (), Trusted);
    let session = block_on(coordinator.open(Arrival::Loopback, None)).unwrap();
    let bare_command = || {
        let mut book = command("table", 1, 1);
        book.page.as_mut().unwrap().provenance = None;
        book
    };
    let bare_fact = || {
        let mut book = fact("table", 1, 1);
        book.page.as_mut().unwrap().provenance = None;
        book
    };
    let no_command = Failure::Coded(
        NoProvenance {
            input: crate::BodyKind::Command,
        }
        .coded(),
    );
    let no_fact = Failure::Coded(
        NoProvenance {
            input: crate::BodyKind::Fact,
        }
        .coded(),
    );
    assert_eq!(
        block_on(session.handle(bare_command())).unwrap_err(),
        no_command
    );
    assert_eq!(
        block_on(session.handle_async(bare_command())).unwrap_err(),
        no_command
    );
    assert_eq!(
        block_on(session.handle_sync(bare_command(), vec!["p".into()])).unwrap_err(),
        no_command
    );
    assert_eq!(block_on(session.record(bare_fact())).unwrap_err(), no_fact);
    assert_eq!(
        block_on(session.record_sync(bare_fact(), vec!["p".into()])).unwrap_err(),
        no_fact
    );
    assert!(coordinator.commands().untouched());
}

/// The gate comes before the provenance check: a malformed input to a
/// stream the caller may not write is PERMISSION_DENIED, never told it is
/// malformed.
#[test]
fn a_malformed_input_the_gate_refuses_is_permission_denied() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    let mut unowned = fact("table", 9, 1);
    unowned.page.as_mut().unwrap().provenance = None;
    assert_eq!(
        block_on(session.record(unowned)).unwrap_err(),
        denied("record")
    );
    assert_eq!(sink.reasons(), ["not_owner"]);
}

/// `EndEdition` is an administration the allowlist must list. Allowed, it
/// reaches the endpoint; refused, it is PERMISSION_DENIED with the
/// operation (C-1085, decision 14.143), never told as an absent operation,
/// the real reason audited, and the endpoint is never called.
#[test]
fn end_edition_is_the_admins_and_refused_permission_denied() {
    let (coordinator, sink) = coordinator();
    let admin = open(&coordinator, "tok-admin", Arrival::Loopback);
    assert_eq!(block_on(admin.end_edition("what-if".to_string())), Ok(()));
    assert_eq!(*coordinator.commands().ended.lock().unwrap(), ["what-if"]);
    let both = open(&coordinator, "tok-both", Arrival::Loopback);
    let refused = block_on(both.end_edition("what-if".to_string())).unwrap_err();
    assert_eq!(
        refused,
        Failure::Coded(
            PermissionDenied {
                operation: "end_edition"
            }
            .coded()
        )
    );
    assert_eq!(sink.reasons(), ["admin_not_allowed"]);
    assert_eq!(coordinator.commands().ended.lock().unwrap().len(), 1);
    // A revoked admin is told so.
    coordinator.gate().revoke("tok-admin");
    assert_eq!(
        block_on(admin.end_edition("what-if".to_string())).unwrap_err(),
        Failure::Coded(Unauthenticated.coded())
    );
}

/// The gate comes before the endpoint's own `Unimplemented`: a refused
/// request to an operation the endpoint lacks is PERMISSION_DENIED, so
/// nothing can be learned of the endpoint's operations by a caller who may
/// not write the stream. An allowed one reaches it.
#[test]
fn the_other_entry_points_pass_the_same_gate_before_the_endpoint() {
    let coordinator = Coordinator::new(Bare(Endpoint::new()), (), TestGate::new());
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    assert_eq!(
        block_on(session.handle_async(command("table", 9, 1))).unwrap_err(),
        denied("handle_async")
    );
    assert_eq!(
        block_on(session.handle_sync(command("table", 9, 1), vec!["p".into()])).unwrap_err(),
        denied("handle_sync")
    );
    assert_eq!(
        block_on(session.record(fact("table", 9, 1))).unwrap_err(),
        denied("record")
    );
    assert_eq!(
        block_on(session.record_sync(fact("table", 9, 1), vec!["p".into()])).unwrap_err(),
        denied("record_sync")
    );
    let unimplemented = |operation| Failure::Coded(Unimplemented { operation }.coded());
    assert_eq!(
        block_on(session.handle_async(command("table", 1, 1))).unwrap_err(),
        unimplemented("handle_async")
    );
    assert_eq!(
        block_on(session.handle_sync(command("table", 1, 1), vec!["p".into()])).unwrap_err(),
        unimplemented("handle_sync")
    );
    assert_eq!(
        block_on(session.record(fact("table", 1, 1))).unwrap_err(),
        unimplemented("record")
    );
    assert_eq!(
        block_on(session.record_sync(fact("table", 1, 1), vec!["p".into()])).unwrap_err(),
        unimplemented("record_sync")
    );
}

/// `open_as` takes a principal with no credential, and then every check
/// after identify applies.
#[test]
fn open_as_on_the_command_path_hits_the_same_checks() {
    let (coordinator, sink) = coordinator();
    let principal = coordinator.gate().principal("tok-fact");
    let session = coordinator.open_as(Arrival::Loopback, principal);
    assert!(block_on(session.record(fact("table", 1, 1))).is_ok());
    assert_eq!(
        block_on(session.handle(command("table", 1, 2))).unwrap_err(),
        denied("handle")
    );
    assert_eq!(
        block_on(session.record(fact("table", 2, 3))).unwrap_err(),
        denied("record")
    );
    assert_eq!(sink.reasons(), ["body_kind_not_allowed", "not_owner"]);
    assert_eq!(
        coordinator
            .gate()
            .identified
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
}

/// The allowlist comes before reach, and reach before ownership.
#[test]
fn the_order_is_allowlist_then_reach_then_ownership() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-fact", Arrival::Ip);
    // `table` is loopback-served and root 5 is not owned, and the body is
    // not allowed: the body is what is recorded.
    let _ = block_on(session.handle(command("table", 5, 1)));
    // An allowed body, still unreached and unowned: reach is recorded.
    let _ = block_on(session.record(fact("table", 5, 1)));
    // Reached (`lobby`), still unowned: ownership.
    let _ = block_on(session.record(fact("lobby", 5, 1)));
    assert_eq!(
        sink.reasons(),
        ["body_kind_not_allowed", "not_exposed", "not_owner"]
    );
    let denials = sink.denials.lock().unwrap();
    assert_eq!(
        denials[1].2,
        Denied::NotExposed(crate::Hidden {
            aggregate: "table".to_string(),
            arrival: Arrival::Ip,
            reach: Reach::Loopback,
        })
    );
    // Ownership was asked only once reach had admitted the stream.
    assert_eq!(
        *coordinator.gate().owns_asked.lock().unwrap(),
        [("lobby".to_string(), 5)]
    );
}

/// A book with no cover is the empty aggregate, which nothing serves.
#[test]
fn a_book_with_no_cover_is_answered_as_the_empty_aggregate() {
    let (coordinator, sink) = coordinator();
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    let mut sent = fact("table", 1, 1);
    sent.cover = None;
    assert_eq!(block_on(session.record(sent)).unwrap_err(), missing(""));
    assert_eq!(sink.reasons(), ["not_exposed"]);
}

/// A coordinator with no command half answers a command, once the caller is
/// identified, as commands-not-served with its aggregate.
#[test]
fn a_commands_less_coordinator_answers_commands_not_served_with_the_aggregate() {
    let coordinator = Coordinator::new(NoCommands, (), Trusted);
    let session = block_on(coordinator.open(Arrival::Loopback, None)).unwrap();
    let coded: Coded = block_on(session.record(fact("table", 1, 1))).unwrap_err();
    assert_eq!(coded.code, Code::Unimplemented);
    assert_eq!(coded.key, "DISTRIBUTED_REASON_COMMANDS_NOT_SERVED");
    assert_eq!(
        coded.args.get("aggregate").map(String::as_str),
        Some("table")
    );
    // The gate is first: a bad credential is still UNAUTHENTICATED.
    let gated = Coordinator::new(NoCommands, (), TestGate::new());
    assert!(block_on(gated.open(Arrival::Loopback, None)).is_err());
}

/// `Trusted` identifies nobody and admits what reach admits.
#[test]
fn a_trusted_gate_admits_what_reach_admits_to_a_client() {
    let coordinator = Coordinator::new(Endpoint::new(), (), Trusted);
    let local = block_on(coordinator.open(Arrival::Loopback, None)).unwrap();
    assert!(block_on(local.handle(command_of("table", 4, "any/Type", 1))).is_ok());
    let remote = block_on(coordinator.open(Arrival::Ip, None)).unwrap();
    assert_eq!(
        block_on(remote.record(fact("table", 4, 2))).unwrap_err(),
        missing("table")
    );
    assert!(block_on(remote.record(fact("lobby", 4, 3))).is_ok());
    assert_eq!(block_on(local.end_edition("e".to_string())), Ok(()));
}

/// A coordinator with no audit sink answers the same.
#[test]
fn a_denial_with_no_audit_sink_is_answered_the_same() {
    let coordinator = Coordinator::new(Endpoint::new(), (), TestGate::new());
    let session = open(&coordinator, "tok-both", Arrival::Loopback);
    assert_eq!(
        block_on(session.record(fact("table", 9, 1))).unwrap_err(),
        denied("record")
    );
}
