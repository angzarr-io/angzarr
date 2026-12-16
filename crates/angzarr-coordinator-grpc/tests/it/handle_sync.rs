//! `HandleSync` and `RecordSync` end to end on a real Unix socket: the
//! request's input goes through the gate to the endpoint's `handle_sync`
//! or `record_sync` with the projectors the request named, and an accepted
//! answer is `Handle`'s or `Record`'s (the events and the delivery outcome)
//! plus the projections the endpoint returned. A business refusal is an OK
//! answer that waits for nothing; a gate's refusal is the status `Handle`
//! would answer, and nothing is written for it.

use crate::counter;
use crate::support;

use angzarr_coordinator_grpc::error_info;
use angzarr_proto::v1::{CommandBook, DeliveryOutcome, Sequence};
use angzarr_proto_transport_distributed::v1::{
    command_sync_result, AcceptedSync, CommandSyncResult, HandleSyncRequest, RecordSyncRequest,
};
use counter::{
    bearing, command, command_of, commands, counted, cover, events, from_sequence, presenting,
    serve, LIMIT_REACHED, OVERFLOW, PROJECTED, READER, WRITER,
};
use test_dir::TestDir;
use tonic::Code;

/// A socket path in a fresh private directory.
fn socket(dir: &TestDir) -> std::path::PathBuf {
    support::socket_in(dir, "s.sock")
}

/// `book` as a request waiting for `projectors`.
fn sync(book: CommandBook, projectors: &[&str]) -> HandleSyncRequest {
    HandleSyncRequest {
        command: Some(book),
        projectors: projectors.iter().map(|p| p.to_string()).collect(),
    }
}

/// The accepted arm of a sync answer; a refusal is a test failure.
fn accepted(result: CommandSyncResult) -> AcceptedSync {
    match result.answer {
        Some(command_sync_result::Answer::Accepted(accepted)) => accepted,
        other => panic!("expected accepted, got {other:?}"),
    }
}

/// C-0429: the RPC's reason for being. The command is applied as `Handle`
/// applies it (its events and APPLIED cross the wire), the endpoint was given
/// the projectors the request named, in order, and each projection it
/// returned reaches the caller as it was made.
#[tokio::test]
async fn handle_sync_answers_the_events_the_delivery_and_the_named_projections() {
    let dir = TestDir::new("sync-ok");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let answer = accepted(
        commands(&channel)
            .handle_sync(bearing(sync(command(7, 1), &["totals", "audit"]), WRITER))
            .await
            .expect("applied")
            .into_inner(),
    );

    assert_eq!(answer.delivery(), DeliveryOutcome::Applied);
    let book = answer.events.expect("the events the command caused");
    assert_eq!(book.cover, Some(cover(7)));
    assert_eq!(book.pages.len(), 1);
    assert_eq!(book.pages[0].plain_sequence(), 0);
    assert_eq!(book.next_sequence, Some(Sequence::at(1)));

    let names: Vec<&str> = answer
        .projections
        .iter()
        .map(|p| p.projector.as_str())
        .collect();
    assert_eq!(names, ["totals", "audit"], "one per projector, in order");
    for projection in &answer.projections {
        assert_eq!(projection.cover, Some(cover(7)));
        assert_eq!(projection.next_sequence, Some(Sequence::at(1)));
        let body = projection.projection.as_ref().expect("a body");
        assert_eq!(body.type_url, PROJECTED);
        assert_eq!(body.value, projection.projector.as_bytes());
    }

    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert_eq!(seen[0].pages.len(), 1, "the command was written once");
}

/// Why: the delivery outcome crosses the wire as it is: the same command
/// sent again is DUPLICATE, writes no page, and still answers its
/// projections.
#[tokio::test]
async fn handle_sync_of_a_duplicate_is_a_duplicate_and_writes_no_page() {
    let dir = TestDir::new("sync-dup");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let first = accepted(
        commands(&channel)
            .handle_sync(bearing(sync(command(7, 1), &["totals"]), WRITER))
            .await
            .expect("applied")
            .into_inner(),
    );
    let second = accepted(
        commands(&channel)
            .handle_sync(bearing(sync(command(7, 1), &["totals"]), WRITER))
            .await
            .expect("answered")
            .into_inner(),
    );

    assert_eq!(first.delivery(), DeliveryOutcome::Applied);
    assert_eq!(second.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(second.projections.len(), 1);
    assert_eq!(second.projections[0].next_sequence, Some(Sequence::at(1)));
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert_eq!(seen[0].pages.len(), 1, "one page for two deliveries");
}

/// Why: HandleSync is as guarded as Handle. No credential, an unknown one
/// and a malformed header are UNAUTHENTICATED under the keys Handle answers
/// them with (a malformed header before the gate is asked), and nothing is
/// written.
#[tokio::test]
async fn handle_sync_without_a_valid_credential_is_unauthenticated_and_writes_nothing() {
    let dir = TestDir::new("sync-unauth");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let malformed = commands(&channel)
        .handle_sync(presenting(
            sync(command(7, 1), &["totals"]),
            "Basic dXNlcjpwYXNz",
        ))
        .await
        .expect_err("refused");
    assert_eq!(malformed.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&malformed).expect("keyed").reason,
        "angzarr-coordinator-grpc-authorization-not-bearer"
    );
    assert!(
        harness.tokens.identified().is_empty(),
        "the gate was not asked"
    );

    let refused = [
        commands(&channel)
            .handle_sync(tonic::Request::new(sync(command(7, 1), &["totals"])))
            .await
            .expect_err("no credential is refused"),
        commands(&channel)
            .handle_sync(bearing(sync(command(7, 1), &["totals"]), "not-a-token"))
            .await
            .expect_err("an unknown credential is refused"),
    ];
    for status in refused {
        assert_eq!(status.code(), Code::Unauthenticated);
        assert_eq!(
            error_info(&status).expect("keyed").reason,
            "angzarr-coordinator-unauthenticated"
        );
    }
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
}

/// Why: the allowlist is closed for HandleSync as for Handle: a body kind or
/// a command type the principal may not send is refused PERMISSION_DENIED
/// naming the operation (decision 14.143), the real reason audited, and
/// nothing is written.
#[tokio::test]
async fn handle_sync_of_a_body_the_allowlist_forbids_is_refused_and_writes_nothing() {
    let dir = TestDir::new("sync-forbidden");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let refused: [(CommandBook, &str); 2] = [
        (command_of(7, "type.invalid/counter.v1.Unlisted", 1), WRITER),
        (command(7, 2), READER),
    ];
    for (book, token) in refused {
        let status = commands(&channel)
            .handle_sync(bearing(sync(book, &["totals"]), token))
            .await
            .expect_err("refused");
        assert_eq!(status.code(), Code::PermissionDenied);
        let info = error_info(&status).expect("keyed");
        assert_eq!(info.reason, "angzarr-coordinator-permission-denied");
        assert_eq!(
            info.metadata.get("operation").map(String::as_str),
            Some("handle_sync")
        );
    }

    let denied = harness.tokens.denied();
    assert_eq!(denied.len(), 2, "each real reason was audited: {denied:?}");
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
}

/// Why: revocation holds for HandleSync: once the identity is no longer
/// valid the call is UNAUTHENTICATED (shown) and writes nothing.
#[tokio::test]
async fn handle_sync_after_still_valid_goes_false_is_refused() {
    let dir = TestDir::new("sync-revoked");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    commands(&channel)
        .handle_sync(bearing(sync(command(7, 1), &["totals"]), WRITER))
        .await
        .expect("applied while valid");
    harness.tokens.revoke("writer");
    let status = commands(&channel)
        .handle_sync(bearing(sync(command(7, 2), &["totals"]), WRITER))
        .await
        .expect_err("refused once revoked");

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&status).expect("keyed").reason,
        "angzarr-coordinator-unauthenticated"
    );
    let seen = events(&channel, READER, from_sequence(7, 0)).await.unwrap();
    assert_eq!(seen[0].pages.len(), 1, "only the first command was written");
}

/// Why: a request with no command is an empty book to the gate, refused as
/// Handle refuses an empty book, and the endpoint is never reached.
#[tokio::test]
async fn handle_sync_with_no_command_is_refused_as_an_empty_book_is() {
    let dir = TestDir::new("sync-empty");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let empty = commands(&channel)
        .handle_sync(bearing(
            HandleSyncRequest {
                command: None,
                projectors: vec!["totals".to_string()],
            },
            WRITER,
        ))
        .await
        .expect_err("refused");
    let as_handle = commands(&channel)
        .handle(bearing(CommandBook::default(), WRITER))
        .await
        .expect_err("refused");

    assert_eq!(empty.code(), as_handle.code());
    assert_eq!(empty.message(), as_handle.message());
    assert_ne!(empty.code(), Code::Unimplemented);
}

/// C-0989: a refused command is answered refused, carrying its typed
/// refusal whole; no projection is answered and nothing is written.
#[tokio::test]
async fn handle_sync_of_a_refused_command_answers_refused_waiting_for_nothing() {
    let dir = TestDir::new("sync-refused");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let answer = commands(&channel)
        .handle_sync(bearing(
            sync(command_of(7, OVERFLOW, 1), &["totals"]),
            WRITER,
        ))
        .await
        .expect("the call does not fail")
        .into_inner();

    match answer.answer {
        Some(command_sync_result::Answer::Refused(refusal)) => {
            assert_eq!(refusal.type_url, LIMIT_REACHED);
        }
        other => panic!("expected refused, got {other:?}"),
    }
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
}

/// C-0990, C-0991: Record answers a fact accepted with its events and the
/// delivery; RecordSync adds the projections of the projectors it names.
#[tokio::test]
async fn record_and_record_sync_answer_the_fact_accepted() {
    let dir = TestDir::new("record-sync");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let recorded = commands(&channel)
        .record(bearing(counted(7, "one"), WRITER))
        .await
        .expect("recorded")
        .into_inner();
    assert_eq!(recorded.delivery(), DeliveryOutcome::Applied);
    assert_eq!(recorded.events.expect("its events").pages.len(), 1);

    let synced = commands(&channel)
        .record_sync(bearing(
            RecordSyncRequest {
                fact: Some(counted(7, "two")),
                projectors: vec!["totals".to_string()],
            },
            WRITER,
        ))
        .await
        .expect("recorded")
        .into_inner();
    assert_eq!(synced.delivery(), DeliveryOutcome::Applied);
    let names: Vec<&str> = synced
        .projections
        .iter()
        .map(|p| p.projector.as_str())
        .collect();
    assert_eq!(names, ["totals"]);
    assert_eq!(
        synced.projections[0].next_sequence,
        Some(Sequence::at(2)),
        "covering the fact's event"
    );
}
