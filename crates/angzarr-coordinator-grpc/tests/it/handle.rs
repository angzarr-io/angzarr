//! The whole point of the crate, end to end on a real Unix socket: a client
//! that has only a socket path and a bearer token sends a Fact over
//! `Record` or a Command over `Handle` and reads it back over `GetEvents`,
//! through the real tonic stack, the gate and the reads engine. A business
//! refusal is an OK answer; every other refusal is the status the gate's
//! contract names, and nothing is written for a refused request.
//!
//! Each test forces the interleaving it concerns (a token is revoked
//! between two calls, not "soon"); none waits for a time.

use crate::counter;
use crate::support;

use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use angzarr_coordinator_grpc::error_info;
use angzarr_proto::v1::{
    CommandPage, DeliveryOutcome, EventPage, FactPage, ReferenceBook, Sequence,
};
use angzarr_proto_transport_distributed::v1::{command_result, Accepted, CommandResult};
use counter::{
    bearing, command, command_of, commands, counted, cover, events, fact_of, from_sequence,
    presenting, serve, AGGREGATE, LIMIT_REACHED, OTHER, OVERFLOW, READER, SEVEN, WRITER,
};
use test_dir::TestDir;
use tonic::Code;

/// A socket path in a fresh private directory.
fn socket(dir: &TestDir) -> std::path::PathBuf {
    support::socket_in(dir, "s.sock")
}

/// Why: the slice's reason for being. A Fact with a valid bearer is applied
/// (the first page), a second lands after it, and a poll from last+1 reads
/// exactly the second back; the gate was shown the bearer's secret and the
/// socket's declared arrival, and the socket is 0600 in a 0700 directory.
#[tokio::test]
async fn a_fact_with_a_valid_bearer_is_applied_and_read_back_by_get_events() {
    let dir = TestDir::new("handle-ok");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let first = commands(&channel)
        .record(bearing(counted(7, "one"), WRITER))
        .await
        .expect("applied")
        .into_inner();
    assert_eq!(first.delivery(), DeliveryOutcome::Applied);
    let book = first.events.expect("the events the fact caused");
    assert_eq!(book.pages[0].plain_sequence(), 0);
    let last = book.pages.last().unwrap().plain_sequence();
    commands(&channel)
        .record(bearing(counted(7, "two"), WRITER))
        .await
        .expect("applied");

    let books = events(&channel, WRITER, from_sequence(7, last + 1))
        .await
        .expect("read");
    assert_eq!(books.len(), 1, "one book");
    assert_eq!(books[0].pages.len(), 1);
    assert_eq!(books[0].pages[0].plain_sequence(), 1);
    assert_eq!(books[0].next_sequence, Some(Sequence::at(2)));

    // The gate was shown the bearer's secret, from a loopback arrival.
    let identified = harness.tokens.identified();
    assert!(!identified.is_empty());
    for (arrival, secret) in &identified {
        assert_eq!(arrival, "loopback", "a Unix socket declares loopback");
        assert_eq!(secret.as_deref(), Some(WRITER.as_bytes()));
    }

    // The policy: the socket is 0600 and its directory 0700.
    let mode =
        |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&harness.path), 0o600);
    assert_eq!(mode(harness.path.parent().unwrap()), 0o700);
}

/// Why: no credential is UNAUTHENTICATED under the gate's own key, shown as
/// it is (not as a hidden aggregate), and nothing is written.
#[tokio::test]
async fn a_request_with_no_bearer_is_unauthenticated_and_writes_nothing() {
    let dir = TestDir::new("handle-none");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let status = commands(&channel)
        .record(tonic::Request::new(counted(7, "x")))
        .await
        .expect_err("refused");

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&status).expect("keyed").reason,
        "angzarr-coordinator-unauthenticated"
    );
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
    assert_eq!(
        harness.tokens.identified()[0].1,
        None,
        "the gate was told there was no credential"
    );
}

/// Why: a token the gate does not know is refused the same way as none: the
/// answer tells a prober nothing of which part was wrong.
#[tokio::test]
async fn an_invalid_bearer_is_unauthenticated_and_writes_nothing() {
    let dir = TestDir::new("handle-bad");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let status = commands(&channel)
        .record(bearing(counted(7, "x"), "not-a-token"))
        .await
        .expect_err("refused");

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&status).expect("keyed").reason,
        "angzarr-coordinator-unauthenticated"
    );
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
}

/// Why: an `authorization` header that is not `Bearer <secret>` is refused
/// before the gate is asked, under the listener crate's own key, and the
/// gate never sees it (it may be a secret of another scheme).
#[tokio::test]
async fn a_malformed_authorization_is_unauthenticated_before_the_gate() {
    let dir = TestDir::new("handle-malformed");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let status = commands(&channel)
        .record(presenting(counted(7, "x"), "Basic dXNlcjpwYXNz"))
        .await
        .expect_err("refused");

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&status).expect("keyed").reason,
        "angzarr-coordinator-grpc-authorization-not-bearer"
    );
    assert!(
        harness.tokens.identified().is_empty(),
        "the gate was not asked"
    );
}

/// Why: the allowlist is closed. A body kind a principal may not send (a
/// reader's command or fact) and a type it may not send (a writer's
/// command or fact of an unlisted type) are each refused PERMISSION_DENIED
/// naming the operation (decision 14.143; the owner's ruling 2026-12-10,
/// everywhere), the real reasons going to the audit sink, and nothing is
/// written.
#[tokio::test]
async fn a_body_the_allowlist_forbids_is_refused_and_writes_nothing() {
    let dir = TestDir::new("handle-forbidden");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let mut statuses = Vec::new();
    for (book, token) in [
        (command_of(7, "type.invalid/counter.v1.Unlisted", 1), WRITER),
        (command(7, 2), READER),
    ] {
        statuses.push(commands(&channel).handle(bearing(book, token)).await);
    }
    let mut recorded = Vec::new();
    for (book, token) in [
        (fact_of(7, OTHER, b"x", "x"), WRITER),
        (counted(7, "x"), READER),
    ] {
        recorded.push(commands(&channel).record(bearing(book, token)).await);
    }
    let statuses = statuses
        .into_iter()
        .map(|answer| (answer.expect_err("refused"), "handle"))
        .chain(
            recorded
                .into_iter()
                .map(|answer| (answer.expect_err("refused"), "record")),
        );
    for (status, operation) in statuses {
        assert_eq!(status.code(), Code::PermissionDenied);
        let info = error_info(&status).expect("keyed");
        assert_eq!(info.reason, "angzarr-coordinator-permission-denied");
        assert_eq!(
            info.metadata.get("operation").map(String::as_str),
            Some(operation)
        );
    }

    let denied = harness.tokens.denied();
    assert_eq!(denied.len(), 4, "each real reason was audited: {denied:?}");
    assert!(denied[0].contains("TypeNotAllowed"), "{denied:?}");
    assert!(denied[1].contains("BodyKindNotAllowed"), "{denied:?}");
    assert!(denied[2].contains("TypeNotAllowed"), "{denied:?}");
    assert!(denied[3].contains("BodyKindNotAllowed"), "{denied:?}");
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert!(seen[0].pages.is_empty(), "nothing was written");
}

/// Why: revocation takes effect because `still_valid` is asked on every
/// request. The interleaving is forced: a token works, is revoked between
/// two calls, and the second is UNAUTHENTICATED (shown, not hidden) and
/// writes nothing, while another identity is unaffected.
#[tokio::test]
async fn a_request_after_still_valid_goes_false_is_refused() {
    use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
    use angzarr_proto_transport_distributed::v1::ListStreamsRequest;

    let dir = TestDir::new("handle-revoked");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    commands(&channel)
        .record(bearing(counted(7, "before"), WRITER))
        .await
        .expect("applied while valid");
    harness.tokens.revoke("writer");
    let status = commands(&channel)
        .record(bearing(counted(7, "after"), WRITER))
        .await
        .expect_err("refused once revoked");

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(
        error_info(&status).expect("keyed").reason,
        "angzarr-coordinator-unauthenticated"
    );
    // A read by the revoked identity is refused too, as a write is.
    let status = events(&channel, WRITER, from_sequence(7, 0))
        .await
        .expect_err("a revoked identity reads nothing");
    assert_eq!(status.code(), Code::Unauthenticated);
    let status = EventQueryServiceClient::new(channel.clone())
        .list_streams(bearing(ListStreamsRequest { aggregate: None }, WRITER))
        .await
        .map(drop)
        .expect_err("a revoked identity lists nothing");
    assert_eq!(status.code(), Code::Unauthenticated);
    // Only the first fact is in the stream; another identity still reads it.
    let seen = events(&channel, SEVEN, from_sequence(7, 0)).await.unwrap();
    assert_eq!(seen[0].pages.len(), 1);
}

/// Why: a fact is keyed by its origin's external id. Sent twice it is a
/// DUPLICATE the second time (the delivery outcome crosses the wire as it
/// is) and writes no page.
#[tokio::test]
async fn a_duplicate_fact_is_a_duplicate_and_writes_no_page() {
    let dir = TestDir::new("handle-dup");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let first = commands(&channel)
        .record(bearing(counted(7, "same-origin"), WRITER))
        .await
        .expect("applied")
        .into_inner();
    let second = commands(&channel)
        .record(bearing(counted(7, "same-origin"), WRITER))
        .await
        .expect("answered")
        .into_inner();

    assert_eq!(first.delivery(), DeliveryOutcome::Applied);
    assert_eq!(second.delivery(), DeliveryOutcome::Duplicate);
    let seen = events(&channel, WRITER, from_sequence(7, 0)).await.unwrap();
    assert_eq!(seen[0].pages.len(), 1, "one page for two deliveries");
    assert_eq!(seen[0].next_sequence, Some(Sequence::at(1)));
}

/// Why: a read of a stream the gate does not give the principal is
/// refused PERMISSION_DENIED (decision 14.143; the owner's ruling
/// 2026-12-10, accepting that a caller can learn by probing which streams
/// exist), never answered as an absent stream it could take for "no
/// events". An unauthenticated read is refused like a write.
#[tokio::test]
async fn get_events_of_a_stream_the_gate_does_not_own_is_denied_and_needs_a_credential() {
    let dir = TestDir::new("query-owns");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;
    for n in [7, 8] {
        commands(&channel)
            .record(bearing(counted(n, "o"), WRITER))
            .await
            .expect("applied");
    }

    let own = events(&channel, SEVEN, from_sequence(7, 0)).await.unwrap();
    assert_eq!(own[0].pages.len(), 1);
    let other = events(&channel, SEVEN, from_sequence(8, 0))
        .await
        .expect_err("not seven's stream");
    assert_eq!(other.code(), Code::PermissionDenied);
    let info = error_info(&other).expect("keyed");
    assert_eq!(info.reason, "angzarr-coordinator-permission-denied");
    assert_eq!(
        info.metadata.get("operation").map(String::as_str),
        Some("events")
    );

    let status = events(&channel, "nope", from_sequence(7, 0))
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::Unauthenticated);
}

/// An `Accepted` answer's delivery; a refused one is a test failure.
fn accepted(result: CommandResult) -> Accepted {
    match result.answer {
        Some(command_result::Answer::Accepted(accepted)) => accepted,
        other => panic!("expected accepted, got {other:?}"),
    }
}

/// C-0985: a command the business accepts is answered accepted, holding
/// its events with delivery APPLIED; sent again under its command id it is
/// a DUPLICATE that writes nothing.
#[tokio::test]
async fn an_accepted_command_is_answered_with_its_events_and_the_delivery() {
    let dir = TestDir::new("handle-cmd");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let first = accepted(
        commands(&channel)
            .handle(bearing(command(4, 1), WRITER))
            .await
            .expect("answered")
            .into_inner(),
    );
    let again = accepted(
        commands(&channel)
            .handle(bearing(command(4, 1), WRITER))
            .await
            .expect("answered")
            .into_inner(),
    );

    assert_eq!(first.delivery(), DeliveryOutcome::Applied);
    let book = first.events.expect("the command's events");
    assert_eq!(book.pages.len(), 1);
    assert_eq!(again.delivery(), DeliveryOutcome::Duplicate);
    let read = events(&channel, WRITER, from_sequence(4, 0)).await.unwrap();
    assert_eq!(read[0].pages.len(), 1, "written once");
}

/// C-0986: a refusal is the business's answer, not an error (decision
/// 14.124): the call is OK, carrying the typed refusal whole and no text of
/// the coordinator's, and nothing is written.
#[tokio::test]
async fn a_refused_command_is_answered_ok_with_its_typed_refusal() {
    let dir = TestDir::new("handle-refused");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let answer = commands(&channel)
        .handle(bearing(command_of(5, OVERFLOW, 1), WRITER))
        .await
        .expect("the call does not fail")
        .into_inner();

    match answer.answer {
        Some(command_result::Answer::Refused(refusal)) => {
            assert_eq!(refusal.type_url, LIMIT_REACHED);
            assert_eq!(refusal.value, vec![3]);
        }
        other => panic!("expected refused, got {other:?}"),
    }
    let read = events(&channel, WRITER, from_sequence(5, 0)).await.unwrap();
    assert!(read[0].pages.is_empty(), "nothing was written");
}

/// C-0425: HandleAsync answers Empty, nothing of the decision; the command
/// is processed (here, before the answer: the endpoint's choice).
#[tokio::test]
async fn handle_async_answers_empty_and_the_command_is_processed() {
    let dir = TestDir::new("handle-async");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    commands(&channel)
        .handle_async(bearing(command(6, 1), WRITER))
        .await
        .expect("enqueued");

    let read = events(&channel, WRITER, from_sequence(6, 0)).await.unwrap();
    assert_eq!(read[0].pages.len(), 1);
}

/// C-1069: an input that names neither provenance arm is malformed:
/// INVALID_ARGUMENT, whichever verb carries it, and nothing is written.
#[tokio::test]
async fn an_input_with_no_provenance_is_invalid_argument() {
    let dir = TestDir::new("handle-provenance");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;

    let mut bare_command = command(3, 1);
    let page: &mut CommandPage = bare_command.page.as_mut().unwrap();
    page.provenance = None;
    let mut bare_fact: ReferenceBook = counted(3, "x");
    let page: &mut FactPage = bare_fact.page.as_mut().unwrap();
    page.provenance = None;
    let statuses = [
        commands(&channel)
            .handle(bearing(bare_command, WRITER))
            .await
            .expect_err("refused"),
        commands(&channel)
            .record(bearing(bare_fact, WRITER))
            .await
            .expect_err("refused"),
    ];

    for status in statuses {
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            error_info(&status).expect("keyed").reason,
            "angzarr-coordinator-no-provenance"
        );
    }
    let read = events(&channel, WRITER, from_sequence(3, 0)).await.unwrap();
    assert!(read[0].pages.is_empty(), "nothing was written");
}

/// C-1054, C-1055, C-1058: EndEdition ends every stream forked into the
/// edition (one EditionEnded each, nothing removed); an edition with no
/// fork is NOT_FOUND, and main (the empty name) cannot be ended. Only an
/// administrator may end one: anyone else is refused PERMISSION_DENIED and
/// nothing is written (C-1085, decision 14.143).
#[tokio::test]
async fn end_edition_ends_every_forked_stream_and_is_an_administrators() {
    use angzarr_ports::contract::fork;
    use angzarr_ports::{EventRead, StreamRef};
    use angzarr_proto_transport_distributed::v1::edition_admin_service_client::EditionAdminServiceClient;
    use angzarr_proto_transport_distributed::v1::EndEditionRequest;

    let dir = TestDir::new("end-edition");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;
    let root = angzarr_proto::uuid::Uuid::try_from(&cover(2).root.unwrap()).unwrap();
    let stream = StreamRef {
        aggregate: AGGREGATE,
        root,
        edition: Some("what-if"),
    };
    fork(&*harness.store, stream).await;
    let mut admin = EditionAdminServiceClient::new(channel.clone());
    let end = |name: &str| EndEditionRequest {
        name: name.to_string(),
    };

    let denied = admin
        .end_edition(bearing(end("what-if"), WRITER))
        .await
        .expect_err("not the writer's");
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert_eq!(
        error_info(&denied).map(|info| info.reason).as_deref(),
        Some("angzarr-coordinator-permission-denied")
    );
    let untouched = EventRead::read(&*harness.store, stream, 0, None)
        .await
        .unwrap();
    assert!(
        !untouched.pages.iter().any(angzarr_ports::is_ended),
        "nothing is written for a denied caller"
    );
    admin
        .end_edition(bearing(end("what-if"), counter::ADMIN))
        .await
        .expect("ended");
    let read = EventRead::read(&*harness.store, stream, 0, None)
        .await
        .unwrap();
    let ended: Vec<&EventPage> = read
        .pages
        .iter()
        .filter(|page| angzarr_ports::is_ended(page))
        .collect();
    assert_eq!(ended.len(), 1, "one EditionEnded: {:?}", read.pages);

    let missing = admin
        .end_edition(bearing(end("never"), counter::ADMIN))
        .await
        .expect_err("no such edition");
    assert_eq!(missing.code(), Code::NotFound);
    let main = admin
        .end_edition(bearing(end(""), counter::ADMIN))
        .await
        .expect_err("main is unnamed");
    assert_eq!(main.code(), Code::InvalidArgument);
}

/// C-0832, C-0957, C-1086, C-1220: ListStreams answers one stream per
/// stream, its cover and its head (decision 14.166), of every aggregate or
/// of the one asked for; each one the caller may list (a
/// stream is a filter: another's stream is absent); a caller that may not
/// list at all is refused PERMISSION_DENIED, never answered an empty list
/// it could take for "no streams" (decision 14.143).
#[tokio::test]
async fn list_streams_answers_each_listable_stream_of_the_aggregate_asked() {
    use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
    use angzarr_proto_transport_distributed::v1::ListStreamsRequest;
    use tokio_stream::StreamExt;

    let dir = TestDir::new("list-streams");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;
    for n in [7, 8] {
        commands(&channel)
            .record(bearing(counted(n, "o"), WRITER))
            .await
            .expect("applied");
    }
    let list = |aggregate: Option<&str>, token: &str| {
        let mut q = EventQueryServiceClient::new(channel.clone());
        let request = ListStreamsRequest {
            aggregate: aggregate.map(str::to_string),
        };
        let token = token.to_string();
        async move {
            let mut heads: Vec<_> = q
                .list_streams(bearing(request, &token))
                .await
                .expect("listed")
                .into_inner()
                .collect::<Result<Vec<_>, _>>()
                .await
                .expect("streamed")
                .into_iter()
                .map(|head| {
                    let next = head.next_sequence.map(|at| at.sequence);
                    (head.cover.unwrap_or_default(), next)
                })
                .collect();
            heads.sort_by_key(|(cover, _)| cover.root.clone().unwrap_or_default().value);
            heads
        }
    };

    let both = [(cover(7), Some(1)), (cover(8), Some(1))];
    assert_eq!(list(None, WRITER).await, both, "each with its head");
    assert_eq!(list(Some(AGGREGATE), WRITER).await, both);
    assert_eq!(list(Some("payment"), WRITER).await, []);
    assert_eq!(list(None, SEVEN).await, [(cover(7), Some(1))]);
    let mut q = EventQueryServiceClient::new(channel.clone());
    let denied = q
        .list_streams(bearing(ListStreamsRequest { aggregate: None }, READER))
        .await
        .map(|_| ())
        .expect_err("a reader may not list");
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert_eq!(
        error_info(&denied).map(|info| info.reason).as_deref(),
        Some("angzarr-coordinator-permission-denied")
    );
}

/// Why: a listing is a filter, not a request (review r4 F15): a caller
/// answered OK with the streams it owns was refused nothing, so the audit
/// sink, the record of refusals, is told nothing of the streams filtered
/// out; otherwise every listing writes one refusal per foreign stream,
/// burying the real ones. A caller that may not list at all is refused,
/// and that refusal is audited.
#[tokio::test]
async fn a_filtered_listing_is_not_audited_and_a_refused_one_is() {
    use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
    use angzarr_proto_transport_distributed::v1::ListStreamsRequest;
    use tokio_stream::StreamExt;

    let dir = TestDir::new("list-audit");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;
    for n in [7, 8, 9] {
        commands(&channel)
            .record(bearing(counted(n, "o"), WRITER))
            .await
            .expect("applied");
    }
    let mut q = EventQueryServiceClient::new(channel.clone());
    let listed: Vec<_> = q
        .list_streams(bearing(ListStreamsRequest { aggregate: None }, SEVEN))
        .await
        .expect("listed")
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await
        .expect("streamed");
    let listed: Vec<_> = listed.into_iter().map(|head| head.cover).collect();
    assert_eq!(listed, [Some(cover(7))]);
    assert_eq!(harness.tokens.denied(), Vec::<String>::new());
    q.list_streams(bearing(ListStreamsRequest { aggregate: None }, READER))
        .await
        .map(|_| ())
        .expect_err("a reader may not list");
    assert_eq!(harness.tokens.denied().len(), 1, "the refusal, audited");
}

/// Why: the RPCs not served say so with a typed status (key and
/// operation), never answering as if they had run.
#[tokio::test]
async fn the_other_rpcs_are_unimplemented_with_a_typed_status() {
    use angzarr_proto_transport_distributed::v1::edition_admin_service_client::EditionAdminServiceClient;
    use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
    use angzarr_proto_transport_distributed::v1::{
        CorrelationQuery, ForkStreamRequest, ListEditionsRequest,
    };

    let dir = TestDir::new("unimplemented");
    let harness = serve(socket(&dir)).await;
    let channel = support::uds(&harness.path).await;
    let mut q = EventQueryServiceClient::new(channel.clone());
    let mut admin = EditionAdminServiceClient::new(channel.clone());

    let statuses = [
        (
            "get_event_book",
            q.get_event_book(bearing(from_sequence(7, 0), WRITER))
                .await
                .unwrap_err(),
        ),
        (
            "get_correlated_events",
            q.get_correlated_events(bearing(CorrelationQuery::default(), WRITER))
                .await
                .unwrap_err(),
        ),
        (
            "fork_stream",
            admin
                .fork_stream(bearing(ForkStreamRequest::default(), WRITER))
                .await
                .unwrap_err(),
        ),
        (
            "list_editions",
            admin
                .list_editions(bearing(ListEditionsRequest::default(), WRITER))
                .await
                .unwrap_err(),
        ),
    ];

    for (operation, status) in statuses {
        assert_eq!(status.code(), Code::Unimplemented, "{operation}");
        let info = error_info(&status).expect("keyed");
        assert_eq!(
            info.reason, "angzarr-coordinator-unimplemented",
            "{operation}"
        );
        assert_eq!(
            info.metadata.get("operation").map(String::as_str),
            Some(operation)
        );
    }
}

/// Why: a server that is told to stop stops: shutdown is graceful and
/// returns Ok, the socket file is gone, and nobody can connect any more.
#[tokio::test]
async fn the_server_stops_cleanly() {
    let dir = TestDir::new("handle-stop");
    let harness = serve(socket(&dir)).await;
    let path = harness.path.clone();
    let channel = support::uds(&path).await;
    commands(&channel)
        .record(bearing(counted(7, "once"), WRITER))
        .await
        .expect("serves until told to stop");
    drop(channel);

    tokio::time::timeout(Duration::from_secs(300), harness.running.shutdown())
        .await
        .expect("shutdown returns")
        .expect("and cleanly");

    assert!(!path.exists(), "the socket is removed on shutdown");
    assert!(
        tokio::net::UnixStream::connect(&path).await.is_err(),
        "nobody connects to a stopped server"
    );
}

/// Why: the permissive `Trusted` gate asks for no credential: a request
/// with none is served (the single-user local server), so the bearer is
/// optional input to a gate, not a requirement of the transport.
#[tokio::test]
async fn a_trusted_gate_serves_a_request_with_no_credential() {
    let dir = TestDir::new("handle-trusted");
    let path = socket(&dir);
    let running = counter::serve_trusted(path.clone()).await;
    let channel = support::uds(&path).await;

    let answered = commands(&channel)
        .record(tonic::Request::new(counted(7, "t")))
        .await
        .expect("served")
        .into_inner();

    assert_eq!(answered.delivery(), DeliveryOutcome::Applied);
    running.shutdown().await.expect("stops");
}
