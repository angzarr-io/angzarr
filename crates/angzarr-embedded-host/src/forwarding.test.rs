//! A write-only application: an [`App`] whose every aggregate is remote
//! ([`Registry::remote`] over a [`RemoteCoordinator`]), owning none, over
//! a memory store. It forwards a client's command and fact to the
//! coordinator that owns the aggregate ([`crate::served`]) and keeps nothing
//! of its own.

use angzarr_proto::time::SignedDuration;

use angzarr_embedded::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, DeliveryOutcome,
    FactOrigin, FactPage, ReferenceBook, Uuid,
};
use angzarr_embedded::Remote;
use angzarr_embedded::{BoxFuture, Failure, Handled, KernelError, OnRetryable, Recovery, Registry};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::Export;
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::BearerInterceptor;
use tonic::transport::Channel;

use crate::remote::tests::{connected, unwritable, Held};
use crate::served::{
    any, cover, nowhere, serve, table_registry, AGGREGATE, ARRIVE, ARRIVED, SEAT, SEATED, TOKEN,
};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_grpc::Server;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
use angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use std::sync::Arc;

use crate::{App, RemoteCoordinator, RemoteStreams};

/// The runner: every aggregate it sends to is the coordinator's on
/// `channel`, over a store of its own; a retryable failure is retried once, at once.
async fn runner(channel: Channel) -> App<Arc<MemoryStore>> {
    let mut registry = Registry::new();
    let bearer = BearerInterceptor::new(TOKEN).expect("a visible-ASCII token");
    let client =
        CommandHandlerCoordinatorServiceClient::with_interceptor(channel.clone(), bearer.clone());
    let port = RemoteCoordinator::new(AGGREGATE, client, Arc::new(crate::TokioTime::new()));
    let client = StreamAdminServiceClient::with_interceptor(channel, bearer);
    let streams = RemoteStreams::new(AGGREGATE, client, Arc::new(crate::TokioTime::new()));
    (registry.remote(AGGREGATE, Remote::new(port).deletes(streams))).expect("routes");
    App::builder(
        Arc::new(MemoryStore::new()),
        registry,
        crate::TokioTime::new(),
    )
    .spawn_on(crate::counted::current())
    .traces(Arc::new(angzarr_ports::trace::OpenTelemetry))
    .on_retryable(OnRetryable {
        max_retries: 1,
        backoff: angzarr_embedded::Backoff {
            initial: SignedDuration::ZERO,
            max: SignedDuration::ZERO,
            ..OnRetryable::default().backoff
        },
        ..OnRetryable::default()
    })
    .start()
    .await
    .expect("the app starts")
}

/// A client's command `n`, for stream `n`.
fn seat(n: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            payload: Some(any(SEAT)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

/// A client's fact for stream `n`, recorded under `origin`.
fn arrive(n: u8, origin: &str) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover(n)),
        page: Some(FactPage {
            payload: Some(any(ARRIVE)),
            provenance: Some(fact_page::Provenance::External(FactOrigin {
                external_id: origin.to_string(),
                description: "a test".to_string(),
            })),
            ..FactPage::default()
        }),
    }
}

/// What an accepted command came to. Panics on a refusal.
fn accepted(answer: angzarr_embedded::Answer) -> Handled {
    answer.accepted().expect("accepted, not refused")
}

/// The rows a store keeps, every kind of them.
async fn rows(store: &MemoryStore) -> usize {
    store.export().await.expect("exports").len()
}

/// WHY: a per-session runner writes its session's facts and commands to
/// the daemon and owns no aggregate (ctxloom's design, D16). It can be the
/// kernel itself, `Registry::remote` for every aggregate, only if that kernel
/// forwards with nothing written locally: no events, no positions,
/// no snapshots. The events must land on the owner's streams, and
/// the runner's own store must stay empty, so any store will do.
#[tokio::test]
async fn a_runner_whose_every_aggregate_is_remote_forwards_and_writes_nothing_locally() {
    let served = serve().await;
    let runner = runner(served.channel().await).await;

    let seated = accepted(runner.handle(seat(1)).await.expect("applied"));
    let arrived = runner
        .record(arrive(2, "arrival-1"))
        .await
        .expect("recorded");

    assert!(matches!(seated, Handled::Applied(_)), "applied");
    assert_eq!(arrived.delivery(), DeliveryOutcome::Applied);
    let events = |pages: Vec<angzarr_embedded::v1::EventPage>| -> Vec<String> {
        (pages.iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .map(|event| event.type_url.clone())
            .collect()
    };
    assert_eq!(
        events(served.events(&cover(1)).await),
        [any(SEATED).type_url]
    );
    assert_eq!(
        events(served.events(&cover(2)).await),
        [any(ARRIVED).type_url]
    );
    assert_eq!(rows(runner.store()).await, 0, "nothing kept locally");
}

/// WHY: a retry through the runner must be deduplicated by the owner, not
/// the runner: the runner keeps no record of what it sent, so a resent
/// fact (same origin) is answered DUPLICATE by the daemon, written once
/// there, and still nothing is kept here.
#[tokio::test]
async fn a_resent_fact_is_a_duplicate_there_and_nothing_is_kept_here() {
    let served = serve().await;
    let runner = runner(served.channel().await).await;

    runner
        .record(arrive(3, "arrival-2"))
        .await
        .expect("recorded");
    let again = runner
        .record(arrive(3, "arrival-2"))
        .await
        .expect("a duplicate");

    assert_eq!(again.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(served.events(&cover(3)).await.len(), 1);
    assert_eq!(rows(runner.store()).await, 0);
}

/// WHY: a fact is never dead-lettered (decision 14.120): one the owner
/// could not be reached for is answered retryable, so its sender retries,
/// and nothing is kept here.
#[tokio::test]
async fn a_fact_the_owner_could_not_be_reached_for_is_answered_retryable_and_leaves_nothing() {
    let runner = runner(nowhere()).await;

    let failed = runner
        .record(arrive(4, "arrival-3"))
        .await
        .err()
        .expect("not reached");

    assert_eq!(failed.recovery(), Recovery::Retry, "{failed:?}");
    assert_eq!(rows(runner.store()).await, 0, "no dead letter kept");
}

/// WHY: a command's failure is its caller's (decision 14.109): one the
/// owner could not be reached for is answered retryable and leaves
/// nothing here.
#[tokio::test]
async fn a_command_the_owner_could_not_be_reached_for_is_its_callers_and_leaves_nothing() {
    let runner = runner(nowhere()).await;

    let failed = runner.handle(seat(5)).await.expect_err("not reached");

    assert_eq!(failed.recovery(), Recovery::Retry, "{failed:?}");
    assert_eq!(rows(runner.store()).await, 0);
}

/// WHY: a runner's command and the daemon's own handling of it are one
/// act (ctxloom's session runner, remote or local). The same command book
/// must record the same event payloads on its stream whether it is sent
/// through `Registry::remote` to a served coordinator (identify, allowlist,
/// reach, owns, stamp, handle) or handled by the aggregate locally, and a
/// repeat of it must be refused DUPLICATE with those same events in both.
/// Per-run ids and timestamps are not compared.
#[tokio::test]
async fn a_command_sent_remotely_and_handled_locally_records_and_refuses_alike() {
    let served = serve().await;
    let remote = runner(served.channel().await).await;
    let local = App::builder(
        Arc::new(MemoryStore::new()),
        table_registry(),
        crate::TokioTime::new(),
    )
    .spawn_on(crate::counted::current())
    .start()
    .await
    .expect("the app starts");
    let payloads = |pages: Vec<angzarr_embedded::v1::EventPage>| -> Vec<(String, Vec<u8>)> {
        (pages.iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .map(|event| (event.type_url.clone(), event.value.to_vec()))
            .collect()
    };

    let sent = accepted(remote.handle(seat(6)).await.expect("applied"));
    let handled = accepted(local.handle(seat(6)).await.expect("applied"));
    let sent_again = accepted(remote.handle(seat(6)).await.expect("a duplicate"));
    let handled_again = accepted(local.handle(seat(6)).await.expect("a duplicate"));

    assert_eq!(sent.delivery(), DeliveryOutcome::Applied);
    assert_eq!(handled.delivery(), sent.delivery());
    assert_eq!(sent_again.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(handled_again.delivery(), sent_again.delivery());
    let remote_events = payloads(served.events(&cover(6)).await);
    assert_eq!(
        remote_events,
        payloads(local.events(&cover(6)).await.expect("reads"))
    );
    assert_eq!(remote_events, [(any(SEATED).type_url, Vec::new())]);
    let answered = |handled: &Handled| -> Vec<(String, Vec<u8>)> {
        payloads(
            handled
                .books()
                .into_iter()
                .flat_map(|book| book.pages)
                .collect(),
        )
    };
    assert_eq!(answered(&handled_again), answered(&sent_again));
}

/// A coordinator that holds each command, and is sent nothing else.
#[derive(Default)]
struct Holding(Held);

impl CommandHandlerCoordinatorService for Holding {
    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            self.0.answer().await;
            Ok(CommandResult::default())
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        unreachable!("the fact cannot be encoded")
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("nothing is waited for")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("nothing is waited for")
    }
}

/// WHY: every command of a runner goes over one connection. A command or a
/// fact that cannot be encoded is a crash of its own call, answered as a
/// handler's is; another sender's command, in flight on that connection, is
/// neither lost nor sent again.
#[tokio::test]
async fn what_cannot_be_encoded_fails_no_other_command_on_the_connection() {
    let owner = Arc::new(Holding::default());
    let served = CommandHandlerCoordinatorServiceServer::new(Server(Arc::clone(&owner)));
    let channel = connected(tonic::service::Routes::new(served)).await;
    let runner = runner(channel).await;

    let (mut command, mut fact) = (seat(2), arrive(3, "arrival-4"));
    command.page.as_mut().unwrap().payload = Some(unwritable());
    fact.page.as_mut().unwrap().payload = Some(unwritable());
    let others = async {
        let command = runner.handle(command).await.map(drop);
        let fact = runner.record(fact).await.map(drop);
        [command.map_err(cause), fact.map_err(cause)]
    };
    let innocent = runner.handle(seat(1));
    let (innocent, others) = owner.0.beside(innocent, others).await;
    let crash = || Err("ANGZARR_REASON_HANDLER_PANICKED".to_string());
    assert_eq!(others, [crash(), crash()]);
    accepted(innocent.expect("answered"));
}

/// The cause that a failed call names.
fn cause(failed: Failure<std::convert::Infallible>) -> String {
    match failed {
        Failure::Kernel(KernelError::Router(error)) => error.args["cause"].clone(),
        other => panic!("the call's: {other:?}"),
    }
}

/// WHY (C-2402, ruling 576): a request that crosses from one program to another is one
/// request to whoever looks for why it was slow. Its trace goes over the wire, so the
/// other's steps stand under the one that sent it there.
#[tokio::test]
async fn a_request_that_another_application_handles_is_one_trace_over_both() {
    let traced = crate::traced::Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let served = serve().await;
    let runner = runner(served.channel().await).await;
    accepted(runner.handle(seat(1)).await.expect("applied"));
    let fact = runner.record(arrive(2, "arrival-1")).await;
    fact.expect("recorded");

    let sent = traced.named("send");
    assert_eq!(sent.len(), 2, "{:?}", traced.steps());
    for (name, sent) in ["command", "fact"].into_iter().zip(sent) {
        let handled = traced.named(name);
        let [handled] = &handled[..] else {
            panic!("one {name}: {handled:?}");
        };
        assert_eq!((handled.trace, handled.under), (sent.trace, Some(sent.id)));
        assert!(handled.from_text, "over the wire");
        for field in ["angzarr.aggregate", "angzarr.root", "messaging.message.id"] {
            assert!(!handled.field(field).is_empty(), "{field}");
            assert_eq!(handled.field(field), sent.field(field), "{field}");
        }
    }
}
