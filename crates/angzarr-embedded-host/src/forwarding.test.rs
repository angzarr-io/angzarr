//! A write-only application: an [`App`] whose every domain is remote
//! ([`Registry::remote`] over a [`RemoteCoordinator`]), owning none, over
//! a memory store. It forwards a client's command and fact to the
//! coordinator that owns the domain ([`crate::served`]) and keeps nothing
//! of its own, but for the dead letter of a fact it gave up on.

use std::time::Duration;

use angzarr_embedded::v1::{
    command_page, Command, CommandBook, CommandPage, DeliveryOutcome, Fact, FactOrigin, Uuid,
};
use angzarr_embedded::{
    Failure, Handled, KernelError, OnRetryable, Recovery, Registry, Sampled, Timestamp,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::Export;
use tonic::transport::Channel;

use crate::served::{
    any, cover, nowhere, serve, table_registry, ARRIVE, ARRIVED, DOMAIN, SEAT, SEATED, TOKEN,
};
use crate::{App, OneStore, RemoteCoordinator};

/// The runner: every domain it sends to is the coordinator's on
/// `channel`, over a store of its own; a retryable failure is retried once, at once.
async fn runner(channel: Channel) -> App<OneStore<MemoryStore>> {
    let mut registry = Registry::new();
    let port = RemoteCoordinator::new(channel)
        .presenting(TOKEN)
        .expect("a visible-ASCII token");
    registry.remote(DOMAIN, port).expect("routes");
    App::builder(OneStore::new(MemoryStore::new()), registry)
        .on_retryable(OnRetryable {
            max_retries: 1,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            ..OnRetryable::default()
        })
        .start()
        .await
}

fn sampled(n: u8) -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// A client's command for stream `n`, its id left to the runner.
fn seat(n: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            body: Some(command_page::Body::Command(Command {
                payload: Some(any(SEAT)),
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

/// A client's fact for stream `n`, recorded under `origin`.
fn arrive(n: u8, origin: &str) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            body: Some(command_page::Body::Fact(Fact {
                payload: Some(any(ARRIVE)),
                origin: Some(FactOrigin {
                    external_id: origin.to_string(),
                    description: "a test".to_string(),
                }),
            })),
            ..CommandPage::default()
        }),
    }
}

/// The rows a store keeps, every kind of them.
async fn rows(store: &MemoryStore) -> usize {
    store.export().await.expect("exports").len()
}

/// WHY: a per-session runner writes its session's facts and commands to
/// the daemon and owns no domain (ctxloom's design, D16). It can be the
/// kernel itself, `Registry::remote` for every domain, only if that kernel
/// forwards with nothing written locally: no events, no positions, no
/// outbox, no snapshots. The events must land on the owner's streams, and
/// the runner's own store must stay empty, so any store will do.
#[tokio::test]
async fn a_runner_whose_every_domain_is_remote_forwards_and_writes_nothing_locally() {
    let served = serve().await;
    let runner = runner(served.channel().await).await;

    let seated = runner.handle(seat(1), &sampled(1)).await.expect("applied");
    let arrived = runner
        .handle(arrive(2, "arrival-1"), &sampled(2))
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
        .handle(arrive(3, "arrival-2"), &sampled(1))
        .await
        .expect("recorded");
    let again = runner
        .handle(arrive(3, "arrival-2"), &sampled(2))
        .await
        .expect("a duplicate");

    assert_eq!(again.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(served.events(&cover(3)).await.len(), 1);
    assert_eq!(rows(runner.store()).await, 0);
}

/// WHY: a fact states the past and is never refused, so one the owner
/// could not be reached for is dead-lettered (decision 14.109), and the
/// letter is the runner's to keep: a write-only runner still needs a store
/// that keeps dead letters. Its sender is answered that it was
/// dead-lettered, and the letter is the one row the store holds.
#[tokio::test]
async fn a_fact_the_owner_could_not_be_reached_for_is_dead_lettered_locally() {
    let runner = runner(nowhere()).await;

    let failed = runner
        .handle(arrive(4, "arrival-3"), &sampled(1))
        .await
        .err()
        .expect("not reached");

    assert!(
        matches!(
            &failed,
            Failure::Kernel(KernelError::FactDeadLettered { .. })
        ),
        "{failed:?}"
    );
    assert_eq!(rows(runner.store()).await, 1, "the dead letter, kept here");
}

/// WHY: a command's failure is its caller's (decision 14.109): one the
/// owner could not be reached for is answered retryable and leaves
/// nothing here.
#[tokio::test]
async fn a_command_the_owner_could_not_be_reached_for_is_its_callers_and_leaves_nothing() {
    let runner = runner(nowhere()).await;

    let failed = runner
        .handle(seat(5), &sampled(1))
        .await
        .err()
        .expect("not reached");

    assert_eq!(failed.recovery(), Recovery::Retry, "{failed:?}");
    assert_eq!(rows(runner.store()).await, 0);
}

/// WHY: a runner's command and the daemon's own handling of it are one
/// act (ctxloom's session runner, remote or local). The same command book
/// must record the same event payloads on its stream whether it is sent
/// through `Registry::remote` to a served coordinator (identify, allowlist,
/// reach, owns, stamp, handle) or handled by the domain locally, and a
/// repeat of it must be refused DUPLICATE with those same events in both.
/// Per-run ids and timestamps are not compared.
#[tokio::test]
async fn a_command_sent_remotely_and_handled_locally_records_and_refuses_alike() {
    let served = serve().await;
    let remote = runner(served.channel().await).await;
    let local = App::builder(OneStore::new(MemoryStore::new()), table_registry())
        .start()
        .await;
    let payloads = |pages: Vec<angzarr_embedded::v1::EventPage>| -> Vec<(String, Vec<u8>)> {
        (pages.iter())
            .filter_map(angzarr_embedded::angzarr_router::page_event)
            .map(|event| (event.type_url.clone(), event.value.clone()))
            .collect()
    };

    let sent = remote.handle(seat(6), &sampled(1)).await.expect("applied");
    let handled = local.handle(seat(6), &sampled(1)).await.expect("applied");
    let sent_again = remote
        .handle(seat(6), &sampled(1))
        .await
        .expect("a duplicate");
    let handled_again = local
        .handle(seat(6), &sampled(1))
        .await
        .expect("a duplicate");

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
