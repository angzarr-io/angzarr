//! What a REMOTE PROJECTOR must do on the wire, beyond the bus suite
//! (bus_contract.rs): push in commit order, credit and the drop of a slow
//! subscriber with a lossless catch-up, tombstones, listing with a domain
//! filter, ownership, and the bearer. Every test drives a real SQLite file
//! (the writer's) served over loopback gRPC; its commits are published to
//! the hub as the kernel's projector step does.

mod support;

use std::time::Duration;

use angzarr_bus::{stop, Delivery, Opening, Scope, Settle, Sink, StopHandle, Transport};
use angzarr_bus::{Body, Credit, OrderingKey};
use angzarr_ports::contract::{fork, main_stream};
use angzarr_ports::{EventRead, StreamRef};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_tail::v1::follow_upstream::Item;
use angzarr_proto_transport_tail::v1::remote_projector_service_client::RemoteProjectorServiceClient;
use angzarr_proto_transport_tail::v1::{FollowRequest, FollowUpstream, ListStreamsRequest};
use angzarr_store_remote::{RemoteProjectorTransport, RemoteStore};
use support::{serve, serve_with, Served, FOLLOWER, PATIENCE, QUIET, READER, SEVEN};
use tonic::codegen::tokio_stream::{self, Stream, StreamExt};
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Streaming};

fn account(n: u8) -> StreamRef<'static> {
    main_stream("account", n)
}

fn seven() -> StreamRef<'static> {
    main_stream("account", 7)
}

/// `message` as a request presenting `token` (none: no credential).
fn presenting<T>(message: T, token: Option<&str>) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(token) = token {
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).expect("ascii"),
        );
    }
    request
}

fn follow(domains: &[&str], credit: u32) -> impl Stream<Item = FollowUpstream> + Send + 'static {
    upstream(vec![open_item(domains, credit)])
}

fn open_item(domains: &[&str], credit: u32) -> FollowUpstream {
    FollowUpstream {
        item: Some(Item::Open(FollowRequest {
            name: "tail-test".to_string(),
            domains: domains.iter().map(|d| d.to_string()).collect(),
            credit,
            present: Vec::new(),
        })),
    }
}

/// A call's upstream: `items`, then silence with the call still open.
fn upstream(items: Vec<FollowUpstream>) -> impl Stream<Item = FollowUpstream> + Send + 'static {
    tokio_stream::iter(items).chain(tokio_stream::pending())
}

async fn joined(
    served: &Served,
    token: &str,
    request: impl Stream<Item = FollowUpstream> + Send + 'static,
) -> Streaming<EventBook> {
    let mut client = RemoteProjectorServiceClient::new(served.channel().await);
    client
        .follow(presenting(request, Some(token)))
        .await
        .expect("joins")
        .into_inner()
}

/// The next book, in time.
async fn next(books: &mut Streaming<EventBook>) -> EventBook {
    tokio::time::timeout(PATIENCE, books.message())
        .await
        .expect("a book came in time")
        .expect("no error")
        .expect("the stream is open")
}

async fn listed(served: &Served, token: &str, domain: Option<&str>) -> Vec<Cover> {
    let mut client = RemoteProjectorServiceClient::new(served.channel().await);
    let mut covers = client
        .list_streams(presenting(
            ListStreamsRequest {
                domain: domain.map(str::to_string),
            },
            Some(token),
        ))
        .await
        .expect("lists")
        .into_inner();
    let mut out = Vec::new();
    while let Some(cover) = covers.message().await.expect("no error") {
        out.push(cover);
    }
    out
}

// ------------------------------------------------------------- listing

/// Why: a subscriber's catch-up finds what exists by listing; `ListStreams`
/// answers every stream of every domain in the store's order (domain, main
/// first, edition, root), and with the optional domain filter, one domain's.
#[tokio::test]
async fn list_streams_answers_every_stream_and_a_domain_with_the_filter() {
    let served = serve("tail-list").await;
    for stream in [main_stream("ledger", 1), account(2), account(1)] {
        served.writer.append(stream, 1).await;
    }
    let all: Vec<Cover> = [account(1), account(2), main_stream("ledger", 1)]
        .iter()
        .map(|s| s.to_cover())
        .collect();
    assert_eq!(listed(&served, FOLLOWER, None).await, all);
    assert_eq!(listed(&served, FOLLOWER, Some("account")).await, all[..2]);
    assert!(listed(&served, FOLLOWER, Some("nothing")).await.is_empty());

    // The query service's own ListStreams (the filter unset) lists the same.
    let mut query = EventQueryServiceClient::new(served.channel().await);
    let mut covers = query
        .list_streams(presenting((), Some(FOLLOWER)))
        .await
        .unwrap()
        .into_inner();
    let mut over_the_wire = Vec::new();
    while let Some(cover) = covers.message().await.unwrap() {
        over_the_wire.push(cover);
    }
    assert_eq!(over_the_wire, all);
}

/// Why: the remote store's reads are the bus's recovery and catch-up: what
/// the writer holds, read back whole, by range, its head and one domain's
/// covers, as a local `EventRead` answers.
#[tokio::test]
async fn the_remote_store_reads_what_the_writer_holds() {
    let served = serve("tail-read").await;
    served.writer.append(account(1), 4).await;
    served.writer.append(main_stream("ledger", 1), 1).await;
    let remote = served.remote().await;
    let read = remote.read(account(1), 1, Some(3)).await.unwrap();
    assert_eq!(
        read.pages.iter().map(|p| p.sequence).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(read.next_sequence, 4, "the head, whatever range was read");
    assert_eq!(remote.head(account(1)).await.unwrap().next_sequence, 4);
    assert_eq!(
        remote.covers("account").await.unwrap(),
        [account(1).to_cover()]
    );
    let absent = remote.read(account(9), 0, None).await.unwrap();
    assert_eq!((absent.pages.len(), absent.next_sequence), (0, 0));
}

/// Why: ownership is the gate's: an identity that owns only some streams is
/// listed, pushed and read only those, and a stream it does not own reads as
/// absent, never as refused.
#[tokio::test]
async fn a_subscriber_is_told_only_of_the_streams_it_owns() {
    let served = serve("tail-owned").await;
    served.writer.append(account(1), 2).await;
    served.writer.append(seven(), 3).await;
    assert_eq!(listed(&served, SEVEN, None).await, [seven().to_cover()]);

    let mut books = joined(&served, SEVEN, follow(&["account"], 8)).await;
    served.writer.append(account(1), 1).await;
    served.writer.append(seven(), 1).await;
    let book = next(&mut books).await;
    assert_eq!(
        book.cover,
        Some(seven().to_cover()),
        "the other stream is not pushed"
    );

    let remote = served.remote_as(SEVEN).await;
    let hidden = remote.read(account(1), 0, None).await.unwrap();
    assert_eq!((hidden.pages.len(), hidden.next_sequence), (0, 0));
}

// -------------------------------------------------------------- the push

/// Why: the push is the committed books at the kernel's projector step: each
/// stream's pages arrive in commit order, whole, with no snapshot, and a
/// stream's books never overtake one another, whatever the other streams do.
#[tokio::test]
async fn pushed_books_are_in_commit_order_per_stream_with_no_snapshot() {
    let served = serve("tail-order").await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 16)).await;
    for round in 0..3 {
        served.writer.append(account(1), 2).await;
        served.writer.append(account(2), 1).await;
        let _ = round;
    }
    let mut seen: std::collections::BTreeMap<Vec<u8>, Vec<u64>> = Default::default();
    for _ in 0..6 {
        let book = next(&mut books).await;
        assert!(book.snapshot.is_none(), "events only");
        let root = book
            .cover
            .as_ref()
            .unwrap()
            .root
            .as_ref()
            .unwrap()
            .value
            .to_vec();
        seen.entry(root)
            .or_default()
            .extend(book.pages.iter().map(|p| p.sequence));
    }
    let by: Vec<Vec<u64>> = seen.into_values().collect();
    assert_eq!(by, [vec![0, 1, 2, 3, 4, 5], vec![0, 1, 2]]);
}

/// Why: only the domains asked for are pushed.
#[tokio::test]
async fn only_the_followed_domains_are_pushed() {
    let served = serve("tail-domains").await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 16)).await;
    served.writer.append(main_stream("ledger", 1), 1).await;
    served.writer.append(account(1), 1).await;
    let book = next(&mut books).await;
    assert_eq!(book.cover.unwrap().domain, "account");
}

/// Books a subscriber that reads nothing is sent: more than its credit, the
/// window of the connection (hyper's 2 MiB per stream) and the pump's own
/// buffers hold together.
const BOOKS: u64 = 24;

/// Why: the writer never blocks on a subscriber. One that stops reading
/// fills its credit's places (the books exceed the connection's window, so
/// nothing leaves them) and is DROPPED (its stream ends RESOURCE_EXHAUSTED,
/// the writer's commits all landing meanwhile); it then catches up from the
/// last sequence it held through the remote store and rejoins, and what it
/// saw is every event exactly once: no loss, no duplicate.
#[tokio::test]
async fn a_slow_subscriber_is_dropped_then_catches_up_with_no_loss_or_duplicate() {
    let served = serve_with("tail-credit", 2).await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 2)).await;
    // It reads nothing while the writer commits many large books.
    tokio::time::timeout(PATIENCE, async {
        for _ in 0..BOOKS {
            served.writer.append_sized(account(1), 1, 1024 * 1024).await;
        }
    })
    .await
    .expect("the writer is never held up by a subscriber");

    let mut held = Vec::new();
    let ended = loop {
        match tokio::time::timeout(PATIENCE, books.message())
            .await
            .expect("in time")
        {
            Ok(Some(book)) => held.extend(book.pages.iter().map(|p| p.sequence)),
            Ok(None) => panic!("dropped with a status, not a clean end"),
            Err(status) => break status,
        }
    };
    assert_eq!(ended.code(), Code::ResourceExhausted);
    assert_eq!(served.hub.subscribers(), 0, "dropped, not kept");
    assert_eq!(
        held,
        (0..held.len() as u64).collect::<Vec<_>>(),
        "a prefix, in order"
    );

    // Catch up from its own position, then rejoin and take what follows.
    let from = held.len() as u64;
    let remote = served.remote().await;
    let caught = remote.read(account(1), from, None).await.unwrap();
    let mut all = held.clone();
    all.extend(caught.pages.iter().map(|p| p.sequence));
    let mut again = joined(&served, FOLLOWER, follow(&["account"], 16)).await;
    served.writer.append(account(1), 2).await;
    let book = next(&mut again).await;
    all.extend(
        book.pages
            .iter()
            .map(|p| p.sequence)
            .filter(|s| *s >= caught.next_sequence),
    );
    assert_eq!(
        all,
        (0..BOOKS + 2).collect::<Vec<u64>>(),
        "every event once"
    );
}

/// Why: a subscriber that disconnects is simply not sent to: the hub forgets
/// it, and a commit meanwhile is neither an error nor a delay.
#[tokio::test]
async fn a_disconnected_subscriber_is_forgotten() {
    let served = serve("tail-gone-away").await;
    // Its upstream is closed: a call whose sending side is still open stays
    // open when only its answers are dropped.
    let books = joined(
        &served,
        FOLLOWER,
        tokio_stream::iter(vec![open_item(&["account"], 4)]),
    )
    .await;
    assert_eq!(served.hub.subscribers(), 1);
    drop(books);
    tokio::time::timeout(PATIENCE, async {
        loop {
            served.writer.append(account(1), 1).await;
            if served.hub.subscribers() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("forgotten in time");
}

// ------------------------------------------------------- tombstones

/// Why: a purge deletes a stream's events and records ONE tombstone event at
/// the next sequence (sequences never restart); to a subscriber it is an
/// ordinary pushed event, and the stream goes on from it.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purge_is_pushed_as_the_tombstone_event() {
    let served = serve("tail-tombstone").await;
    served.writer.append(account(1), 2).await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 8)).await;
    served.writer.purge(account(1)).await;
    served.writer.append(account(1), 1).await;
    let tombstone = next(&mut books).await;
    assert_eq!(
        tombstone
            .pages
            .iter()
            .map(|p| p.sequence)
            .collect::<Vec<_>>(),
        [2],
        "the tombstone, at the next sequence"
    );
    let after = next(&mut books).await;
    assert_eq!(
        after.pages.iter().map(|p| p.sequence).collect::<Vec<_>>(),
        [3]
    );
    assert!(
        listed(&served, FOLLOWER, Some("account"))
            .await
            .contains(&account(1).to_cover()),
        "a purged stream is still a stream"
    );
}

// ------------------------------------------------ the bus, resumed

/// A sink that records what it is delivered and fires its stop after `wanted`.
struct Recording {
    seen: std::sync::Mutex<Vec<(u64, bool)>>,
    wanted: usize,
    stop: StopHandle,
}

impl Sink for Recording {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let reference = matches!(delivery.body, Body::Reference);
        self.seen
            .lock()
            .unwrap()
            .push((delivery.sequence, reference));
        if self.seen.lock().unwrap().len() >= self.wanted {
            self.stop.fire();
        }
        Settle::Handled
    }
}

/// Why: the transport announces what is already there (each sequence from
/// the subscriber's position to the head of each listed stream, one at a
/// time, by reference, for the bus to fill) and then delivers pushed events;
/// a transport started again after a stop announces what is still owed, so a
/// subscriber that was away hears of everything it missed.
#[tokio::test]
async fn the_transport_announces_what_exists_then_delivers_the_push() {
    let served = serve("tail-transport").await;
    served.writer.append(account(1), 3).await;
    let remote: RemoteStore = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let scope = Scope::domain("account");
    let opening = Opening {
        name: "tail-test",
        scope: &scope,
        credit: Credit::new(std::num::NonZeroUsize::new(2).unwrap()),
        marks: &[],
        unmarked: angzarr_bus::Start::Beginning,
    };
    let (stopper, stopped) = stop();
    let sink = Recording {
        seen: Default::default(),
        wanted: 3,
        stop: stopper,
    };
    tokio::time::timeout(PATIENCE, transport.run(opening, &sink, stopped))
        .await
        .expect("drains and ends once stopped")
        .unwrap();
    assert_eq!(
        *sink.seen.lock().unwrap(),
        [(0, true), (1, true), (2, true)],
        "each sequence owed, by reference, one at a time"
    );
}

/// A sink that records each delivery's stream and sequence, and fires its
/// stop after `wanted`.
struct Streams {
    seen: std::sync::Mutex<Vec<(Cover, u64)>>,
    wanted: usize,
    stop: StopHandle,
}

impl Sink for Streams {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let mut seen = self.seen.lock().unwrap();
        seen.push((delivery.stream, delivery.sequence));
        if seen.len() >= self.wanted {
            self.stop.fire();
        }
        Settle::Handled
    }
}

/// What `transport` delivers of the account domain, opened at `marks`,
/// until `wanted` deliveries came: each stream's and sequence, in a stable
/// order.
async fn delivered_from(
    transport: &RemoteProjectorTransport,
    marks: &[(Cover, u64)],
    wanted: usize,
) -> Vec<(Cover, u64)> {
    let scope = Scope::domain("account");
    let (stopper, stopped) = stop();
    let sink = Streams {
        seen: Default::default(),
        wanted,
        stop: stopper,
    };
    let opened = Opening {
        marks,
        ..opening(&scope)
    };
    tokio::time::timeout(PATIENCE, transport.run(opened, &sink, stopped))
        .await
        .expect("drains and ends once stopped")
        .unwrap();
    let mut seen = sink.seen.into_inner().unwrap();
    seen.sort_by_key(|(cover, sequence)| (OrderingKey::of(cover), *sequence));
    seen
}

/// Why: a subscriber that keeps its own durable marks is opened at them by
/// the bus, and must not be offered again what it has handled: the
/// announcement of a marked stream starts at its mark, and of a stream not
/// marked at its start.
#[tokio::test]
async fn the_transport_announces_each_stream_from_its_mark_in_the_opening() {
    let served = serve("tail-from-mark").await;
    served.writer.append(account(1), 4).await;
    served.writer.append(account(2), 1).await;
    let remote: RemoteStore = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let marks = [(account(1).to_cover(), 2)];
    assert_eq!(
        delivered_from(&transport, &marks, 3).await,
        [
            (account(1).to_cover(), 2),
            (account(1).to_cover(), 3),
            (account(2).to_cover(), 0),
        ],
        "the marked stream from its mark, the other from its start"
    );
}

/// A sink that keeps what it is delivered and says when it is attached.
struct Attaching {
    streams: Streams,
    attached: tokio::sync::Notify,
}

impl Sink for Attaching {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        self.streams.deliver(delivery).await
    }

    fn attached(&self) {
        self.attached.notify_one();
    }
}

/// Why: a subscriber opened "now" catches up from the store itself, so the
/// transport announces nothing of what an unmarked stream held when it
/// joined, and delivers what is committed after it said it was attached.
#[tokio::test]
async fn an_unmarked_stream_opened_now_delivers_only_what_follows_the_attach() {
    let served = serve("tail-now").await;
    served.writer.append(account(1), 2).await;
    let remote: RemoteStore = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let scope = Scope::domain("account");
    let (stopper, stopped) = stop();
    let sink = Attaching {
        streams: Streams {
            seen: Default::default(),
            wanted: 1,
            stop: stopper,
        },
        attached: tokio::sync::Notify::new(),
    };
    let opened = Opening {
        unmarked: angzarr_bus::Start::Now,
        ..opening(&scope)
    };
    let appending = async {
        sink.attached.notified().await;
        served.writer.append(account(1), 1).await;
    };
    let running = tokio::time::timeout(PATIENCE, transport.run(opened, &sink, stopped));
    let (ran, ()) = tokio::join!(running, appending);
    ran.expect("drains and ends once stopped").unwrap();
    assert_eq!(
        sink.streams.seen.into_inner().unwrap(),
        [(account(1).to_cover(), 2)],
        "what followed the attach, nothing before"
    );
}

/// Why: an edition is a stream of its own, its sequences apart from main's:
/// two streams that differ only in edition are announced each from its own
/// mark.
#[tokio::test]
async fn two_editions_of_a_root_are_announced_each_from_its_own_mark() {
    let served = serve("tail-editions").await;
    served.writer.append(account(1), 3).await;
    let edition = StreamRef {
        edition: Some("what-if"),
        ..account(1)
    };
    let forked = fork(&served.writer.store, edition).await;
    assert_eq!(forked, 3, "forked at main's head");
    served.writer.append(edition, 1).await;
    let remote: RemoteStore = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let marks = [(account(1).to_cover(), 2), (edition.to_cover(), 4)];
    assert_eq!(
        delivered_from(&transport, &marks, 2).await,
        [(account(1).to_cover(), 2), (edition.to_cover(), 4)],
        "each edition from its own mark"
    );
}

/// Why: a purged stream's tombstone stands at the sequence after the last
/// event its subscriber handled: opened at that mark, the transport
/// announces the tombstone first, then what was written after it.
#[cfg(feature = "purge")]
#[tokio::test]
async fn a_purged_stream_opened_at_its_mark_announces_its_tombstone_next() {
    let served = serve("tail-purged-mark").await;
    served.writer.append(account(1), 2).await;
    served.writer.purge(account(1)).await;
    served.writer.append(account(1), 1).await;
    let remote: RemoteStore = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let marks = [(account(1).to_cover(), 2)];
    assert_eq!(
        delivered_from(&transport, &marks, 2).await,
        [(account(1).to_cover(), 2), (account(1).to_cover(), 3)],
        "the tombstone at the mark, then what follows"
    );
}

// ---------------------------------------------------------- the bearer

/// Why: the push is behind the coordinator's gate, the existing bearer: no
/// credential and a wrong one are refused UNAUTHENTICATED on Follow,
/// ListStreams and the query service's reads, and nothing of the store is
/// told.
#[tokio::test]
async fn a_missing_or_wrong_bearer_is_unauthenticated() {
    let served = serve("tail-bearer").await;
    served.writer.append(account(1), 1).await;
    let mut client = RemoteProjectorServiceClient::new(served.channel().await);
    for presented in [None, Some("not-a-token")] {
        let refused = client
            .follow(presenting(follow(&["account"], 4), presented))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{presented:?}");
        let refused = client
            .list_streams(presenting(ListStreamsRequest { domain: None }, presented))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{presented:?}");
    }
    let remote = RemoteStore::new(served.channel().await, None);
    assert!(remote.read(account(1), 0, None).await.is_err());
    assert_eq!(served.hub.subscribers(), 0);
}

/// Why: a valid bearer without the right to follow is told so, not that it
/// is unknown: PERMISSION_DENIED on Follow and on ListStreams, and it joins
/// nothing.
#[tokio::test]
async fn a_valid_bearer_without_follow_is_permission_denied() {
    let served = serve("tail-reader").await;
    let mut client = RemoteProjectorServiceClient::new(served.channel().await);
    let refused = client
        .follow(presenting(follow(&["account"], 4), Some(READER)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    let refused = client
        .list_streams(presenting(
            ListStreamsRequest { domain: None },
            Some(READER),
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(served.hub.subscribers(), 0);
}

/// Why: a credential is judged again as a stream lives: a subscriber whose
/// token is revoked is ended UNAUTHENTICATED at the next push, and sent
/// nothing more.
#[tokio::test]
async fn a_revoked_subscriber_is_ended() {
    let served = serve("tail-revoked").await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 8)).await;
    served.writer.append(account(1), 1).await;
    next(&mut books).await;
    served.tokens.revoke("follower");
    let ended = tokio::time::timeout(PATIENCE, async {
        for _ in 0..8 {
            served.writer.append(account(1), 1).await;
        }
        loop {
            match books.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("ended in time");
    assert_eq!(ended.unwrap_err().code(), Code::Unauthenticated);
    let _ = QUIET;
}

// ------------------------------------------- the reads and the transport

/// Why: a read says when the stream's last event was recorded only when it
/// reached that event; a range that stops short does not know it.
#[tokio::test]
async fn a_read_knows_the_last_recording_time_only_when_it_reached_the_end() {
    let served = serve("tail-recorded").await;
    served.writer.append(account(1), 3).await;
    let remote = served.remote().await;
    let whole = remote.read(account(1), 0, None).await.unwrap();
    assert!(whole.last_recorded_at.is_some(), "the whole stream");
    let tail = remote.read(account(1), 2, None).await.unwrap();
    assert!(tail.last_recorded_at.is_some(), "its last event alone");
    let short = remote.read(account(1), 0, Some(2)).await.unwrap();
    assert_eq!(short.pages.len(), 2);
    assert!(short.last_recorded_at.is_none(), "stopped short of the end");
}

/// A sink that notes the highest sequence it is told of, fires its stop at
/// `until`.
struct Reaching {
    highest: std::sync::Mutex<Option<u64>>,
    until: u64,
    stop: StopHandle,
}

impl Sink for Reaching {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let mut highest = self.highest.lock().unwrap();
        *highest = (*highest).max(Some(delivery.sequence));
        if highest.is_some_and(|h| h >= self.until) {
            self.stop.fire();
        }
        Settle::Handled
    }
}

fn opening(scope: &Scope) -> Opening<'_> {
    Opening {
        name: "tail-test",
        scope,
        credit: Credit::new(std::num::NonZeroUsize::new(2).unwrap()),
        marks: &[],
        unmarked: angzarr_bus::Start::Beginning,
    }
}

/// Why: a subscriber the writer drops for credit is not failed: the
/// transport rejoins, hears the heads again, and reaches the last event.
#[tokio::test]
async fn the_transport_rejoins_when_the_writer_drops_it_for_credit() {
    let served = serve_with("tail-rejoin", 2).await;
    let remote = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let scope = Scope::domain("account");
    let (stopper, stopped) = stop();
    let sink = Reaching {
        highest: Default::default(),
        until: 9,
        stop: stopper,
    };
    let writing = async {
        while served.hub.subscribers() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for _ in 0..10 {
            served.writer.append(account(1), 1).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    };
    let (ran, ()) = tokio::time::timeout(PATIENCE, async {
        tokio::join!(transport.run(opening(&scope), &sink, stopped), writing)
    })
    .await
    .expect("reaches the last event in time");
    ran.unwrap();
}

/// Why: a subscriber the writer will no longer have (its credential revoked)
/// is told so, not retried for ever: the run ends in an error.
#[tokio::test]
async fn the_transport_ends_in_an_error_when_the_writer_refuses_it() {
    let served = serve("tail-refused").await;
    served.writer.append(account(1), 1).await;
    let remote = served.remote().await;
    let transport = RemoteProjectorTransport::new(&remote);
    let scope = Scope::domain("account");
    let (stopper, stopped) = stop();
    let sink = Reaching {
        highest: Default::default(),
        until: 99,
        stop: stopper,
    };
    let revoking = async {
        while served.hub.subscribers() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        served.tokens.revoke("follower");
        for _ in 0..5 {
            served.writer.append(account(1), 1).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    };
    let (ran, ()) = tokio::time::timeout(PATIENCE, async {
        tokio::join!(transport.run(opening(&scope), &sink, stopped), revoking)
    })
    .await
    .expect("ends in time");
    assert!(ran.is_err());
}
