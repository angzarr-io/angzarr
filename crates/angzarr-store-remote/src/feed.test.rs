//! What the feed asks of a scripted writer, and what it makes of each answer.

use std::convert::Infallible;

use angzarr_bus::event_hub::{Brought, Feed, Notice, StreamKey};
use angzarr_bus::Scope;
use angzarr_ports::contract::page;
use angzarr_ports::trace::TraceContext;
use angzarr_ports::EventRead as _;
use angzarr_proto::v1::{event_page, Cover, EventBook, Sequence, Uuid};
use angzarr_proto_transport_distributed::v1::AggregateFrom;

use super::SubscribeFeed;
use crate::writer::{Asked, Then, Writer};

fn session(root: u8) -> Cover {
    Cover {
        aggregate: "session".to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// `stream`'s events at `sequences`, as the writer sends them.
fn book(stream: Cover, sequences: std::ops::Range<u64>) -> EventBook {
    EventBook {
        cover: Some(stream),
        pages: sequences.map(|sequence| page(sequence, 1)).collect(),
        ..EventBook::default()
    }
}

/// A feed at a writer that answers `books`, then goes on as
/// `then`.
async fn fed(books: Vec<EventBook>, then: Then) -> SubscribeFeed {
    let writer = Writer::default();
    writer.answers(books, then);
    let store = writer.serve().await;
    let opened = SubscribeFeed::open(&store, &Scope::aggregate("session")).await;
    opened.expect("subscribed")
}

/// Bounds a wait for what must come.
async fn soon<T>(waited: impl std::future::Future<Output = T>) -> T {
    let bound = std::time::Duration::from_secs(20);
    let came = tokio::time::timeout(bound, waited).await;
    came.expect("in time")
}

/// The next notice that `feed` brings.
async fn noticed(feed: &SubscribeFeed) -> Notice<Infallible> {
    match soon(feed.next()).await.expect("a notice") {
        Brought::Notice(notice) => notice,
        Brought::Unreadable(unreadable) => match unreadable.ticket {},
    }
}

/// Why (ruling 77): a handler that connects asks for no history, however much it
/// has missed: a thousand handlers coming back at once would bring the writer
/// down. It names its aggregate and nothing it knows.
#[tokio::test]
async fn it_subscribes_to_its_aggregate_and_asks_for_no_history() {
    let writer = Writer::default();
    let store = writer.serve().await;
    let _feed = SubscribeFeed::open(&store, &Scope::aggregate("session"))
        .await
        .expect("subscribed");
    assert_eq!(
        writer.asked(),
        [Asked::Subscribe(AggregateFrom {
            aggregate: "session".to_string(),
        })]
    );
}

/// Why: a live event is handed on as it came, with no read back over the
/// network for what is in hand.
#[tokio::test]
async fn one_event_is_told_of_with_its_page() {
    let feed = fed(vec![book(session(1), 4..5)], Then::Hold).await;
    let notice = noticed(&feed).await;
    assert_eq!(notice.stream, StreamKey::try_from(&session(1)).unwrap());
    assert_eq!(notice.head, 5);
    assert_eq!(notice.pages, [page(4, 1)]);
}

/// Why (ruling 442): a thousand events of one stream are one thing to do, and
/// they are in hand: they are told of together, up to the last, and none is read
/// back over the network.
#[tokio::test]
async fn several_events_are_one_notice_with_them_all() {
    let feed = fed(vec![book(session(1), 4..9)], Then::Hold).await;
    let notice = noticed(&feed).await;
    assert_eq!(notice.head, 9);
    let sequences = notice.pages.iter().map(|page| page.plain_sequence());
    assert_eq!(sequences.collect::<Vec<_>>(), [4, 5, 6, 7, 8]);
}

/// Why (ruling 81): a book with no page says that the stream has an event the
/// writer cannot translate. Passed over, the handler would miss it in silence;
/// told of the stream and its head, the hub reads it, fails, and holds that
/// stream alone.
#[tokio::test]
async fn a_book_without_pages_is_told_of_as_its_stream_and_head() {
    let untranslatable = EventBook {
        next_sequence: Some(Sequence::at(7)),
        ..book(session(1), 0..0)
    };
    let feed = fed(vec![untranslatable, book(session(2), 0..1)], Then::Hold).await;
    let notice = noticed(&feed).await;
    assert_eq!(notice.stream, StreamKey::try_from(&session(1)).unwrap());
    assert_eq!((notice.head, notice.pages), (7, vec![]));
}

/// Why: a subscription that ends in silence would leave the handler waiting
/// for events that never come. However it ends, the attachment fails, and the
/// host attaches again.
#[tokio::test]
async fn a_subscription_that_ends_is_a_failure() {
    let feed = fed(vec![book(session(1), 0..1)], Then::End).await;
    soon(feed.next()).await.expect("what came before");
    let ended = soon(feed.next()).await.expect_err("ended");
    assert!(!ended.to_string().is_empty());

    let feed = fed(vec![], Then::TooSlow).await;
    let ended = soon(feed.next()).await.expect_err("dropped");
    let why = ended.to_string();
    assert!(why.contains("SUBSCRIBER_TOO_SLOW"), "{why}");
}

/// Why: a handler of two aggregates has one connection, and one of them may never be
/// quiet. The other's events must come all the same; and where one of the two calls
/// ends, the handler would go on without that aggregate for ever, had the feed not failed.
#[tokio::test]
async fn a_busy_aggregate_keeps_no_other_waiting_and_either_calls_end_is_the_feeds() {
    let writer = Writer::default();
    let busy = (0..5000).map(|at| book(session(1), at..at + 1));
    writer.answers(busy.collect(), Then::Hold);
    let table = Cover {
        aggregate: "table".to_string(),
        ..session(2)
    };
    writer.answers(vec![book(table.clone(), 0..1)], Then::End);
    let store = writer.serve().await;
    let feed = SubscribeFeed::open(&store, &Scope::of("session", &["table"])).await;
    let feed = feed.expect("subscribed");
    let mut before = 0;
    while noticed(&feed).await.stream.cover() != &table {
        before += 1;
    }
    assert!(before < 5000, "it waits for the other's {before}");
    let ends = async { while feed.next().await.is_ok() {} };
    soon(ends).await;
}

/// Why: a caller the writer will not have is told so at once, by the writer's
/// own word.
#[tokio::test]
async fn a_subscription_refused_is_not_opened() {
    let writer = Writer::default();
    writer.answers(vec![], Then::Refuse);
    let store = writer.serve().await;
    let refused = SubscribeFeed::open(&store, &Scope::aggregate("session"))
        .await
        .err();
    let why = refused.expect("refused").to_string();
    assert!(why.contains("PermissionDenied"), "{why}");
}

/// Why: a book that names no stream is a writer this client cannot follow.
/// Passed over, its events would be missed in silence.
#[tokio::test]
async fn a_book_of_no_stream_is_a_failure() {
    let nameless = Cover {
        root: None,
        ..session(1)
    };
    let feed = fed(vec![book(nameless, 0..1)], Then::Hold).await;
    let refused = soon(feed.next()).await.expect_err("no stream");
    assert_eq!(refused.code(), "angzarr-ports-store-malformed-stream");
}

/// Why (ruling 255): a handler elsewhere is told of, and reads again, whatever
/// the writer's store took. gRPC's own limit of 4 MiB at either call would end
/// the subscription at a large event, for every other stream too.
#[tokio::test]
async fn an_event_of_ten_mebibytes_is_told_of_and_read() {
    let mut large = book(session(1), 0..1);
    large.pages[0].body = Some(event_page::Body::Event(angzarr_proto::Any {
        type_url: "/test.session.v1.Large".to_string(),
        value: vec![7; 10 << 20].into(),
    }));
    let writer = Writer::default();
    writer.holds(session(1), large.pages.clone());
    writer.answers(vec![large.clone()], Then::Hold);
    let store = writer.serve().await;
    let feed = SubscribeFeed::open(&store, &Scope::aggregate("session")).await;
    let notice = noticed(&feed.expect("subscribed")).await;
    assert!(notice.pages == large.pages, "told of");
    let of = session(1);
    let stream = angzarr_ports::StreamRef::try_from(&of).unwrap();
    let read = store.read(stream, 0, None);
    assert!(read.await.expect("read").pages == large.pages, "read");
}

/// Why (the owner's ruling 631): the events of one commit stand at their handler in the
/// trace of the command that recorded them, which the writer sends beside them.
#[tokio::test]
async fn a_book_is_told_of_with_the_trace_beside_it() {
    let writer = Writer::default();
    let trace = TraceContext {
        traceparent: "00-aa-bb-01".to_string(),
        tracestate: "a=b".to_string(),
    };
    writer.traces(&trace);
    writer.answers(vec![book(session(1), 0..1)], Then::Hold);
    let store = writer.serve().await;
    let feed = SubscribeFeed::open(&store, &Scope::aggregate("session")).await;
    let notice = noticed(&feed.expect("subscribed")).await;
    assert_eq!(notice.trace.as_deref(), Some(&trace));
}
