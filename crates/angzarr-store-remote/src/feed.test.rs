//! What the feed asks of a scripted writer, and what it makes of each answer.

use angzarr_bus::event_hub::{Feed, StreamKey};
use angzarr_ports::contract::page;
use angzarr_proto::v1::{Cover, EventBook, Sequence, Uuid};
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
    let opened = SubscribeFeed::open(&store, "session").await;
    opened.expect("subscribed")
}

/// Bounds a wait for what must come.
async fn soon<T>(waited: impl std::future::Future<Output = T>) -> T {
    let bound = std::time::Duration::from_secs(20);
    let came = tokio::time::timeout(bound, waited).await;
    came.expect("in time")
}

/// Why (ruling 77): a handler that connects asks for no history, however much it
/// has missed: a thousand handlers coming back at once would bring the writer
/// down. It names its aggregate, in every edition (decision 14.142), and
/// nothing it knows.
#[tokio::test]
async fn it_subscribes_to_every_edition_and_asks_for_no_history() {
    let writer = Writer::default();
    let store = writer.serve().await;
    let _feed = SubscribeFeed::open(&store, "session")
        .await
        .expect("subscribed");
    assert_eq!(
        writer.asked(),
        [Asked::Subscribe(AggregateFrom {
            aggregate: "session".to_string(),
            ..AggregateFrom::default()
        })]
    );
}

/// Why: a live event is handed on as it came, with no read back over the
/// network for what is in hand.
#[tokio::test]
async fn one_event_is_told_of_with_its_page() {
    let feed = fed(vec![book(session(1), 4..5)], Then::Hold).await;
    let notice = soon(feed.next()).await.expect("a notice");
    assert_eq!(notice.stream, StreamKey::try_from(&session(1)).unwrap());
    assert_eq!(notice.head, 5);
    assert_eq!(notice.page, Some(page(4, 1)));
}

/// Why: a thousand events of one stream are one thing to do. Told of one by
/// one, the first would be handed alone and the rest read again; told of by
/// their head, they are read as books.
#[tokio::test]
async fn several_events_are_one_notice_of_their_head() {
    let feed = fed(vec![book(session(1), 4..9)], Then::Hold).await;
    let notice = soon(feed.next()).await.expect("a notice");
    assert_eq!((notice.head, notice.page), (9, None));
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
    let notice = soon(feed.next()).await.expect("a notice");
    assert_eq!(notice.stream, StreamKey::try_from(&session(1)).unwrap());
    assert_eq!((notice.head, notice.page), (7, None));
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

/// Why: a caller the writer will not have is told so at once, by the writer's
/// own word.
#[tokio::test]
async fn a_subscription_refused_is_not_opened() {
    let writer = Writer::default();
    writer.answers(vec![], Then::Refuse);
    let store = writer.serve().await;
    let refused = SubscribeFeed::open(&store, "session").await.err();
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
