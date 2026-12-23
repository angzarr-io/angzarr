//! The subscription's pure parts: the cover it follows, the watermark that
//! keeps it free of gaps and repeats, its default policy, what it owes of
//! what it is told; and what it holds for a subscriber, its served half run
//! step by step.

use std::future::Future;
use std::time::Duration;

use angzarr_coordinator::{Exposure, Reach};
use angzarr_ports::{BoxFuture, CommitSignal};
use angzarr_proto::v1::{EventPage, Sequence, Uuid as WireUuid};
use angzarr_proto_transport_distributed::v1::OneEdition;

use super::*;

fn cover() -> Cover {
    Cover {
        aggregate: "counter".to_string(),
        root: Some(WireUuid {
            value: vec![1; 16].into(),
        }),
        edition: None,
    }
}

fn book(sequences: &[u64]) -> EventBook {
    EventBook {
        cover: Some(cover()),
        pages: sequences
            .iter()
            .map(|&sequence| EventPage {
                sequence: Some(Sequence::at(sequence)),
                ..EventPage::default()
            })
            .collect(),
        next_sequence: Some(Sequence::at(
            sequences.last().map_or(0, |last| last.saturating_add(1)),
        )),
        ..EventBook::default()
    }
}

fn sequences(book: &EventBook) -> Vec<u64> {
    book.pages.iter().map(EventPage::plain_sequence).collect()
}

// ------------------------------------------------------------- the cover

/// Why: a subscription names one stream: an aggregate, a root of 16 bytes,
/// and an edition unset or named; each lack is the reads engine's own
/// refusal, so it is keyed as GetEvents keys it.
#[test]
fn a_followed_cover_is_one_whole_stream() {
    assert_eq!(followed_cover(Some(cover())), Ok(cover()));
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..cover()
    };
    assert_eq!(followed_cover(Some(edition.clone())), Ok(edition));
    assert_eq!(followed_cover(None), Err(Invalid::NoAggregate));
    let no_aggregate = Cover {
        aggregate: String::new(),
        ..cover()
    };
    assert_eq!(
        followed_cover(Some(no_aggregate)),
        Err(Invalid::NoAggregate)
    );
    let no_root = Cover {
        root: None,
        ..cover()
    };
    assert_eq!(followed_cover(Some(no_root)), Err(Invalid::BadRoot));
    let short_root = Cover {
        root: Some(WireUuid {
            value: vec![1; 15].into(),
        }),
        ..cover()
    };
    assert_eq!(followed_cover(Some(short_root)), Err(Invalid::BadRoot));
    let empty_edition = Cover {
        edition: Some(String::new()),
        ..cover()
    };
    assert_eq!(
        followed_cover(Some(empty_edition)),
        Err(Invalid::EmptyEdition)
    );
}

// --------------------------------------------------------- the watermark

/// Why (review r4 F14): a read is one window of that stream alone, from
/// where it is asked: never the stream to its end, which a subscription
/// would hold whole for a subscriber that takes nothing. A window is one
/// book under the reads engine's default limits.
#[test]
fn a_read_is_one_window_of_the_stream() {
    let position = Position::at(cover(), 7);
    assert_eq!(
        position.window(7),
        Query {
            cover: cover(),
            select: Select::Range {
                from: 7,
                to: Some(7 + WINDOW),
            },
            correlation: None,
        }
    );
    assert_eq!(WINDOW, angzarr_reads::Limits::DEFAULT.max_pages as u64);
    let last = position.window(u64::MAX - 1);
    assert_eq!(
        last.select,
        Select::Range {
            from: u64::MAX - 1,
            to: None
        },
        "a window past the last sequence is to the stream's end, never wrapped"
    );
}

/// Why: what was delivered is never delivered again, and the watermark
/// moves past the last page sent, so the next read starts where this one
/// ended.
#[test]
fn a_fresh_book_drops_what_was_delivered_and_moves_the_watermark() {
    let mut position = Position::at(cover(), 2);
    let fresh = position.fresh(book(&[0, 1, 2, 3])).expect("pages 2 and 3");
    assert_eq!(sequences(&fresh), vec![2, 3]);
    assert_eq!(position.next, 4);
    assert_eq!(position.fresh(book(&[2, 3])), None, "a repeat is dropped");
    assert_eq!(position.next, 4, "and moves nothing");
    let next = position.fresh(book(&[3, 4, 5])).expect("pages 4 and 5");
    assert_eq!(sequences(&next), vec![4, 5]);
    assert_eq!(position.next, 6);
}

/// Why: a split's parts travel in one book and share their stored event's
/// sequence (upcasting.md §7): the watermark passes the split whole, so a
/// part is never sent again nor the next part taken as delivered.
#[test]
fn the_watermark_passes_a_split_whole() {
    let mut position = Position::at(cover(), 1);
    let part = |sub, sub_count| EventPage {
        sequence: Some(Sequence {
            sequence: 1,
            sub,
            sub_count,
        }),
        ..EventPage::default()
    };
    let mut split = book(&[]);
    split.pages = vec![part(0, Some(2)), part(1, None)];
    let fresh = position.fresh(split.clone()).expect("both parts");
    assert_eq!(fresh.pages.len(), 2);
    assert_eq!(position.next, 2);
    assert_eq!(
        position.fresh(split),
        None,
        "a split sent is not sent again"
    );
}

/// Why: a purge keeps its stream and leaves a tombstone, an event like
/// another: a subscriber following across a purge is sent the tombstone at
/// its sequence, then what is written after it, with no gap to fill and
/// none repeated, though the sequences below the tombstone are deleted.
#[test]
fn a_subscriber_across_a_purge_is_sent_the_tombstone_then_what_follows() {
    let mut position = Position::at(cover(), 2);
    let mut purged = book(&[4]);
    purged.pages.insert(0, angzarr_ports::tombstone::page(2));
    let fresh = position
        .fresh(purged)
        .expect("the tombstone and what follows");
    assert_eq!(sequences(&fresh), vec![2, 4]);
    assert!(angzarr_ports::tombstone::is(&fresh.pages[0]));
    assert_eq!(position.next, 5);
}

/// Why: an empty book (a caught-up read) is not sent, and moves nothing.
#[test]
fn an_empty_book_is_not_fresh() {
    let mut position = Position::at(cover(), 3);
    assert_eq!(position.fresh(book(&[])), None);
    assert_eq!(position.next, 3);
}

/// Why: the watermark at the last sequence a stream can hold stays there
/// rather than wrapping back to the stream's start.
#[test]
fn the_watermark_never_wraps() {
    let mut position = Position::at(cover(), u64::MAX);
    let fresh = position.fresh(book(&[u64::MAX])).expect("the last page");
    assert_eq!(sequences(&fresh), vec![u64::MAX]);
    assert_eq!(position.next, u64::MAX);
}

// ------------------------------------------------------------ the policy

/// Why: an embedder that names no policy gets the documented one.
#[test]
fn the_default_policy_is_the_documented_one() {
    assert_eq!(Follow::default(), Follow::DEFAULT);
    assert_eq!(Follow::DEFAULT.revalidate, Duration::from_secs(2));
    assert_eq!(Follow::DEFAULT.buffer.get(), 16);
    assert_eq!(Follow::DEFAULT.patience, Duration::from_secs(30));
}

// ---------------------------------------------------------- the time

/// The host's time on tokio's timer.
fn tokio_time() -> crate::on_tokio::OnTokio {
    crate::on_tokio::OnTokio::new()
}

/// The host's time whose every wait is already over.
struct Elapsed;

impl Time for Elapsed {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_ports::UnixTime {
        angzarr_ports::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a library waits only on its host's time. A subscriber's patience
/// runs out on the host's timer: on a host whose patience has passed, a
/// subscriber whose buffer is full is too slow at once, however long the
/// patience.
#[tokio::test]
async fn a_subscribers_patience_runs_out_on_the_hosts_time() {
    let (subscriber, _rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(Elapsed));
    let sent = tokio::time::timeout(
        Duration::from_secs(300),
        subscriber.send(vec![book(&[0]), book(&[1])]),
    )
    .await;
    assert_eq!(sent, Ok(Sent::TooSlow));
}

// ------------------------------------------------------ the aggregate target

pub(crate) fn order(root: u8, edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(WireUuid {
            value: vec![root; 16].into(),
        }),
        edition: edition.map(str::to_string),
    }
}

/// Where a subscription's subscriber is, by stream.
fn on(watched: &Watched) -> Vec<(Cover, u64)> {
    let positions = watched.positions.iter();
    sorted(positions.map(|(stream, at)| (stream.clone(), at.next)))
}

fn sorted<T>(streams: impl Iterator<Item = (Cover, T)>) -> Vec<(Cover, T)> {
    let mut streams: Vec<(Cover, T)> = streams.collect();
    let root = |cover: &Cover| cover.root.as_ref().map(|root| root.value.to_vec());
    streams.sort_by_key(|(cover, _)| (root(cover), cover.edition.clone()));
    streams
}

fn cursor(cover: Cover, next: u64) -> StreamCursor {
    StreamCursor {
        cover: Some(cover),
        next_sequence: Some(Sequence::at(next)),
    }
}

fn aggregate_from(seen: Vec<StreamCursor>, edition: Option<&str>) -> AggregateFrom {
    AggregateFrom {
        aggregate: "order".to_string(),
        seen,
        edition: Some(OneEdition {
            name: edition.map(str::to_string),
        }),
    }
}

/// C-0954: an aggregate subscription resumes each listed stream from its cursor
/// (its next sequence, inclusive).
#[test]
fn an_aggregate_target_starts_each_listed_stream_at_its_cursor() {
    let watched =
        Watched::aggregate(aggregate_from(vec![cursor(order(1, None), 3)], None)).unwrap();
    assert_eq!(
        watched.target,
        Target::Aggregate {
            aggregate: "order".to_string(),
            timeline: Timeline::One(None),
        }
    );
    assert_eq!(on(&watched), [(order(1, None), 3)]);
}

/// C-0830: an aggregate target with no aggregate, an empty edition, a cursor whose
/// stream is not whole, of another aggregate or timeline, or two cursors for
/// one stream, is malformed: INVALID_ARGUMENT before anything is read.
#[test]
fn a_malformed_aggregate_target_is_invalid_argument() {
    let refused = |from: AggregateFrom| {
        let refused = Watched::aggregate(from).unwrap_err();
        assert_eq!(
            refused.coded().code,
            angzarr_coordinator_base::Code::InvalidArgument,
            "{refused:?}"
        );
        refused.coded().key
    };
    let mut no_aggregate = aggregate_from(Vec::new(), None);
    no_aggregate.aggregate = String::new();
    assert_eq!(refused(no_aggregate), "angzarr-reads-no-aggregate");
    assert_eq!(
        refused(aggregate_from(Vec::new(), Some(""))),
        "angzarr-reads-empty-edition"
    );
    let bad_root = StreamCursor {
        cover: Some(Cover {
            root: None,
            ..order(1, None)
        }),
        next_sequence: None,
    };
    assert_eq!(
        refused(aggregate_from(vec![bad_root], None)),
        "angzarr-reads-bad-root"
    );
    let foreign = "angzarr-coordinator-grpc-subscribe-bad-cursor";
    let mut payment = order(1, None);
    payment.aggregate = "payment".to_string();
    assert_eq!(
        refused(aggregate_from(vec![cursor(payment, 0)], None)),
        foreign
    );
    assert_eq!(
        refused(aggregate_from(
            vec![cursor(order(1, Some("what-if")), 0)],
            None
        )),
        foreign
    );
    assert_eq!(
        refused(aggregate_from(
            vec![cursor(order(1, None), 0), cursor(order(1, None), 2)],
            None
        )),
        foreign
    );
}

/// `watched` opened on a store that holds `listed`.
fn opened(watched: Watched, listed: Vec<(Cover, u64)>) -> Followed {
    let reads = Paged::new(listed);
    let open = Followed::open(&reads, watched, Arc::default());
    let mut open = std::pin::pin!(open);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match open.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(opened) => opened.expect("opened"),
        std::task::Poll::Pending => panic!("nothing to wait for"),
    }
}

/// What `followed` owes, each stream with its head, taken from it.
fn owed(followed: &mut Followed) -> Vec<(Cover, u64)> {
    let taken = std::iter::from_fn(|| followed.owed.take());
    sorted(taken.map(|(stream, due)| (stream, due.head)))
}

fn touched(stream: Cover, head: u64) -> Touched {
    Touched { stream, head }
}

/// C-0953, C-0955: what an aggregate's listing owes is each stream of the
/// subscription's timeline with an event past the subscriber's cursor, or
/// that it gave none for; another timeline's streams are never read, nor one
/// whose events the subscriber has.
#[test]
fn a_listing_owes_the_timelines_streams_past_their_cursors() {
    let what_if = |root| order(root, Some("what-if"));
    let seen = vec![cursor(what_if(1), 3), cursor(what_if(2), 3)];
    let watched = Watched::aggregate(aggregate_from(seen, Some("what-if"))).unwrap();
    let mut followed = opened(
        watched,
        vec![
            (order(1, None), 9),
            (what_if(1), 3),
            (what_if(2), 4),
            (what_if(3), 2),
            (order(4, Some("other")), 5),
        ],
    );
    assert_eq!(owed(&mut followed), [(what_if(2), 4), (what_if(3), 2)]);
    // One stream is read to where it ends; nothing is listed for it.
    let one = StreamFrom {
        cover: Some(order(1, None)),
        from_sequence: Some(Sequence::at(2)),
    };
    let mut one = opened(Watched::stream(one).unwrap(), vec![(order(2, None), 1)]);
    assert_eq!(owed(&mut one), [(order(1, None), UNKNOWN)]);
}

/// Why: a subscription is told of every commit in the store. It owes the
/// streams of its own that the subscriber is short of, each once however many
/// commits wrote it, at the highest head: anything more is a read for
/// nothing.
#[test]
fn what_is_told_is_owed_once_and_only_if_the_subscriber_is_short_of_it() {
    let seen = vec![cursor(order(1, None), 3)];
    let watched = Watched::aggregate(aggregate_from(seen, None)).unwrap();
    let mut followed = opened(watched, Vec::new());
    let mut elsewhere = order(1, None);
    elsewhere.aggregate = "payment".to_string();
    assert!(!followed.told(vec![
        touched(elsewhere, 9),
        touched(order(1, Some("what-if")), 9),
        touched(order(1, None), 3),
    ]));
    assert!(followed.told(vec![touched(order(1, None), 5)]));
    assert!(followed.told(vec![touched(order(2, None), 1), touched(order(1, None), 4)]));
    let first = followed.owed.take();
    let due = Due {
        head: 5,
        live: true,
    };
    assert_eq!(first, Some((order(1, None), due)), "in the order told");
    assert_eq!(owed(&mut followed), [(order(2, None), 1)]);
}

/// Why: what is owed from the opening is sent without asking the gate again;
/// a commit to the stream meanwhile is in the same read, and it is asked for.
#[test]
fn a_stream_owed_from_the_opening_and_told_of_since_is_live() {
    let mut owed = Owed::default();
    owed.add(order(1, None), 4, false);
    owed.add(order(1, None), 5, true);
    owed.add(order(1, None), 4, false);
    let due = Due {
        head: 5,
        live: true,
    };
    assert_eq!(owed.take(), Some((order(1, None), due)));
    assert_eq!(owed.take(), None);
}

/// An `AggregateFrom` naming no edition: every edition's.
fn every_from(seen: Vec<StreamCursor>) -> AggregateFrom {
    AggregateFrom {
        edition: None,
        ..aggregate_from(seen, None)
    }
}

/// C-1081 (decision 14.142): an aggregate subscription naming no edition
/// covers every edition, main and each named one: a cursor of any edition
/// is its own stream's, and a listing owes every timeline's streams. Taking
/// it as main's would lose every edition's events.
#[test]
fn an_aggregate_target_with_no_edition_reads_every_edition() {
    let watched = Watched::aggregate(every_from(vec![
        cursor(order(1, None), 2),
        cursor(order(1, Some("what-if")), 4),
    ]))
    .unwrap();
    assert_eq!(
        watched.target,
        Target::Aggregate {
            aggregate: "order".to_string(),
            timeline: Timeline::Every,
        }
    );
    let mut followed = opened(
        watched,
        vec![
            (order(1, None), 3),
            (order(1, Some("what-if")), 5),
            (order(1, Some("later")), 4),
            (order(2, Some("other")), 1),
        ],
    );
    assert_eq!(
        owed(&mut followed),
        [
            (order(1, None), 3),
            (order(1, Some("later")), 4),
            (order(1, Some("what-if")), 5),
            (order(2, Some("other")), 1),
        ]
    );
    let foreign = "angzarr-coordinator-grpc-subscribe-bad-cursor";
    let mut payment = order(1, Some("what-if"));
    payment.aggregate = "payment".to_string();
    let refused = Watched::aggregate(every_from(vec![cursor(payment, 0)])).unwrap_err();
    assert_eq!(refused.coded().key, foreign);
}

/// A fork page (`EditionCreated`) at `sequence`.
fn fork_at(sequence: u64) -> EventPage {
    use angzarr_proto::v1::{event_page, meta_event, EditionCreated, MetaEvent};
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        ..EventPage::default()
    }
}

/// `book(sequences)` with a fork page at each of `forks`.
fn forked_book(sequences: &[u64], forks: &[u64]) -> EventBook {
    let mut book = book(sequences);
    for page in &mut book.pages {
        if forks.contains(&page.plain_sequence()) {
            *page = fork_at(page.plain_sequence());
        }
    }
    book
}

/// C-1081: under a subscription to every edition, an edition stream is
/// sent its own pages only, its fork and after: the pages below it are its
/// ancestors' (main's, or an ancestor edition's), sent under their own
/// covers; sending them again under the edition's would deliver a main
/// page twice. The own fork is the timeline's last fork page (an
/// ancestor's lies below it), found window by window from the watermark
/// (review r4 F14: nothing of the stream held); a stream read from past
/// its fork holds none and is all the edition's own.
#[tokio::test]
async fn an_edition_streams_own_fork_is_its_last_from_the_watermark() {
    let at = |pages: Vec<EventPage>, next: u64| {
        let reads = Paged::with_pages(vec![(order(1, Some("what-if")), pages)]);
        let position = Position::at(order(1, Some("what-if")), next);
        async move { own_fork(&reads, &position).await.expect("read") }
    };
    let pages = |n: u64, forks: &[u64]| forked_book(&(0..n).collect::<Vec<_>>(), forks).pages;
    assert_eq!(at(pages(5, &[3]), 0).await, Some(3));
    assert_eq!(
        at(pages(7, &[3, 5]), 0).await,
        Some(5),
        "forked from an edition: its own fork is the last"
    );
    assert_eq!(
        at(pages(WINDOW + 5, &[2, WINDOW + 2]), 0).await,
        Some(WINDOW + 2),
        "found past the first window"
    );
    assert_eq!(at(pages(7, &[3]), 4).await, None, "read from past its fork");
    assert_eq!(at(Vec::new(), 0).await, None);
}

/// C-0955, C-1082: under a subscription to one edition, a stream is sent
/// as the edition reads it, its ancestors' pages included; under one to
/// every edition, main's streams are whole and an edition's are its own.
#[test]
fn only_an_edition_stream_under_every_edition_is_trimmed_to_its_own() {
    let every = Watched::aggregate(every_from(Vec::new())).unwrap();
    assert!(every.own_only(&order(1, Some("what-if"))));
    assert!(!every.own_only(&order(1, None)));
    let one = Watched::aggregate(aggregate_from(Vec::new(), Some("what-if"))).unwrap();
    assert!(!one.own_only(&order(1, Some("what-if"))));
    let stream = Watched::stream(StreamFrom {
        cover: Some(order(1, Some("what-if"))),
        from_sequence: None,
    })
    .unwrap();
    assert!(!stream.own_only(&order(1, Some("what-if"))));
}

// ----------------------------------------------------- a slow subscriber

fn held(buffer: usize, patience: Duration) -> Follow {
    Follow {
        buffer: NonZeroUsize::new(buffer).unwrap(),
        patience,
        ..Follow::DEFAULT
    }
}

/// Why: a subscriber that stops reading must not hold the server (C-0956;
/// the owner's principle, the system over one subscriber): once its
/// buffer is full and stays full for the follow's patience it is dropped,
/// and what it was sent before is still its own, in order, then the
/// drop's status as the stream's last item. The stall is forced: nothing
/// reads the receiver.
#[tokio::test]
async fn a_subscriber_whose_buffer_stays_full_is_dropped_too_slow_after_what_it_holds() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(2, Duration::from_millis(1)), Arc::new(tokio_time()));
    let sent = subscriber
        .send(vec![book(&[0]), book(&[1]), book(&[2])])
        .await;
    assert_eq!(sent, Sent::TooSlow);
    subscriber.end(status_of(&TooSlow));
    let first = rx.recv().await.expect("held").expect("a book");
    let second = rx.recv().await.expect("held").expect("a book");
    assert_eq!((sequences(&first), sequences(&second)), (vec![0], vec![1]));
    let last = rx
        .recv()
        .await
        .expect("the last item")
        .expect_err("a status");
    assert_eq!(last.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        Some(angzarr_proto_status::from_status(&last).key),
        Some("DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW".to_string())
    );
    assert!(rx.recv().await.is_none(), "nothing after the drop");
}

/// Why: backpressure, not a drop, while the subscriber keeps taking: a
/// buffer of one, three books, and a reader taking each in turn.
#[tokio::test]
async fn a_subscriber_that_takes_within_its_patience_is_sent_everything() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(tokio_time()));
    let reader = tokio::spawn(async move {
        let mut got = Vec::new();
        while let Some(Ok(book)) = rx.recv().await {
            got.extend(sequences(&book));
        }
        got
    });
    let sent = subscriber
        .send(vec![book(&[0]), book(&[1]), book(&[2])])
        .await;
    assert_eq!(sent, Sent::Taken);
    drop(subscriber);
    assert_eq!(reader.await.unwrap(), vec![0, 1, 2]);
}

/// Why: a subscriber that left is no slow one: its sends end at once.
#[tokio::test]
async fn a_subscriber_that_left_is_gone() {
    let (subscriber, rx) =
        Subscriber::channel(held(1, Duration::from_secs(3600)), Arc::new(tokio_time()));
    drop(rx);
    assert_eq!(subscriber.send(vec![book(&[0])]).await, Sent::Gone);
}

/// Why: the stream's last item (a revocation, a failed read, the drop)
/// has its slot held back, so it is delivered even onto a full buffer and
/// never waits on the subscriber.
#[tokio::test]
async fn the_last_item_gets_through_a_full_buffer() {
    let (subscriber, mut rx) =
        Subscriber::channel(held(1, Duration::from_millis(1)), Arc::new(tokio_time()));
    assert_eq!(subscriber.send(vec![book(&[0])]).await, Sent::Taken);
    subscriber.end(Status::unavailable("ended"));
    assert!(rx.recv().await.expect("held").is_ok());
    let last = rx
        .recv()
        .await
        .expect("the last item")
        .expect_err("a status");
    assert_eq!(last.code(), tonic::Code::Unavailable);
}

/// Why: the drop is the spec's key under the status its option declares
/// (RESOURCE_EXHAUSTED), so a client knows to resubscribe from its cursors.
#[test]
fn too_slow_is_resource_exhausted_under_the_distributed_key() {
    let coded = TooSlow.coded();
    assert_eq!(
        coded.code,
        angzarr_coordinator_base::Code::ResourceExhausted
    );
    assert_eq!(coded.key, "DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW");
    assert!(coded.args.is_empty());
}

// ------------------------------------------- what is held for a subscriber

/// A read half over pages held in memory, one stream per cover, each
/// stream's pages sequenced from 0: each read answered as one book of what
/// it selects, at the stream's head, and counted.
pub(crate) struct Paged {
    streams: Vec<(Cover, Vec<EventPage>)>,
    exposure: Exposure,
    commits: CommitSignal,
    /// The books handed out holding a page.
    books: std::sync::atomic::AtomicUsize,
}

impl Paged {
    /// `streams`, each cover with its number of pages.
    pub(crate) fn new(streams: Vec<(Cover, u64)>) -> Paged {
        let streams = streams
            .into_iter()
            .map(|(cover, pages)| (cover, book(&(0..pages).collect::<Vec<_>>()).pages))
            .collect();
        Paged::with_pages(streams)
    }

    /// `streams`, each cover with its pages, sequenced from 0.
    fn with_pages(streams: Vec<(Cover, Vec<EventPage>)>) -> Paged {
        Paged {
            streams,
            exposure: Exposure::new([("order", Reach::Ip)]),
            commits: CommitSignal::new(),
            books: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    pub(crate) fn books(&self) -> usize {
        self.books.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl angzarr_coordinator::Served for Paged {
    fn exposure(&self) -> &Exposure {
        &self.exposure
    }
}

impl Queries for Paged {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        let stream = self.streams.iter().find(|(cover, _)| *cover == query.cover);
        let held = stream.map_or(&[][..], |(_, pages)| pages.as_slice());
        let pages: Vec<EventPage> = (held.iter())
            .filter(|page| query.select.keeps(page))
            .cloned()
            .collect();
        if !pages.is_empty() {
            self.books.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let read = EventBook {
            cover: Some(query.cover.clone()),
            pages,
            next_sequence: Some(Sequence::at(held.len() as u64)),
            ..EventBook::default()
        };
        Box::pin(async move { Ok(vec![read]) })
    }

    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        let covers = (self.streams.iter())
            .map(|(cover, held)| (cover.clone(), held.len() as u64))
            .filter(|(cover, _)| aggregate.is_none_or(|a| a == cover.aggregate))
            .collect();
        Box::pin(async move { Ok(covers) })
    }

    fn edition_known<'a>(&'a self, _name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        Box::pin(async { Ok(true) })
    }
}

impl Follows for Paged {
    fn follow(&self) -> Follower {
        self.commits.follow()
    }
}

/// The host's spawner as a test holds it: each task kept for the test to
/// poll, so what a subscription's served half has done by any point is
/// what the test let it do.
#[derive(Default)]
struct Held(std::sync::Mutex<Vec<BoxFuture<'static, ()>>>);

impl angzarr_ports::Spawn for Held {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.lock().unwrap().push(task);
    }
}

/// The one served half `held` was handed.
fn served_half(held: &Held) -> BoxFuture<'static, ()> {
    let mut tasks = held.0.lock().unwrap();
    assert_eq!(tasks.len(), 1, "one subscription, one task");
    tasks.pop().unwrap()
}

/// `task` run as far as it goes without the test: until it waits.
fn run_until_it_waits(task: &mut BoxFuture<'static, ()>) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(task.as_mut().poll(&mut cx).is_pending(), "it follows on");
}

/// The next book the subscriber's stream holds, if it holds one now.
fn taken(stream: &mut Books) -> Option<EventBook> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match stream.as_mut().poll_next(&mut cx) {
        std::task::Poll::Ready(Some(book)) => Some(book.expect("a book")),
        _ => None,
    }
}

/// An edge over `reads` behind the trusted gate, its subscriptions held by
/// `follow`, each served half kept by the spawner it returns.
fn held_edge(
    reads: Paged,
    follow: Follow,
) -> (Edge<(), Paged, angzarr_coordinator::Trusted>, Arc<Held>) {
    let held = Arc::new(Held::default());
    let coordinator =
        angzarr_coordinator::Coordinator::new((), reads, angzarr_coordinator::Trusted);
    let edge =
        Edge::new(Arc::new(coordinator), held.clone(), Arc::new(tokio_time())).with_follow(follow);
    (edge, held)
}

/// A buffer of one book, and patience that never runs out in a test.
fn one_held() -> Follow {
    held(1, Duration::from_secs(3600))
}

/// The books a subscriber of `edge`'s first subscription takes, one at a
/// time, its served half run between takes until it waits; at each take,
/// how many books were read and not yet taken.
fn take_every_book(
    edge: &Edge<(), Paged, angzarr_coordinator::Trusted>,
    task: &mut BoxFuture<'static, ()>,
    stream: &mut Books,
) -> (Vec<EventBook>, Vec<usize>) {
    let mut books = Vec::new();
    let mut ahead = Vec::new();
    loop {
        run_until_it_waits(task);
        ahead.push(edge.coordinator.reads().books() - books.len());
        match taken(stream) {
            Some(book) => books.push(book),
            None => return (books, ahead),
        }
    }
}

/// review r4 F14, queries-and-subscriptions.md §5: the server holds a
/// bounded number of books unsent for each subscriber. A catch-up over a
/// long stream is read a window at a time into the subscriber's buffer,
/// after the call is answered, each read made only once the last is in the
/// buffer: a subscriber that takes nothing holds its buffer and one read,
/// never the stream. Read whole first, one slow subscriber of a long
/// stream holds the stream in memory, and a few exhaust it. Counted, not
/// timed: the served half is run only as far as the test lets it.
#[tokio::test]
async fn a_catch_up_holds_a_subscriber_its_buffer_and_one_read() {
    let pages = 3 * 1000 + 5;
    let (edge, held) = held_edge(Paged::new(vec![(order(1, None), pages)]), one_held());
    let request = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(order(1, None)),
            from_sequence: None,
        })),
    };
    let mut stream = edge
        .subscribe(Request::new(request))
        .await
        .expect("subscribed")
        .into_inner();
    assert_eq!(
        edge.coordinator.reads().books(),
        0,
        "nothing read before the answer"
    );
    let mut task = served_half(&held);
    let (books, ahead) = take_every_book(&edge, &mut task, &mut stream);
    assert!(
        ahead.iter().all(|&ahead| ahead <= 2),
        "the buffer's one book and one read: {ahead:?}"
    );
    let sequences: Vec<u64> = books.iter().flat_map(sequences).collect();
    assert_eq!(
        sequences,
        (0..pages).collect::<Vec<_>>(),
        "every page, once, in order"
    );
}

/// review r4 F14: an aggregate subscription with no cursors reads every
/// stream of the aggregate from its start; it too is read a stream and a
/// window at a time into the subscriber's buffer, so a subscriber that
/// takes nothing holds its buffer and one read, whatever the aggregate
/// holds, and is sent every stream's pages in the end.
#[tokio::test]
async fn an_aggregate_catch_up_holds_its_buffer_and_one_read_whatever_the_aggregate_holds() {
    let streams: Vec<(Cover, u64)> = (1..=40).map(|root| (order(root, None), 5)).collect();
    let (edge, held) = held_edge(Paged::new(streams), one_held());
    let request = SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(every_from(Vec::new()))),
    };
    let mut stream = edge
        .subscribe(Request::new(request))
        .await
        .expect("subscribed")
        .into_inner();
    assert_eq!(
        edge.coordinator.reads().books(),
        0,
        "nothing read before the answer"
    );
    let mut task = served_half(&held);
    let (books, ahead) = take_every_book(&edge, &mut task, &mut stream);
    assert!(
        ahead.iter().all(|&ahead| ahead <= 2),
        "the buffer's one book and one read: {ahead:?}"
    );
    assert_eq!(books.len(), 40, "one book per stream");
    for book in &books {
        assert_eq!(sequences(book), [0, 1, 2, 3, 4]);
    }
}

/// The host's time as a test's own hand moves it: a wait ends when the test
/// lets as long pass.
#[derive(Default)]
struct ByHand(std::sync::Mutex<Vec<(Duration, tokio::sync::oneshot::Sender<()>)>>);

impl ByHand {
    /// `span` passes: every wait begun that is no longer than it is over.
    fn pass(&self, span: Duration) {
        let mut waits = self.0.lock().unwrap();
        let begun = std::mem::take(&mut *waits);
        let (over, left): (Vec<_>, Vec<_>) =
            begun.into_iter().partition(|(after, _)| *after <= span);
        *waits = left;
        for (_, over) in over {
            let _ = over.send(());
        }
    }
}

impl Time for ByHand {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let (over, passed) = tokio::sync::oneshot::channel();
        self.0.lock().unwrap().push((after, over));
        Box::pin(async move {
            if passed.await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }

    fn now(&self) -> angzarr_ports::UnixTime {
        angzarr_ports::UnixTime::EPOCH
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A gate of one caller, who owns every stream until it is revoked, or until
/// they are taken away.
#[derive(Clone, Default)]
struct Revocable(
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::atomic::AtomicBool>,
);

impl Gate for Revocable {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        arrival: angzarr_coordinator::Arrival,
        credential: Option<&'a angzarr_coordinator::Credential>,
    ) -> BoxFuture<'a, Result<angzarr_coordinator::Principal<()>, Unauthenticated>> {
        angzarr_coordinator::Trusted.identify(arrival, credential)
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        !self.1.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn still_valid<'a>(&'a self, _identity: &'a ()) -> BoxFuture<'a, bool> {
        let good = !self.0.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { good })
    }
}

/// Why: a caller's first subscription to an aggregate may be sent years of
/// it, for as long as the caller takes to read them. Revoked meanwhile, it
/// is cut within the policy's time, and the rest is not read for it: asked
/// only once it had caught up, a revoked caller would be sent the whole
/// history.
#[tokio::test]
async fn a_caller_revoked_during_a_long_catch_up_is_cut() {
    let pages = 5 * WINDOW;
    let gate = Revocable::default();
    let time = Arc::new(ByHand::default());
    let held = Arc::new(Held::default());
    let reads = Paged::new(vec![(order(1, None), pages)]);
    let coordinator = angzarr_coordinator::Coordinator::new((), reads, gate.clone());
    let follow = Follow {
        revalidate: Duration::from_secs(2),
        ..one_held()
    };
    let edge = Edge::new(Arc::new(coordinator), held.clone(), time.clone()).with_follow(follow);
    let request = SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(every_from(Vec::new()))),
    };
    let subscribed = edge.subscribe(Request::new(request)).await;
    let mut stream = subscribed.expect("subscribed").into_inner();
    let mut task = served_half(&held);
    run_until_it_waits(&mut task);
    gate.0.store(true, std::sync::atomic::Ordering::SeqCst);
    time.pass(Duration::from_secs(2));

    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut sent = 0;
    let mut running = Some(task);
    let ended = loop {
        if let Some(mut task) = running.take() {
            if task.as_mut().poll(&mut cx).is_pending() {
                running = Some(task);
            }
        }
        match stream.as_mut().poll_next(&mut cx) {
            std::task::Poll::Ready(Some(Ok(book))) => sent += book.pages.len() as u64,
            std::task::Poll::Ready(Some(Err(status))) => break Some(status.code()),
            _ => break None,
        }
    };
    assert_eq!(ended, Some(tonic::Code::Unauthenticated), "after {sent}");
    assert!(sent <= 2 * WINDOW, "what it was sent already: {sent}");
}

/// Why: a book that is read waits for room in its subscriber's buffer, as long
/// as the subscriber takes. The caller is judged when there is room, not before
/// the wait: what it has lost meanwhile is not sent, and is not taken for sent
/// if it is given back.
#[tokio::test]
async fn a_book_that_waited_for_room_is_judged_when_there_is_some() {
    let gate = Revocable::default();
    let held = Arc::new(Held::default());
    let reads = Paged::new(vec![(order(1, None), 3 * WINDOW)]);
    let commits = reads.commits.clone();
    let coordinator = angzarr_coordinator::Coordinator::new((), reads, gate.clone());
    let time = Arc::new(ByHand::default());
    let edge = Edge::new(Arc::new(coordinator), held.clone(), time).with_follow(one_held());
    let request = SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(every_from(Vec::new()))),
    };
    let subscribed = edge.subscribe(Request::new(request)).await;
    let mut stream = subscribed.expect("subscribed").into_inner();
    let mut task = served_half(&held);
    run_until_it_waits(&mut task);
    assert_eq!(edge.coordinator.reads().books(), 2, "one waits for room");
    gate.1.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(taken(&mut stream).map(|book| book.pages.len()), Some(1000));
    run_until_it_waits(&mut task);
    assert_eq!(taken(&mut stream), None, "taken away as it waited");

    gate.1.store(false, std::sync::atomic::Ordering::SeqCst);
    commits.wrote(&[touched(order(1, None), 3 * WINDOW)]);
    run_until_it_waits(&mut task);
    let next = taken(&mut stream).expect("given back");
    assert_eq!(sequences(&next)[0], WINDOW, "from where it was");
}
