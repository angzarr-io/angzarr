//! The subscription's pure parts: the cover it follows, the watermark that
//! keeps it free of gaps and repeats, its default policy, and what wakes it.

use std::time::Duration;

use angzarr_ports::CommitSignal;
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

/// Why: the read is from the watermark, to the stream's end, of that
/// stream alone.
#[test]
fn the_read_is_from_the_watermark_to_the_end() {
    let position = Position {
        cover: cover(),
        next: 7,
    };
    assert_eq!(
        position.query(),
        Query {
            cover: cover(),
            select: Select::Range { from: 7, to: None },
            correlation: None,
        }
    );
}

/// Why: what was delivered is never delivered again, and the watermark
/// moves past the last page sent, so the next read starts where this one
/// ended.
#[test]
fn a_fresh_book_drops_what_was_delivered_and_moves_the_watermark() {
    let mut position = Position {
        cover: cover(),
        next: 2,
    };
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
    let mut position = Position {
        cover: cover(),
        next: 1,
    };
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
    let mut position = Position {
        cover: cover(),
        next: 2,
    };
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
    let mut position = Position {
        cover: cover(),
        next: 3,
    };
    assert_eq!(position.fresh(book(&[])), None);
    assert_eq!(position.next, 3);
}

/// Why: the watermark at the last sequence a stream can hold stays there
/// rather than wrapping back to the stream's start.
#[test]
fn the_watermark_never_wraps() {
    let mut position = Position {
        cover: cover(),
        next: u64::MAX,
    };
    let fresh = position.fresh(book(&[u64::MAX])).expect("the last page");
    assert_eq!(sequences(&fresh), vec![u64::MAX]);
    assert_eq!(position.next, u64::MAX);
}

// ------------------------------------------------------------ the policy

/// Why: an embedder that names no policy gets the documented one.
#[test]
fn the_default_policy_is_the_documented_one() {
    assert_eq!(Follow::default(), Follow::DEFAULT);
    assert_eq!(Follow::DEFAULT.poll, Duration::from_millis(500));
    assert_eq!(Follow::DEFAULT.revalidate_every.get(), 4);
    assert_eq!(Follow::DEFAULT.buffer.get(), 16);
    assert_eq!(Follow::DEFAULT.patience, Duration::from_secs(30));
}

// ----------------------------------------------------------- what wakes

/// Why: a push wakes the subscription at once, whatever the poll.
#[tokio::test]
async fn a_push_wakes_before_the_poll() {
    let (tx, _rx) = mpsc::channel(1);
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    signal.notify();
    let woke = tokio::time::timeout(
        Duration::from_secs(300),
        woken(Some(&mut wait), &tx, Duration::from_secs(3600)),
    )
    .await;
    assert_eq!(woke, Ok(Woke::Pushed));
}

/// Why: with no push, or none yet, the poll comes round.
#[tokio::test]
async fn the_poll_wakes_when_nothing_is_pushed() {
    let (tx, _rx) = mpsc::channel(1);
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    let polled = woken(Some(&mut wait), &tx, Duration::from_millis(10)).await;
    assert_eq!(polled, Woke::Polled);
    assert_eq!(
        woken(None, &tx, Duration::from_millis(10)).await,
        Woke::Polled
    );
}

/// Why: a subscriber that left ends the wait first, even with a push ready.
#[tokio::test]
async fn a_subscriber_gone_wins_over_a_push() {
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let signal = CommitSignal::new();
    let mut wait = signal.wait();
    signal.notify();
    assert_eq!(
        woken(Some(&mut wait), &tx, Duration::from_secs(3600)).await,
        Woke::Gone
    );
}

// ------------------------------------------------------ the aggregate target

fn order(root: u8, edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(WireUuid {
            value: vec![root; 16].into(),
        }),
        edition: edition.map(str::to_string),
    }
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
    assert_eq!(
        watched.positions,
        [Position {
            cover: order(1, None),
            next: 3,
        }]
    );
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

/// C-0953, C-0955: what an aggregate's listing adds is each stream of the
/// subscription's timeline it does not yet read, from its start; another
/// timeline's streams, and those the gate does not give, are never read,
/// and a stream already read keeps its watermark.
#[test]
fn a_listing_adds_the_new_streams_of_the_timeline_from_their_start() {
    let mut watched = Watched::aggregate(aggregate_from(
        vec![cursor(order(1, Some("what-if")), 3)],
        Some("what-if"),
    ))
    .unwrap();
    let listed = vec![
        order(1, None),
        order(1, Some("what-if")),
        order(2, Some("what-if")),
        order(3, Some("what-if")),
        order(4, Some("other")),
    ];
    watched.admit(listed, &|cover: &Cover| cover != &order(3, Some("what-if")));
    assert_eq!(
        watched.positions,
        [
            Position {
                cover: order(1, Some("what-if")),
                next: 3,
            },
            Position {
                cover: order(2, Some("what-if")),
                next: 0,
            },
        ]
    );
    // A stream target lists nothing.
    let mut one = Watched::stream(StreamFrom {
        cover: Some(order(1, None)),
        from_sequence: Some(Sequence::at(2)),
    })
    .unwrap();
    one.admit(vec![order(2, None)], &|_: &Cover| true);
    assert_eq!(
        one.positions,
        [Position {
            cover: order(1, None),
            next: 2,
        }]
    );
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
/// is its own stream's, and a listing adds every timeline's new streams
/// (an edition forked after it opened included), never one the gate does
/// not give. Taking it as main's would lose every edition's events.
#[test]
fn an_aggregate_target_with_no_edition_reads_every_edition() {
    let mut watched = Watched::aggregate(every_from(vec![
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
    let listed = vec![
        order(1, None),
        order(1, Some("what-if")),
        order(1, Some("later")),
        order(2, Some("other")),
        order(3, None),
    ];
    watched.admit(listed, &|cover: &Cover| cover != &order(3, None));
    let positions: Vec<(Cover, u64)> = watched
        .positions
        .iter()
        .map(|p| (p.cover.clone(), p.next))
        .collect();
    assert_eq!(
        positions,
        [
            (order(1, None), 2),
            (order(1, Some("what-if")), 4),
            (order(1, Some("later")), 0),
            (order(2, Some("other")), 0),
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
/// ancestor's lies below it), across the books of one read; a read from
/// past the fork holds none and is all the edition's own.
#[test]
fn an_edition_stream_read_for_every_edition_is_its_own_pages_only() {
    let own = |books: Vec<EventBook>| -> Vec<Vec<u64>> {
        own_pages(books).iter().map(sequences).collect()
    };
    assert_eq!(own(vec![forked_book(&[0, 1, 2, 3, 4], &[3])]), [vec![3, 4]]);
    assert_eq!(
        own(vec![
            forked_book(&[0, 1, 2, 3], &[3]),
            forked_book(&[4, 5, 6], &[5])
        ]),
        [vec![5, 6]],
        "forked from an edition: its own fork is the last"
    );
    assert_eq!(own(vec![book(&[5, 6]), book(&[7])]), [vec![5, 6], vec![7]]);
    assert_eq!(own(Vec::new()), Vec::<Vec<u64>>::new());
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
    let (subscriber, mut rx) = Subscriber::channel(held(2, Duration::from_millis(1)));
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
        crate::error_info(&last).map(|info| info.reason),
        Some("DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW".to_string())
    );
    assert!(rx.recv().await.is_none(), "nothing after the drop");
}

/// Why: backpressure, not a drop, while the subscriber keeps taking: a
/// buffer of one, three books, and a reader taking each in turn.
#[tokio::test]
async fn a_subscriber_that_takes_within_its_patience_is_sent_everything() {
    let (subscriber, mut rx) = Subscriber::channel(held(1, Duration::from_secs(3600)));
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
    let (subscriber, rx) = Subscriber::channel(held(1, Duration::from_secs(3600)));
    drop(rx);
    assert_eq!(subscriber.send(vec![book(&[0])]).await, Sent::Gone);
}

/// Why: the stream's last item (a revocation, a failed read, the drop)
/// has its slot held back, so it is delivered even onto a full buffer and
/// never waits on the subscriber.
#[tokio::test]
async fn the_last_item_gets_through_a_full_buffer() {
    let (subscriber, mut rx) = Subscriber::channel(held(1, Duration::from_millis(1)));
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
