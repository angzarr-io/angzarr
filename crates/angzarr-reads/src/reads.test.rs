use std::sync::atomic::Ordering;
use std::sync::Arc;

use angzarr_coordinator_base::{Code, Refusal};
use angzarr_ports::contract::{self, main_stream, page};
use angzarr_ports::StoreError;
use angzarr_proto::v1::event_page::Body;
use angzarr_proto::v1::{AngzarrReason, Cover, EventBook, Uuid};
use prost::Message;

use super::*;
use crate::support::{
    block_on, cover, cover_in, reads_over, seed, sequences, unavailable, Clock, Handle, Upcaster,
};
use crate::Invalid;

fn query(cover: Cover, select: Select) -> Query {
    Query { cover, select }
}

/// A handle with `player`'s stream 1 holding `pages` pages.
fn player(pages: u64) -> Handle {
    let handle = Handle::new();
    block_on(seed(&handle.store, main_stream("player", 1), pages));
    handle
}

fn pages_per_book(max_pages: usize) -> Limits {
    Limits {
        max_pages,
        max_bytes: usize::MAX,
    }
}

fn invalid(error: ReadError) -> Invalid {
    match error {
        ReadError::Invalid(invalid) => invalid,
        other => panic!("not an Invalid: {other:?}"),
    }
}

// ----------------------------------------------------------- events: stream

/// A read from a sequence answers the pages from it, in order, cut into
/// books of the limit's size; every book carries the stream's cover and the
/// sequence after the last event of the whole answer (not of the book: a
/// client's resume point is its own last sequence plus one).
#[test]
fn events_from_a_sequence_return_pages_in_order_and_chunk_by_size() {
    let handle = player(5);
    let reads = reads_over(&handle).with_limits(pages_per_book(2));
    let books = block_on(reads.events(&query(
        cover("player", 1),
        Select::Range { from: 1, to: None },
    )))
    .unwrap();
    assert_eq!(
        books.iter().map(sequences).collect::<Vec<_>>(),
        [vec![1, 2], vec![3, 4]]
    );
    for book in &books {
        assert_eq!(book.cover, Some(cover("player", 1)));
        assert_eq!(
            book.next_sequence,
            Some(Sequence::at(5)),
            "after the last event of the answer"
        );
        assert!(book.snapshot.is_none(), "no snapshots");
    }
}

/// Size is bytes too: a limit that fits two encoded pages cuts at two.
#[test]
fn books_are_cut_by_encoded_size_as_well() {
    let handle = player(5);
    // Page 0 is smaller (proto3 leaves its sequence out): two pages of the
    // later size fit [0, 1] and [2, 3] exactly.
    let two = 2 * page(1, 1).encoded_len();
    let reads = reads_over(&handle).with_limits(Limits {
        max_pages: usize::MAX,
        max_bytes: two,
    });
    let books = block_on(reads.events(&query(cover("player", 1), Select::All))).unwrap();
    assert_eq!(
        books.iter().map(sequences).collect::<Vec<_>>(),
        [vec![0, 1], vec![2, 3], vec![4]]
    );
}

/// A read from the head or past it is ONE empty book that knows the head,
/// not no book and not an error.
#[test]
fn reading_past_the_head_is_one_empty_book_at_the_head() {
    let handle = player(5);
    let reads = reads_over(&handle);
    for from in [5, 9] {
        let books =
            block_on(reads.events(&query(cover("player", 1), Select::Range { from, to: None })))
                .unwrap();
        assert_eq!(
            books,
            [EventBook {
                cover: Some(cover("player", 1)),
                pages: Vec::new(),
                next_sequence: Some(Sequence::at(5)),
                ..EventBook::default()
            }],
            "from {from}"
        );
    }
}

/// A stream that was never written is not an error: one empty book at 0.
#[test]
fn an_absent_stream_reads_as_empty_at_zero() {
    let handle = player(2);
    let books =
        block_on(reads_over(&handle).events(&query(cover("player", 9), Select::All))).unwrap();
    assert_eq!(
        books,
        [EventBook {
            cover: Some(cover("player", 9)),
            pages: Vec::new(),
            next_sequence: Some(Sequence::at(0)),
            ..EventBook::default()
        }]
    );
}

/// Each selection answers its own pages: a range, a set, as of a sequence,
/// all; and its next sequence is the one after the last of them, whatever more
/// the stream has (C-2121). A selection that keeps nothing of a stream that has
/// pages is the empty book at the head.
#[test]
fn each_selection_answers_its_pages_of_a_stream() {
    let handle = player(6);
    let reads = reads_over(&handle);
    let read = |select, next| {
        let books = block_on(reads.events(&query(cover("player", 1), select))).unwrap();
        assert_eq!(books.len(), 1);
        assert_eq!(books[0].next_sequence, Some(Sequence::at(next)));
        sequences(&books[0])
    };
    assert_eq!(read(Select::All, 6), [0, 1, 2, 3, 4, 5]);
    assert_eq!(
        read(
            Select::Range {
                from: 1,
                to: Some(3)
            },
            3
        ),
        [1, 2]
    );
    assert_eq!(read(Select::Sequences([4, 1, 77].into()), 5), [1, 4]);
    assert_eq!(read(Select::AsOfSequence(2), 3), [0, 1, 2]);
    assert_eq!(read(Select::AsOfSequence(u64::MAX), 6), [0, 1, 2, 3, 4, 5]);
    assert_eq!(read(Select::Sequences([77].into()), 6), Vec::<u64>::new());
}

/// As of a time reads the stream and cuts it at the time, or, with a time
/// port, asks the port and does not read the stream at all.
#[test]
fn as_of_a_time_is_cut_from_a_read_or_asked_of_the_time_port() {
    let handle = player(6);
    let at = Select::AsOfTime(contract::at(2));
    let books =
        block_on(reads_over(&handle).events(&query(cover("player", 1), at.clone()))).unwrap();
    assert_eq!(sequences(&books[0]), [0, 1, 2]);
    assert_eq!(books[0].next_sequence, Some(Sequence::at(3)));
    assert_eq!(handle.calls(), 1);

    let clock = Arc::new(Clock {
        store: handle.store.clone(),
        asked: 0.into(),
    });
    let before = handle.calls();
    let books = block_on(
        reads_over(&handle)
            .with_time(clock.clone())
            .events(&query(cover("player", 1), at)),
    )
    .unwrap();
    assert_eq!(sequences(&books[0]), [0, 1, 2]);
    assert_eq!(books[0].next_sequence, Some(Sequence::at(3)));
    assert_eq!(clock.asked.load(Ordering::SeqCst), 1);
    assert_eq!(handle.calls(), before, "the port answered, no stream read");
}

/// One read of the store per request: a page another process appends while
/// the books are being cut is in none of them, and every book names the
/// same next sequence, that of the read. The write lands right after the read answers.
#[test]
fn a_write_during_the_read_does_not_tear_the_books() {
    let handle = player(3);
    handle.after_next_read(|store| {
        block_on(contract::append(
            store,
            main_stream("player", 1),
            3,
            &[page(3, 1)],
        ))
        .unwrap();
    });
    let reads = reads_over(&handle).with_limits(pages_per_book(2));
    let books = block_on(reads.events(&query(cover("player", 1), Select::All))).unwrap();
    assert_eq!(
        books.iter().map(sequences).collect::<Vec<_>>(),
        [vec![0, 1], vec![2]]
    );
    assert!(books
        .iter()
        .all(|book| book.next_sequence == Some(Sequence::at(3))));
    assert_eq!(handle.calls(), 1, "one store read for the request");

    let books = block_on(reads.events(&query(cover("player", 1), Select::All))).unwrap();
    assert_eq!(
        books.iter().map(sequences).collect::<Vec<_>>(),
        [vec![0, 1], vec![2, 3]]
    );
}

/// A store that cannot answer fails the read under its key.
#[test]
fn a_store_failure_fails_the_read_with_its_key() {
    let handle = player(3);
    handle.fail_next_read(unavailable());
    let error =
        block_on(reads_over(&handle).events(&query(cover("player", 1), Select::All))).unwrap_err();
    let coded = error.coded();
    assert_eq!(coded.code, Code::Unavailable);
    assert_eq!(coded.key, AngzarrReason::StoreUnavailable.as_str_name());
}

// --------------------------------------------------------------- upcasting

/// Every page of every book is upcast when a port is given, through the
/// port of the book's aggregate, after the read and before the books are cut
/// (so the size judged is the answered pages'); with none, pages are as
/// stored.
#[test]
fn every_page_read_is_upcast_when_a_port_is_given() {
    let handle = player(5);
    let port = Upcaster::new(false);
    let reads = reads_over(&handle)
        .with_upcast(port.clone())
        .with_limits(pages_per_book(2));
    let books = block_on(reads.events(&query(cover("player", 1), Select::All))).unwrap();
    assert_eq!(books.len(), 3);
    for page in books.iter().flat_map(|book| &book.pages) {
        let Some(Body::Event(any)) = &page.body else {
            panic!("an event")
        };
        assert_eq!(any.type_url, "/up.player");
        assert_eq!(any.value[..], [page.plain_sequence() as u8]);
    }
    assert_eq!(*port.asked.lock().unwrap(), ["player"], "one request");

    let plain =
        block_on(reads_over(&handle).events(&query(cover("player", 1), Select::All))).unwrap();
    let Some(Body::Event(any)) = &plain[0].pages[0].body else {
        panic!("an event")
    };
    assert_eq!(any.type_url, "/angzarr.contract.v1.Page");
}

/// A down upcaster fails the read UNAVAILABLE under its key, with the aggregate.
#[test]
fn a_down_upcaster_fails_the_read_unavailable_with_its_key() {
    let handle = player(2);
    let reads = reads_over(&handle).with_upcast(Upcaster::new(true));
    let coded = block_on(reads.events(&query(cover("player", 1), Select::All)))
        .unwrap_err()
        .coded();
    assert_eq!(coded.code, Code::Unavailable);
    assert_eq!(coded.key, AngzarrReason::UpcasterUnavailable.as_str_name());
    assert_eq!(coded.args["aggregate"], "player");
}

/// Why (ruling 442): events that are at hand are answered as a read answers them,
/// upcast and cut within the limits, and the store is asked for none: a follower
/// told of a commit would else be sent other events than one that reads it.
#[test]
fn events_at_hand_are_answered_as_a_read_answers_them() {
    let handle = player(5);
    let all = query(cover("player", 1), Select::All);
    let stored = block_on(reads_over(&handle).event_book(&all))
        .unwrap()
        .pages;
    let upcast = |handle| {
        reads_over(handle)
            .with_upcast(Upcaster::new(false))
            .with_limits(pages_per_book(2))
    };
    let read = block_on(upcast(&handle).events(&all)).unwrap();
    let empty = Handle::new();
    let (reads, stream) = (upcast(&empty), cover("player", 1));
    let written = reads.written(&stream, stored, 5);
    assert_eq!(block_on(written).unwrap(), read);
}

/// No page, no request: an absent stream asks the upcaster nothing, so a
/// down one does not fail it.
#[test]
fn an_empty_book_asks_the_upcaster_nothing() {
    let handle = player(2);
    let reads = reads_over(&handle).with_upcast(Upcaster::new(true));
    let books = block_on(reads.events(&query(cover("player", 9), Select::All))).unwrap();
    assert_eq!(books.len(), 1);
    assert!(books[0].pages.is_empty());
}

// -------------------------------------------------------------- validation

/// A malformed cover is INVALID_ARGUMENT before any store call, one that
/// names an edition too (C-2291: none is known), with its own key: a table of
/// requests and what each is.
#[test]
fn a_malformed_cover_is_invalid_argument() {
    let handle = player(2);
    let reads = reads_over(&handle);
    let with_root = |bytes: usize| Cover {
        root: Some(Uuid {
            value: vec![1; bytes].into(),
        }),
        ..cover("player", 1)
    };
    let no_aggregate = Cover {
        aggregate: String::new(),
        ..cover("player", 1)
    };
    let aggregate_only = Cover {
        root: None,
        ..cover("player", 1)
    };
    let unknown = |edition: &str| Invalid::UnknownEdition {
        edition: edition.to_string(),
    };
    let rows = [
        (no_aggregate, Invalid::NoAggregate),
        (with_root(15), Invalid::BadRoot),
        (with_root(17), Invalid::BadRoot),
        (aggregate_only, Invalid::NoTarget),
        (cover_in("player", 1, "what-if"), unknown("what-if")),
        (cover_in("player", 1, ""), unknown("")),
    ];
    for (cover, expected) in rows {
        let query = query(cover, Select::All);
        for error in [
            block_on(reads.events(&query)).unwrap_err(),
            block_on(reads.event_book(&query)).unwrap_err(),
        ] {
            assert_eq!(error.coded().code, Code::InvalidArgument, "{expected:?}");
            assert_eq!(invalid(error), expected);
        }
    }
    assert_eq!(handle.calls(), 0, "refused before any store call");
}

// ----------------------------------------------------------- list streams

/// Every stream of every aggregate in a list, each once.
#[test]
fn list_streams_answers_one_cover_per_stream_of_every_aggregate() {
    let handle = Handle::new();
    block_on(seed(&handle.store, main_stream("player", 1), 2));
    block_on(seed(&handle.store, main_stream("order", 2), 1));
    let listed = block_on(reads_over(&handle).list_streams(None)).unwrap();
    let mut listed: Vec<Cover> = listed.into_iter().map(|(cover, _)| cover).collect();
    listed.sort_by(|one, other| one.aggregate.cmp(&other.aggregate));
    assert_eq!(listed, [cover("order", 2), cover("player", 1)]);
}

// ------------------------------------------------------------- unary book

/// GetEventBook is one book: the whole read when it fits one, otherwise
/// RESOURCE_EXHAUSTED with what it would take (a unary RPC cannot chunk).
#[test]
fn get_event_book_past_the_limit_is_resource_exhausted() {
    let handle = player(5);
    let q = query(cover("player", 1), Select::All);

    let fits = reads_over(&handle).with_limits(pages_per_book(5));
    let book = block_on(fits.event_book(&q)).unwrap();
    assert_eq!(sequences(&book), [0, 1, 2, 3, 4]);
    assert_eq!(book.next_sequence, Some(Sequence::at(5)));

    let over = reads_over(&handle).with_limits(Limits {
        max_pages: 4,
        max_bytes: 1 << 20,
    });
    let error = block_on(over.event_book(&q)).unwrap_err();
    assert_eq!(error.coded().code, Code::ResourceExhausted);
    assert_eq!(
        invalid(error),
        Invalid::TooLarge {
            books: 2,
            pages: 5,
            max_pages: 4,
            max_bytes: 1 << 20
        }
    );
}

/// An absent stream, or past the head, is one empty book on the unary read
/// too.
#[test]
fn get_event_book_of_an_absent_stream_is_the_empty_book() {
    let handle = player(2);
    let book =
        block_on(reads_over(&handle).event_book(&query(cover("player", 9), Select::All))).unwrap();
    assert_eq!(book.cover, Some(cover("player", 9)));
    assert!(book.pages.is_empty());
    assert_eq!(book.next_sequence, Some(Sequence::at(0)));
}

// ----------------------------------------------------------- read-only

/// A handle that has no `write` at all serves every read: `Handle` is an
/// `EventRead` and no `EventStore`, and is what the engine is built over in
/// every test of this file; here each read is asked once, with every
/// optional port given.
#[test]
fn a_read_only_store_handle_serves_every_read() {
    let handle = player(1);
    block_on(seed(&handle.store, main_stream("hand", 3), 1));
    let reads = reads_over(&handle)
        .with_upcast(Upcaster::new(false))
        .with_time(Arc::new(Clock {
            store: handle.store.clone(),
            asked: 0.into(),
        }));
    assert_eq!(
        block_on(reads.events(&query(cover("player", 1), Select::All)))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        sequences(&block_on(reads.event_book(&query(cover("hand", 3), Select::All))).unwrap()),
        [0]
    );
    assert_eq!(block_on(reads.list_streams(None)).unwrap().len(), 2);
    let _: Option<StoreError> = None;
}

// ------------------------------------------------------------------ store

/// Why: a frontend that follows a stream asks the engine's own store for
/// what the engine does not answer (its change token, its commit push), so
/// `store` is that store, not another handle.
#[test]
fn the_engine_hands_out_the_store_it_reads() {
    let handle = player(2);
    let reads = reads_over(&handle);
    assert!(Arc::ptr_eq(&reads.store().0, &handle.0));
}
