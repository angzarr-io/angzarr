//! `GetEvents` over a real Unix socket: what a poller that has only a
//! socket path and a token sees, selection by selection, what a caller
//! beyond an aggregate's reach sees (nothing, as of a stream that is not
//! there), and what a read by correlation answers a caller of the streams it
//! does not own (none).

use crate::counter;
use crate::support;

use angzarr_coordinator::{Arrival, Reach};
use angzarr_coordinator_grpc::error_info;
use angzarr_ports::{EventRead, EventStore, StreamRef, Write};
use angzarr_proto::v1::{event_page, Cover, EventBook, EventMeta, EventPage, Sequence};
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::{
    query, temporal_query, Query, SequenceSet, TemporalQuery,
};
use counter::{
    bearing, commands, counted, cover, events, from_sequence, serve, serve_declared, Harness,
    AGGREGATE, COUNTED, NOT_EIGHT, SEVEN, WRITER,
};
use test_dir::TestDir;
use tonic::transport::Channel;
use tonic::Code;

async fn seeded(name: &str, facts: usize) -> (TestDir, Harness, Channel) {
    let dir = TestDir::new(name);
    let harness = serve(support::socket_in(&dir, "s.sock")).await;
    let channel = support::uds(&harness.path).await;
    for n in 0..facts {
        commands(&channel)
            .record(bearing(counted(1, &format!("fact-{n}")), WRITER))
            .await
            .expect("applied");
    }
    (dir, harness, channel)
}

fn sequences(books: &[EventBook]) -> Vec<u64> {
    books
        .iter()
        .flat_map(|b| b.pages.iter().map(EventPage::plain_sequence))
        .collect()
}

/// Why: a feed polls "everything after what I have seen" as from = last+1,
/// and must get exactly those pages, in order, and no others (not the
/// pages of another stream).
#[tokio::test]
async fn events_from_a_sequence_return_pages_in_order_from_it() {
    let (_dir, harness, channel) = seeded("events-from", 4).await;
    commands(&channel)
        .record(bearing(counted(2, "elsewhere"), WRITER))
        .await
        .unwrap();

    let got = events(&channel, WRITER, from_sequence(1, 2)).await.unwrap();

    assert_eq!(sequences(&got), vec![2, 3]);
    assert!(got.iter().all(|b| b.next_sequence == Some(Sequence::at(4))));
    drop(harness);
}

/// Why: a poll that has caught up is not an error and not silence: it is one
/// empty book that still says where the stream ends, so the next poll asks
/// from there.
#[tokio::test]
async fn reading_past_the_head_is_one_empty_book_at_the_head() {
    let (_dir, _harness, channel) = seeded("events-head", 3).await;

    let got = events(&channel, WRITER, from_sequence(1, 3)).await.unwrap();

    assert_eq!(got.len(), 1);
    assert!(got[0].pages.is_empty());
    assert_eq!(got[0].next_sequence, Some(Sequence::at(3)));
}

/// Why: the other selections of a query reach the engine as the caller
/// asked: a set of sequences, a point in time as of a sequence, and no
/// selection at all (every page).
#[tokio::test]
async fn the_selections_reach_the_engine_as_asked() {
    let (_dir, _harness, channel) = seeded("events-select", 4).await;
    let with = |selection| Query {
        cover: Some(cover(1)),
        selection,
        correlation_id: None,
    };

    let set = with(Some(query::Selection::Sequences(SequenceSet {
        values: vec![Sequence::at(0), Sequence::at(3)],
    })));
    let as_of = with(Some(query::Selection::Temporal(TemporalQuery {
        point_in_time: Some(temporal_query::PointInTime::AsOfSequence(Sequence::at(1))),
    })));
    let all = with(None);

    assert_eq!(
        sequences(&events(&channel, WRITER, set).await.unwrap()),
        vec![0, 3]
    );
    assert_eq!(
        sequences(&events(&channel, WRITER, as_of).await.unwrap()),
        vec![0, 1]
    );
    assert_eq!(
        sequences(&events(&channel, WRITER, all).await.unwrap()),
        vec![0, 1, 2, 3]
    );
}

/// Why: an aggregate the caller may not reach is indistinguishable from a
/// stream that has no events: the same empty book at 0, not an error to
/// probe; and Handle answers it exactly as it answers an aggregate not served.
/// Here the listener declares `ip` for an aggregate served to loopback only.
#[tokio::test]
async fn an_aggregate_beyond_the_arrival_reach_is_hidden_exactly_as_an_absent_one() {
    let dir = TestDir::new("events-hidden");
    let hidden = serve_declared(
        support::socket_in(&dir, "h.sock"),
        Reach::Loopback,
        Some(Arrival::Ip),
    )
    .await;
    let missing = serve_declared(support::socket_in(&dir, "m.sock"), Reach::None, None).await;
    let (hidden_channel, missing_channel) = (
        support::uds(&hidden.path).await,
        support::uds(&missing.path).await,
    );

    let read = events(&hidden_channel, WRITER, from_sequence(1, 0))
        .await
        .unwrap();
    assert_eq!(read.len(), 1);
    assert!(read[0].pages.is_empty());
    assert_eq!(read[0].next_sequence, Some(Sequence::at(0)));

    let from_hidden = commands(&hidden_channel)
        .record(bearing(counted(1, "a"), WRITER))
        .await
        .unwrap_err();
    let from_missing = commands(&missing_channel)
        .record(bearing(counted(1, "a"), WRITER))
        .await
        .unwrap_err();
    assert_eq!(from_hidden.code(), Code::NotFound);
    assert_eq!(from_hidden.message(), from_missing.message());
    assert_eq!(
        from_hidden.details(),
        from_missing.details(),
        "the ErrorInfo too"
    );
    assert_eq!(
        error_info(&from_hidden)
            .unwrap()
            .metadata
            .get("aggregate")
            .map(String::as_str),
        Some(AGGREGATE)
    );
    // And nothing was written behind either.
    assert!(EventRead::covers(&*hidden.store, AGGREGATE)
        .await
        .unwrap()
        .is_empty());
    assert!(EventRead::covers(&*missing.store, AGGREGATE)
        .await
        .unwrap()
        .is_empty());
}

/// Why: a malformed query is the caller's mistake, said plainly and keyed.
#[tokio::test]
async fn a_malformed_root_is_invalid_argument_with_its_key() {
    let (_dir, _harness, channel) = seeded("events-bad-root", 0).await;
    let mut bad = from_sequence(1, 0);
    bad.cover.as_mut().unwrap().root = Some(angzarr_proto::v1::Uuid {
        value: vec![1; 3].into(),
    });

    let status = events(&channel, WRITER, bad).await.unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        error_info(&status).unwrap().reason,
        "angzarr-reads-bad-root"
    );
}

/// One page of `correlation` appended to stream `n`, as any writer's
/// commit lands it: what a root-less query by that correlation finds.
async fn correlated(store: &angzarr_ports::memory::MemoryStore, n: u8, correlation: [u8; 16]) {
    let root = angzarr_proto::uuid::Uuid::from_bytes([n; 16]);
    let stream = StreamRef::main(AGGREGATE, root);
    let head = EventRead::read(store, stream, 0, None)
        .await
        .expect("read")
        .next_sequence;
    let page = EventPage {
        body: Some(event_page::Body::Event(Any {
            type_url: COUNTED.to_string(),
            value: vec![n].into(),
        })),
        meta: Some(EventMeta {
            correlation_id: Some(angzarr_proto::v1::Uuid {
                value: correlation.to_vec().into(),
            }),
            ..EventMeta::default()
        }),
        sequence: Some(Sequence::at(head)),
    };
    let pages = [page];
    EventStore::write(store, Write::append(AGGREGATE, stream, head, &pages))
        .await
        .expect("appended");
}

/// Why: a read by correlation answers every stream holding a page of it,
/// and the gate's `owns` is, for a correlation read, a filter: "a stream
/// not owned is dropped, never errored" (angzarr_coordinator::Gate::owns).
/// Streams 7 and 8 both hold a page of one correlation; the caller owns
/// every stream but 8. Its query names the aggregate and the correlation
/// and no root, so it names no stream, and the gate, asked of that cover,
/// refuses nothing. The failure mode: stream 8 answered to a caller that
/// does not own it, because only the root-less cover was asked of the gate
/// and no stream the read found.
#[tokio::test]
async fn a_root_less_read_by_correlation_answers_no_stream_the_caller_does_not_own() {
    let (_dir, harness, channel) = seeded("events-root-less-owned", 0).await;
    let correlation = [0xc0; 16];
    correlated(&harness.store, 7, correlation).await;
    correlated(&harness.store, 8, correlation).await;
    let query = Query {
        cover: Some(Cover {
            aggregate: AGGREGATE.to_string(),
            root: None,
            edition: None,
        }),
        selection: None,
        correlation_id: Some(angzarr_proto::v1::Uuid {
            value: correlation.to_vec().into(),
        }),
    };

    let books = events(&channel, NOT_EIGHT, query)
        .await
        .expect("a correlation read is answered, not refused");

    let answered: Vec<Cover> = books.iter().filter_map(|book| book.cover.clone()).collect();
    assert_eq!(
        answered,
        [cover(7)],
        "stream 7 answered; stream 8, which the caller does not own, dropped"
    );
}

/// A query of the aggregate by `correlation`, naming no root.
fn root_less(correlation: [u8; 16]) -> Query {
    Query {
        cover: Some(Cover {
            aggregate: AGGREGATE.to_string(),
            root: None,
            edition: None,
        }),
        selection: None,
        correlation_id: Some(angzarr_proto::v1::Uuid {
            value: correlation.to_vec().into(),
        }),
    }
}

/// Why: a root-less read by correlation names no stream, so the gate is
/// asked of the streams it finds, one by one, and never of the root-less
/// cover. A caller that owns only stream 7 owns no root-less cover; the
/// failure mode is refusing it the whole read (PERMISSION_DENIED) instead
/// of answering the one stream of the correlation it owns.
#[tokio::test]
async fn a_root_less_read_by_correlation_answers_the_one_stream_owned_by_a_caller_owning_one() {
    let (_dir, harness, channel) = seeded("events-root-less-seven", 0).await;
    let correlation = [0xc1; 16];
    correlated(&harness.store, 7, correlation).await;
    correlated(&harness.store, 8, correlation).await;

    let books = events(&channel, SEVEN, root_less(correlation))
        .await
        .expect("a correlation read is answered, not refused");

    let answered: Vec<Cover> = books.iter().filter_map(|book| book.cover.clone()).collect();
    assert_eq!(answered, [cover(7)]);
}

/// Why: a correlation read whose every stream the caller does not own is
/// a filter that left nothing, answered as a correlation no stream holds
/// (no book), never as a refusal that would tell the caller the streams
/// exist.
#[tokio::test]
async fn a_root_less_read_by_correlation_of_streams_none_owned_answers_no_book() {
    let (_dir, harness, channel) = seeded("events-root-less-none", 0).await;
    let correlation = [0xc2; 16];
    correlated(&harness.store, 8, correlation).await;

    let books = events(&channel, SEVEN, root_less(correlation))
        .await
        .expect("a correlation read is answered, not refused");

    assert_eq!(books, Vec::<EventBook>::new());
}
