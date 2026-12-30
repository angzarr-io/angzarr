//! The reads and the credential, against a scripted writer.

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{EventRead, Head, ListStreams, StoreError};
use angzarr_proto::time::WireTime;
use angzarr_proto::v1::{Cover, Sequence};
use angzarr_proto_transport_distributed::v1::SequenceRange;

use angzarr_proto_transport_distributed::{BearerInterceptor, BearerNotText};
use tonic::{Request, Status};

use crate::writer::{Asked, Writer};

fn cover(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// Why: the aggregate filter (decision 14.128) is asked of the writer, not
/// applied after every aggregate's streams crossed the wire; unset, every
/// aggregate's. Each stream comes with the head the writer answered
/// (`StreamHead`, decision 14.166).
#[tokio::test]
async fn list_streams_asks_the_writer_for_an_aggregates_streams() {
    let writer = Writer::default();
    writer.holds(cover("a", 1), vec![]);
    writer.holds(cover("b", 2), vec![page(0, 1), page(1, 2)]);
    let store = writer.serve().await;
    assert_eq!(
        store.list_streams(Some("a")).await,
        Ok(vec![(cover("a", 1), 0)])
    );
    assert_eq!(
        store.list_streams(None).await,
        Ok(vec![(cover("a", 1), 0), (cover("b", 2), 2)])
    );
    assert_eq!(store.covers("b").await, Ok(vec![cover("b", 2)]));
    assert_eq!(
        writer.asked(),
        [
            Asked::ListStreams(Some("a".to_string())),
            Asked::ListStreams(None),
            Asked::ListStreams(Some("b".to_string())),
        ]
    );
}

/// Why: the remote store's reads are the bus's recovery: a range is asked
/// as the query's `SequenceRange` of `Sequence`s, and the answer is the
/// pages in it. The writer's answer ends at its last event
/// (C-2121), so one that fills its range does not say where the stream ends, and
/// neither does the read, which asks the writer nothing more.
#[tokio::test]
async fn a_read_asks_its_range_once_and_answers_the_pages() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    let pages = vec![page(0, 1), page(1, 2), page(2, 3)];
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve().await;
    let slice = store.read(s, 1, Some(2)).await.unwrap();
    assert_eq!(slice.pages, pages[1..2]);
    let range = SequenceRange {
        lower: Some(Sequence::at(1)),
        upper: Some(Sequence::at(2)),
    };
    let asked = Asked::GetEvents(Some(s.to_cover()), Some(range));
    assert_eq!(writer.asked(), [asked], "once");
}

/// Why: a read that ends before its range does has met the stream's end, and one
/// of nothing may have: neither asks the writer twice, a handler's every
/// read past its last event being one of them.
#[tokio::test]
async fn a_read_that_met_the_end_asks_once() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    writer.holds(s.to_cover(), vec![page(0, 1), page(1, 2)]);
    let store = writer.serve().await;
    let reads = [
        (1, Some(9), 1),
        (2, Some(9), 0),
        (0, None, 2),
        (1, Some(1), 0),
    ];
    for (from, to, pages) in reads {
        let slice = store.read(s, from, to).await.unwrap();
        assert_eq!(slice.pages.len(), pages, "from {from}, to {to:?}");
    }
    assert_eq!(writer.asked().len(), 4);
}

/// Why: a head is asked for one number and one time. Read as a whole stream, each of its
/// events would cross the network for them.
#[tokio::test]
async fn a_head_brings_one_event_of_its_stream() {
    let writer = Writer::default();
    let (before, s) = (cover("a", 1), main_stream("a", 2));
    writer.holds(before, vec![page(0, 1)]);
    let pages: Vec<_> = (0..50u8).map(|n| page(n.into(), n)).collect();
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve().await;
    let head = store.head(s).await.unwrap();
    let last = pages[49].meta.as_ref().and_then(|meta| meta.recorded_at);
    assert_eq!(head.next_sequence, 50);
    assert_eq!(head.last_recorded_at, last.and_then(|at| at.time()));
    assert!(head.last_recorded_at.is_some());
    assert_eq!(writer.sent(), 1, "of its events");
    let from_the_last = SequenceRange {
        lower: Some(Sequence::at(49)),
        upper: None,
    };
    let asked = [
        Asked::ListStreams(Some("a".to_string())),
        Asked::GetEvents(Some(s.to_cover()), Some(from_the_last)),
    ];
    assert_eq!(writer.asked(), asked);
}

/// Why: the listing names no deleted stream (C-1220) and none that there never was, and
/// the first of these has the mark of its delete to be read: taken for one with no
/// events, it would begin again at 0.
#[tokio::test]
async fn a_stream_that_is_not_listed_has_the_head_that_its_events_say() {
    let writer = Writer::default();
    let (deleted, none) = (main_stream("a", 1), main_stream("a", 2));
    writer.holds(deleted.to_cover(), vec![page(7, 1)]);
    writer.lists_not(&deleted.to_cover());
    let store = writer.serve().await;
    assert_eq!(store.head(deleted).await.unwrap().next_sequence, 8);
    assert_eq!(store.head(none).await, Ok(Head::default()));
}

/// Why: a read says when the stream's last event was recorded only when it
/// reached that event: a read that stopped short knows no such time.
#[tokio::test]
async fn a_read_knows_the_last_recording_time_only_when_it_reached_the_end() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    let pages = vec![page(0, 1), page(1, 2)];
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve().await;
    let whole = store.read(s, 0, None).await.unwrap();
    let last = pages[1].meta.as_ref().and_then(|meta| meta.recorded_at);
    assert!(last.is_some());
    assert_eq!(whole.last_recorded_at, last.and_then(|at| at.time()));
    let short = store.read(s, 0, Some(1)).await.unwrap();
    assert_eq!(short.last_recorded_at, None);
}

/// Why (C-1519): one event that the writer cannot translate fails the whole read that takes
/// it in, and what is wrong with it no later try mends: answered as if the writer were away,
/// its handler would wait for ever. It is named, so that the reader has the events before
/// and after it: given those before it alone, he would take it for the stream's end.
#[tokio::test]
async fn an_event_that_the_writer_cannot_give_is_named_by_every_read_that_takes_it_in() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    writer.holds(s.to_cover(), vec![page(0, 1), page(1, 2), page(2, 3)]);
    writer.withholds(1);
    let store = writer.serve().await;
    for from in [0, 1] {
        let refused = store.read(s, from, None).await.unwrap_err();
        let StoreError::Unreadable {
            stream, sequence, ..
        } = refused
        else {
            panic!("{refused}");
        };
        assert_eq!((*stream, sequence), (s.to_cover(), 1));
    }
    assert_eq!(store.read(s, 0, Some(1)).await.unwrap().pages, [page(0, 1)]);
    assert_eq!(store.read(s, 2, None).await.unwrap().pages, [page(2, 3)]);
}

/// Why: where a stream ends does not hang on whether its last event can be given.
#[tokio::test]
async fn a_head_counts_an_event_that_the_writer_cannot_give() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    writer.holds(s.to_cover(), vec![page(0, 1), page(1, 2)]);
    writer.withholds(1);
    let head = writer.serve().await.head(s).await.unwrap();
    assert_eq!((head.next_sequence, head.last_recorded_at), (2, None));
}

/// Why: the writer's gate identifies the subscriber by what the host's
/// interceptor adds to each call: every call carries it, the reads and the
/// listing alike, and a store with no interceptor presents nothing.
#[tokio::test]
async fn every_call_carries_the_credential_the_hosts_interceptor_adds() {
    let writer = Writer::default();
    let store = writer
        .serve_intercepted(BearerInterceptor::new("secret").unwrap())
        .await;
    store.list_streams(None).await.unwrap();
    store.read(main_stream("a", 1), 0, None).await.unwrap();
    let anonymous = writer.serve().await;
    anonymous.list_streams(None).await.unwrap();
    assert_eq!(
        writer.bearers(),
        [
            Some("Bearer secret".to_string()),
            Some("Bearer secret".to_string()),
            None
        ]
    );
}

/// Why: a credential the host cannot present is its misconfiguration,
/// refused before any store is built, never a store that calls without
/// one and is answered UNAUTHENTICATED by the writer.
#[test]
fn a_secret_a_header_cannot_carry_builds_no_store() {
    assert_eq!(
        BearerInterceptor::new("line\nbreak").err(),
        Some(BearerNotText)
    );
}

/// Why: an interceptor's refusal is the call's answer: the store asks the
/// writer nothing and answers the refusal as its own error.
#[tokio::test]
async fn an_interceptors_refusal_reaches_the_writer_never() {
    let writer = Writer::default();
    let refuse = |_: Request<()>| -> Result<Request<()>, Status> {
        Err(Status::unauthenticated("no credential"))
    };
    let store = writer.serve_intercepted(refuse).await;
    assert!(store.list_streams(None).await.is_err());
    assert!(writer.bearers().is_empty());
}
