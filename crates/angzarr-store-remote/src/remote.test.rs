//! The reads and the credential, against a scripted writer.

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{EventRead, ListStreams, StoreError};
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
/// pages in it at the stream's head. The writer's answer ends at its last event
/// (C-2121), so one that fills its range does not say where the stream ends: a
/// handler that took it for the end would stop there. The end is then asked for,
/// as the range past it that holds nothing.
#[tokio::test]
async fn a_read_asks_its_range_and_answers_the_pages_at_the_head() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    let pages = vec![page(0, 1), page(1, 2), page(2, 3)];
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve().await;
    let slice = store.read(s, 1, Some(2)).await.unwrap();
    assert_eq!(slice.pages, pages[1..2]);
    assert_eq!(slice.next_sequence, 3);
    let range = |from, to| {
        let range = SequenceRange {
            lower: Some(Sequence::at(from)),
            upper: Some(Sequence::at(to)),
        };
        Asked::GetEvents(Some(s.to_cover()), Some(range))
    };
    assert_eq!(writer.asked(), [range(1, 2), range(2, 2)]);
}

/// Why: a read that ends before its range does has met the stream's end, and one
/// of nothing is answered it: neither asks the writer twice, a handler's every
/// read past its last event being one of them.
#[tokio::test]
async fn a_read_that_met_the_end_asks_for_it_no_more() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    writer.holds(s.to_cover(), vec![page(0, 1), page(1, 2)]);
    let store = writer.serve().await;
    for (from, to) in [(1, Some(9)), (2, Some(9)), (0, None), (1, Some(1))] {
        let slice = store.read(s, from, to).await.unwrap();
        assert_eq!(slice.next_sequence, 2, "from {from}, to {to:?}");
    }
    assert_eq!(writer.asked().len(), 4);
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
/// it in. The events before it are good, and what is wrong with it no later try mends:
/// answered as if the writer were away, its handler would wait for ever.
#[tokio::test]
async fn an_event_that_the_writer_cannot_give_is_named_and_those_before_it_are_read() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    writer.holds(s.to_cover(), vec![page(0, 1), page(1, 2), page(2, 3)]);
    writer.withholds(1);
    let store = writer.serve().await;
    let read = store.read(s, 0, None).await.unwrap();
    assert_eq!((read.pages, read.next_sequence), (vec![page(0, 1)], 3));
    let refused = store.read(s, 1, None).await.unwrap_err();
    let StoreError::Unreadable {
        stream, sequence, ..
    } = refused
    else {
        panic!("{refused}");
    };
    assert_eq!((*stream, sequence), (s.to_cover(), 1));
    assert_eq!(store.read(s, 2, None).await.unwrap().pages, [page(2, 3)]);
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
