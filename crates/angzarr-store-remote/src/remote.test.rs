//! The reads and the credential, against a scripted writer.

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{EventRead, ListStreams};
use angzarr_proto::v1::{Cover, Sequence};
use angzarr_proto_transport_distributed::v1::SequenceRange;

use super::Bearer;
use crate::writer::{Asked, Writer};

fn cover(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// Why: a bearer's secret must never reach a log: its `Debug` names the type
/// and nothing else.
#[test]
fn a_bearer_never_renders_its_secret() {
    let bearer = Bearer::new("hunter2");
    assert_eq!(format!("{bearer:?}"), "Bearer(..)");
    assert_eq!(bearer.as_str(), "hunter2");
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
    let store = writer.serve(None).await;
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
/// pages in it at the stream's head.
#[tokio::test]
async fn a_read_asks_its_range_and_answers_the_pages_at_the_head() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    let pages = vec![page(0, 1), page(1, 2), page(2, 3)];
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve(None).await;
    let slice = store.read(s, 1, Some(2)).await.unwrap();
    assert_eq!(slice.pages, pages[1..2]);
    assert_eq!(slice.next_sequence, 3);
    assert_eq!(
        writer.asked(),
        [Asked::GetEvents(
            Some(s.to_cover()),
            Some(SequenceRange {
                lower: Some(Sequence::at(1)),
                upper: Some(Sequence::at(2)),
            })
        )]
    );
}

/// Why: a read says when the stream's last event was recorded only when it
/// reached that event: a read that stopped short knows no such time.
#[tokio::test]
async fn a_read_knows_the_last_recording_time_only_when_it_reached_the_end() {
    let writer = Writer::default();
    let s = main_stream("a", 1);
    let pages = vec![page(0, 1), page(1, 2)];
    writer.holds(s.to_cover(), pages.clone());
    let store = writer.serve(None).await;
    let whole = store.read(s, 0, None).await.unwrap();
    let last = pages[1].meta.as_ref().and_then(|meta| meta.recorded_at);
    assert!(last.is_some());
    assert_eq!(whole.last_recorded_at, last);
    let short = store.read(s, 0, Some(1)).await.unwrap();
    assert_eq!(short.last_recorded_at, None);
}

/// Why: the writer's gate identifies the subscriber by its bearer on every
/// call; a store with none presents none.
#[tokio::test]
async fn the_bearer_is_presented_on_every_call() {
    let writer = Writer::default();
    let store = writer.serve(Some(Bearer::new("secret"))).await;
    store.list_streams(None).await.unwrap();
    store.read(main_stream("a", 1), 0, None).await.unwrap();
    let anonymous = writer.serve(None).await;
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
