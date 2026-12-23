//! A stored event of an older shape read over gRPC (GetEvents), through the
//! application's upcaster: asked once for a read, its answer held to what
//! its rules declare.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::{EventStore as _, StreamRef, Uuid, Write};
use angzarr_embedded::testing::{MemoryStore, Ready as _};
use angzarr_embedded::v1::{event_page, EventPage, Sequence};
use angzarr_embedded::{Any, UpcastError, Upcaster};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::{query, Query, SequenceRange};

use crate::served::tests::{app_on, table_registry};
use crate::tests::{everything, served_app_of};

const SEATED_V1: &str = "test.table.v1.SeatedV1";
const SEATED: &str = "test.table.v1.Seated";
const GREETED: &str = "test.table.v1.Greeted";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: vec![7].into(),
    }
}

/// The types of the pages of a stream holding two `SeatedV1` events, read
/// with GetEvents from the table application whose upcaster answers a
/// `SeatedV1`, declared to become `Seated`, with `rule`'s payload.
async fn read_through(
    rule: impl Fn() -> Result<Any, UpcastError> + Send + Sync + 'static,
) -> Result<Vec<String>, tonic::Status> {
    let store = MemoryStore::new();
    let stream = StreamRef {
        aggregate: "table",
        root: Uuid::from_bytes([1; 16]),
        edition: None,
    };
    let stored = [0, 1].map(|sequence| EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(any(SEATED_V1))),
        meta: None,
    });
    let write = Write::append("table", stream, 0, &stored);
    store.write(write).ready().expect("stored");
    let mut registry = table_registry();
    let upcaster = Upcaster::new("table-upcaster", "table");
    registry
        .upcast_with(
            "table",
            upcaster.on_event(SEATED_V1, &[SEATED], move |_| rule()),
        )
        .expect("the upcaster registers");
    let app = app_on(store.clone(), registry).await;
    let (_running, channel) = served_app_of(app, store, everything()).await;
    let query = Query {
        cover: Some(stream.to_cover()),
        selection: Some(query::Selection::Range(SequenceRange {
            lower: Some(Sequence::at(0)),
            upper: None,
        })),
        correlation_id: None,
    };
    let mut queries = EventQueryServiceClient::new(channel);
    let mut books = queries.get_events(query).await?.into_inner();
    let book = books.message().await?.unwrap_or_default();
    let types = book.pages.into_iter().filter_map(|page| match page.body {
        Some(event_page::Body::Event(payload)) => Some(payload.type_url),
        _ => None,
    });
    Ok(types.collect())
}

/// Why: a reader of the wire decodes by the types the component declares.
/// An answer of another type is the upcaster's rule bug, and passed on it
/// would reach the reader as an event the component never records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upcast_to_an_undeclared_type_is_refused_on_a_grpc_read() {
    let refused = read_through(|| Ok(any(GREETED))).await;
    let status = refused.expect_err("refused");
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "angzarr-embedded-upcast-answer-type");
}

/// Why: the upcaster may be another process, asked over a socket: a second
/// question for one read doubles what every read costs, and two places
/// that hold an answer to the contract drift apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_read_asks_and_checks_once() {
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&asked);
    let read = read_through(move || {
        counted.fetch_add(1, Ordering::Relaxed);
        Ok(any(SEATED))
    });
    let types = read.await.expect("read");
    assert_eq!(types, [any(SEATED).type_url, any(SEATED).type_url]);
    assert_eq!(asked.load(Ordering::Relaxed), 2, "each stored event once");
}
