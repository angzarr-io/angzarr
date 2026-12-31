//! A stored event of an older shape read over gRPC (GetEvents), through the
//! application's upcaster: asked once for a read, its answer held to what
//! its rules declare.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{EventStore as _, StreamRef, Uuid, Write};
use angzarr_embedded::angzarr_router::cpb::{
    upcast_request, UpcastCall, UpcastResponse, UpcasterService,
};
use angzarr_embedded::angzarr_router::{error::CodedError, Deadline};
use angzarr_embedded::testing::{MemoryStore, Ready as _};
use angzarr_embedded::v1::{
    component_descriptor::Kind, event_page, ComponentDescriptor, EventPage, Sequence,
    UpcasterDescriptor,
};
use angzarr_embedded::{Any, BoxFuture, Registry, UpcastError, Upcaster};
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

/// The page at `sequence` of an event of `type_name`.
fn page(sequence: u64, type_name: &str) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(any(type_name))),
        meta: None,
        serialization: None,
    }
}

/// The pages of a stream that holds `stored`, read with GetEvents from the application of
/// `registry`.
async fn read_from(
    registry: Registry,
    stored: &[EventPage],
) -> Result<Vec<EventPage>, tonic::Status> {
    let store = MemoryStore::new();
    let stream = StreamRef {
        aggregate: "table",
        root: Uuid::from_bytes([1; 16]),
        edition: None,
    };
    let write = Write::append("table", stream, 0, stored);
    store.write(write).ready().expect("stored");
    let app = app_on(store.clone(), registry).await;
    let (_running, channel) = served_app_of(app, store, everything()).await;
    let query = Query {
        cover: Some(stream.to_cover()),
        selection: Some(query::Selection::Range(SequenceRange {
            lower: Some(Sequence::at(0)),
            upper: None,
        })),
    };
    let mut queries = EventQueryServiceClient::new(channel);
    let mut books = queries.get_events(query).await?.into_inner();
    Ok(books.message().await?.unwrap_or_default().pages)
}

/// The upcaster that answers a `SeatedV1`, declared to become `Seated`, with `rule`'s
/// payload.
fn upcaster(rule: impl Fn() -> Result<Any, UpcastError> + Send + Sync + 'static) -> Upcaster {
    Upcaster::new("table-upcaster", "table").on_event(SEATED_V1, SEATED, move |_| rule())
}

/// The types of the pages of a stream holding two `SeatedV1` events, read
/// with GetEvents from the table application with `rule`'s [`upcaster`].
async fn read_through(
    rule: impl Fn() -> Result<Any, UpcastError> + Send + Sync + 'static,
) -> Result<Vec<String>, tonic::Status> {
    let mut registry = table_registry();
    let registered = registry.upcast_with("table", upcaster(rule));
    registered.expect("the upcaster registers");
    let stored = [0, 1].map(|sequence| page(sequence, SEATED_V1));
    let pages = read_from(registry, &stored).await?;
    let types = pages.into_iter().filter_map(|page| match page.body {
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

/// The table's upcaster as another process has it, which keeps the pages of each call.
struct Beside {
    upcaster: Upcaster,
    calls: Arc<Mutex<Vec<Vec<EventPage>>>>,
}

impl UpcasterService for Beside {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        let sent = call.payloads.iter().filter_map(|sent| match &sent.input {
            Some(upcast_request::Input::Event(page)) => Some(page.clone()),
            _ => None,
        });
        self.calls.lock().unwrap().push(sent.collect());
        self.upcaster.upcast(call, deadline)
    }
}

/// Why (C-1115, C-1116): of all that is read, hardly an event is old, so a read of those
/// of today makes no call, one of a mixed history sends the old event alone, and the
/// payload of every other one arrives as it is stored: no message of any type is written
/// so, and whoever decoded it on the way would have failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_grpc_read_sends_the_upcaster_the_old_events_alone() {
    let today = [page(0, SEATED), page(1, GREETED)];
    let mixed = [page(0, SEATED), page(1, SEATED_V1), page(2, GREETED)];
    let present = [page(0, SEATED), page(1, SEATED), page(2, GREETED)];

    let asked = Arc::new(AtomicUsize::new(0));
    let in_the_program = || {
        let counted = Arc::clone(&asked);
        let upcaster = upcaster(move || {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(any(SEATED))
        });
        let mut registry = table_registry();
        registry.upcast_with("table", upcaster).expect("registers");
        registry
    };
    let read = read_from(in_the_program(), &today).await;
    assert_eq!(read.expect("read"), today);
    assert_eq!(asked.load(Ordering::Relaxed), 0);
    let read = read_from(in_the_program(), &mixed).await;
    assert_eq!(read.expect("read"), present);
    assert_eq!(asked.load(Ordering::Relaxed), 1);

    let calls = Arc::new(Mutex::new(Vec::new()));
    let beside = || {
        let upcaster = upcaster(|| Ok(any(SEATED)));
        let described = ComponentDescriptor {
            name: "table".to_string(),
            program_version: "v1".to_string(),
            kind: Some(Kind::Upcaster(UpcasterDescriptor {
                component: "table".to_string(),
                rules: upcaster.rules(),
            })),
        };
        let calls = Arc::clone(&calls);
        let mut registry = table_registry();
        let description = registry
            .upcast_sidecar("table", "table-upcaster", Beside { upcaster, calls })
            .expect("registers");
        description.replace(described).expect("sound");
        registry
    };
    let read = read_from(beside(), &today).await;
    assert_eq!(read.expect("read"), today);
    assert_eq!(*calls.lock().unwrap(), [[]; 0]);
    let read = read_from(beside(), &mixed).await;
    assert_eq!(read.expect("read"), present);
    assert_eq!(*calls.lock().unwrap(), [[page(1, SEATED_V1)]]);
}
