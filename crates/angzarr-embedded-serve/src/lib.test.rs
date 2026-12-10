//! The kernel served: [`serve`] over a loopback listener, called as a
//! remote caller calls it, through each service's client.

use std::collections::BTreeMap;
use std::time::Duration;

use angzarr_coordinator::{
    AdminOp, Allowlist, Arrival, Credential, Gate, Principal, Reach, ReadOp, Unauthenticated,
};
use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::angzarr_ports::{BoxFuture, EventStore as _, StreamRef, Uuid, Write};
use angzarr_embedded::testing::{MemoryStore, Ready as _, Samples};
use angzarr_embedded::v1::{
    event_page, meta_event, Cover, EditionCreated, EventPage, MetaEvent, Sequence,
};
use angzarr_proto_transport_distributed::v1::edition_admin_service_client::EditionAdminServiceClient;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, EndEditionRequest, ListStreamsRequest, Query, SequenceRange,
    StreamFrom, SubscribeRequest,
};
use tonic::transport::{Channel, Endpoint};

use super::{edge, reads, serve, KernelEditions};

/// A gate giving every caller one allowlist, owning every stream.
struct Allowed(Allowlist);

impl Gate for Allowed {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        _credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let allowlist = self.0.clone();
        Box::pin(async move { Ok(Principal::new((), allowlist)) })
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        true
    }
}

/// `player` stream `root` in `edition` (main for `None`).
fn stream(root: u8, edition: Option<&'static str>) -> StreamRef<'static> {
    StreamRef {
        aggregate: "player",
        root: Uuid::from_bytes([root; 16]),
        edition,
    }
}

fn cover(root: u8) -> Cover {
    Cover {
        aggregate: "player".to_string(),
        root: Some(angzarr_embedded::v1::Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// A store holding one event on main stream 1, and stream 2 forked into
/// `what-if`.
fn store() -> MemoryStore {
    let store = MemoryStore::new();
    let event = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::Event(angzarr_embedded::Any {
            type_url: "type.googleapis.com/test.player.v1.Joined".to_string(),
            value: Vec::new(),
        })),
        meta: None,
    };
    let created = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        meta: None,
    };
    for (at, page) in [
        (stream(1, None), event),
        (stream(2, Some("what-if")), created),
    ] {
        store
            .write(Write::append("player", at, 0, &[page]))
            .ready()
            .expect("written");
    }
    store
}

/// The kernel's `store` served on loopback, `player` at every arrival,
/// its caller given `allowlist`; a channel to it.
async fn served(store: MemoryStore, allowlist: Allowlist) -> (Running, Channel) {
    let sample = std::sync::Mutex::new(Samples::starting_at(1_700_000_000));
    let editions = KernelEditions::new(store.clone(), move || sample.lock().unwrap().next_sample());
    let exposed = BTreeMap::from([("player".to_string(), Reach::Ip)]);
    let served = edge(editions, reads(store, exposed), Allowed(allowlist));
    let listener = Listener::tcp("127.0.0.1:0".parse().expect("an address"));
    let running = serve(Server::builder().listen(listener), served)
        .bind()
        .await
        .expect("bound");
    let addr = match running.bound().endpoints() {
        [BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one TCP endpoint: {other:?}"),
    };
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .expect("a uri")
        .connect()
        .await
        .expect("connects");
    (running, channel)
}

fn everything() -> Allowlist {
    Allowlist::none()
        .read(ReadOp::Events)
        .read(ReadOp::ListStreams)
        .read(ReadOp::Subscribe)
        .admin(AdminOp::EndEdition)
}

/// Why: the crate is the serving path of an embedded kernel: one server
/// answers EndEdition through the kernel (C-1085), GetEvents and
/// ListStreams from its store, and Subscribe from its store, catch-up
/// first, to a caller allowed them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_kernel_is_served_end_edition_reads_and_subscribe() {
    let (_running, channel) = served(store(), everything()).await;

    let mut admin = EditionAdminServiceClient::new(channel.clone());
    let request = EndEditionRequest {
        name: "what-if".to_string(),
    };
    admin.end_edition(request).await.expect("ended");

    let mut queries = EventQueryServiceClient::new(channel.clone());
    let query = Query {
        cover: Some(cover(1)),
        selection: Some(query::Selection::Range(SequenceRange {
            lower: Some(Sequence::at(0)),
            upper: None,
        })),
        correlation_id: None,
    };
    let mut books = queries.get_events(query).await.expect("read").into_inner();
    let book = books.message().await.expect("a book").expect("one");
    assert_eq!(book.pages.len(), 1, "main stream 1's one event");

    let listing = ListStreamsRequest {
        aggregate: Some("player".to_string()),
    };
    let mut covers = queries
        .list_streams(listing)
        .await
        .expect("listed")
        .into_inner();
    let mut listed = Vec::new();
    while let Some(cover) = covers.message().await.expect("a cover") {
        listed.push(cover.root);
    }
    assert!(listed.contains(&cover(1).root), "{listed:?}");

    let mut streams = EventStreamServiceClient::new(channel);
    let subscription = SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(cover(1)),
            from_sequence: Some(Sequence::at(0)),
        })),
    };
    let mut followed = streams
        .subscribe(subscription)
        .await
        .expect("subscribed")
        .into_inner();
    let caught_up = tokio::time::timeout(Duration::from_secs(60), followed.message())
        .await
        .expect("in time")
        .expect("open")
        .expect("a book");
    assert_eq!(caught_up.pages.len(), 1, "caught up from the store");
}
