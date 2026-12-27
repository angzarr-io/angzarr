//! subscriptions.feature's refusals of a stream or aggregate target (C-0830,
//! C-0831) and its ListStreams (C-0832, C-0957, C-1086), on the kernel's store
//! as an embedded application serves it: angzarr-embedded-serve's edge (its
//! reads, upcast through the application's upcasters, behind
//! angzarr-coordinator-grpc's `EventStreamService` and `EventQueryService`),
//! called in process. What a subscription is sent is held by those crates' own
//! tests; its scenarios here are tagged (`tags.test.rs`).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_coordinator::{Allowlist, Exposure, NoCommands, ReadOp, Served};
use angzarr_coordinator_grpc::{Queries, ServedReads};
use angzarr_embedded::angzarr_ports::{BoxFuture, ListStreams as _};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::testing::{MemoryStore, Ready as _};
use angzarr_embedded::v1::{event_page, Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, StreamFrom, StreamHead, SubscribeRequest,
};
use angzarr_reads::{Query, ReadError};
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::{Request, Status};

use angzarr_embedded_serve::{edge, reads};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::queries::Allowed;
use crate::tests::queries::{app_of, served_to_all};
use crate::tests::world::Coordinator as World;

/// The served reads of the kernel's store, counting the server's reads.
struct Counted {
    reads: ServedReads<MemoryStore>,
    events: Arc<AtomicUsize>,
}

impl Served for Counted {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl Queries for Counted {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.reads.streams(aggregate)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move {
            let read = self.reads.events(query).await;
            self.events.fetch_add(1, Ordering::SeqCst);
            read
        })
    }
}

/// A client's subscription the scenario expects refused.
#[derive(Debug)]
pub(crate) struct Subscribed {
    /// The status it was refused with; `None`, it was opened.
    refused: Option<Status>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<World>] = &[
    // C-2120
    given(
        r#"^a client subscribed to order "([\w-]+)" at one process, and a second process that shares its store, SQLite$"#,
        |w, c| {
            w.speak_of(c.text(0));
            // The App knows its registry from its start.
            w.business("order").sent("RecordOrderNoted");
            let subscription = w.subscribes(subscribe_request::Target::Stream(StreamFrom {
                cover: Some(w.order()),
            }));
            w.apps.subscription = Some(subscription);
            done()
        },
    ),
    when(
        r#"^the second process commits the event at sequence (\d+) to order "([\w-]+)", and then the first the event at sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(1));
                // Over connections of its own, so the App hears nothing of it.
                w.write(&order, &["ItemAdded"]);
                w.record(&order, "OrderNoted", None).await;
                let held = w.pages(&order).into_iter().rev().take(2);
                let held: Vec<u64> = held.map(|page| page.plain_sequence()).collect();
                assert_eq!(held, [c.arg::<u64>(2), c.arg::<u64>(0)]);
            })
        },
    ),
    then(
        r"^the client receives the page at sequence (\d+) and no other$",
        |w, c| {
            let subscription = w.apps.subscription.take().expect("subscribed");
            assert_eq!(subscription.sent(w, c.arg(0)), [c.arg::<u64>(0)]);
            done()
        },
    ),
    then(
        r#"^a query of order "([\w-]+)" answers both events$"#,
        |w, c| {
            let order = w.cover("order", c.text(0));
            let runs = w.started();
            let read = runs.block_on("the read", runs.app.events(&order));
            let read = read.expect("read").into_iter().rev().take(2);
            let read: Vec<u64> = read.map(|page| page.plain_sequence()).collect();
            assert_eq!(read, [6, 5]);
            done()
        },
    ),
    // C-1220
    given(
        r#"^order "([\w-]+)" has events at sequences 0 and 1, and was then ended$"#,
        |w, c| {
            Box::pin(async move {
                let order = w.cover("order", c.text(0));
                w.write(&order, &["Happened", "Happened"]);
                crate::tests::ended_streams::ends(w, &order).await;
            })
        },
    ),
    given(r#"^order "([\w-]+)" was deleted$"#, |w, c| {
        Box::pin(async move {
            let order = w.cover("order", c.text(0));
            w.write(&order, &["Happened"]);
            crate::tests::deletes::deletes(w, &order).await;
        })
    }),
    then(r#"^there is no entry for order "([\w-]+)"$"#, |w, c| {
        let order = w.cover("order", c.text(0));
        assert!(!listed_covers(w).contains(&order));
        done()
    }),
    given(r#"^payment "([\w-]+)" has events$"#, |w, c| {
        payment_has_events(w, c.arg(0));
        done()
    }),
    given(r"^the caller is not allowed to list streams$", |w, _| {
        not_allowed_to_list(w);
        done()
    }),
    when(r"^the caller calls ListStreams$", |w, _| {
        calls_list_streams(w);
        done()
    }),
    then(r"^the call is refused (\w+)$", |w, c| {
        call_refused(w, c.arg(0));
        done()
    }),
    then(r"^no stream is answered$", |w, _| {
        no_cover_answered(w);
        done()
    }),
    given(
        r#"^aggregate "([\w-]+)" has a stream at root "([^"]+)"$"#,
        |w, c| {
            instance_stream(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^a client calls ListStreams(?: for aggregate "(\w+)")?$"#,
        |w, c| {
            client_lists(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^it receives exactly one entry(?: for each of:|, for) (.+)$",
        |w, c| {
            exactly_one_cover_each(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^each entry's cover names its aggregate and its root$",
        |w, _| {
            each_cover_named(w);
            done()
        },
    ),
    then(r#"^it receives no stream of aggregate "(\w+)"$"#, |w, c| {
        no_cover_of(w, c.arg(0));
        done()
    }),
    then(
        r#"^the entry for (order|payment) "([\w-]+)" has last sequence (\d+)(?:, that of its end)?$"#,
        |w, c| {
            entry_has_head(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^no event was read to answer it$", |w, _| {
        no_event_read(w);
        done()
    }),
    when(r"^a client subscribes with (.+)$", |w, c| {
        subscribes_with(w, c.arg(0));
        done()
    }),
    then(r"^the subscription is refused (\w+)$", |w, c| {
        subscription_refused(w, c.arg(0));
        done()
    }),
];

// ------------------------------------------------- ListStreams, denied

/// A caller of ListStreams on the kernel's store served through the edge:
/// whether it may list, and what it was answered.
#[derive(Debug)]
pub(crate) struct Listing {
    allowlist: Allowlist,
    answered: Option<Result<Vec<StreamHead>, Status>>,
    /// The events the edge read to answer it.
    read: Arc<AtomicUsize>,
}

fn payment_has_events(w: &mut World, payment: String) {
    let cover = w.cover("payment", &payment);
    w.write(&cover, &["PaymentNoted", "PaymentNoted"]);
}

fn not_allowed_to_list(w: &mut World) {
    w.listing = Some(Listing {
        allowlist: Allowlist::none(),
        answered: None,
        read: Arc::default(),
    });
}

fn calls_list_streams(w: &mut World) {
    list_streams(w, None);
}

/// ListStreams, of `aggregate`'s streams or every stream, called by the
/// caller the scenario gave, every aggregate the store holds served: what
/// it is answered, kept.
fn list_streams(w: &mut World, aggregate: Option<String>) {
    use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
    use angzarr_proto_transport_distributed::v1::ListStreamsRequest;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let app = app_of(&runtime, &w.store, w.registry());
    let held = (w.store.list_streams(None).ready()).expect("the in-memory store lists");
    let aggregates: BTreeSet<&str> = (held.iter())
        .map(|(cover, _)| cover.aggregate.as_str())
        .collect();
    let aggregates: Vec<&str> = aggregates.into_iter().collect();
    let listing = w.listing.as_mut().expect("a caller");
    let reads = Counted {
        reads: reads(w.store.clone(), served_to_all(&aggregates), &app),
        events: Arc::clone(&listing.read),
    };
    let gate = Allowed(listing.allowlist.clone());
    let edge = edge(
        NoCommands,
        reads,
        gate,
        Arc::new(TokioSpawn::new(runtime.handle().clone())),
        Arc::new(TokioTime::new()),
    );
    let request = Request::new(ListStreamsRequest { aggregate });
    listing.answered = Some(runtime.block_on(async {
        let heads = edge.list_streams(request).await?.into_inner();
        heads.collect::<Result<Vec<StreamHead>, Status>>().await
    }));
}

fn call_refused(w: &mut World, grpc: String) {
    let listing = w.listing.as_ref().expect("a caller");
    let status = match listing.answered.as_ref().expect("answered") {
        Err(status) => status,
        Ok(covers) => panic!("answered {covers:?}"),
    };
    let code = crate::tests::answer::status(&grpc);
    assert_eq!(
        Code::try_from(status.code() as i32).ok(),
        Some(code),
        "{status:?}"
    );
}

/// The store holds streams the caller would otherwise be listed: the
/// refusal is no empty list standing for "none".
fn no_cover_answered(w: &mut World) {
    assert!(!w.pages(&w.cover("payment", "pay-1")).is_empty());
    let listing = w.listing.as_ref().expect("a caller");
    assert!(
        listing.answered.as_ref().is_some_and(Result::is_err),
        "{:?}",
        listing.answered
    );
}

// ------------------------------------------------------- subscriptions

/// A subscription to the stream `cover` names.
fn stream_from(cover: Cover) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(cover),
        })),
    }
}

/// A subscription to every stream of `aggregate`.
fn aggregate_from(aggregate: &str) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: aggregate.to_string(),
        })),
    }
}

// ------------------------------------------------- ListStreams, answered

fn instance_stream(w: &mut World, manager: String, root: String) {
    let cover = w.cover(&manager.to_lowercase(), &root);
    let started = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::Event(angzarr_embedded::Any {
            type_url: format!("/{}.v1.Started", manager.to_lowercase()),
            value: Default::default(),
        })),
        meta: None,
        serialization: None,
    };
    w.append_pages(&cover, &[started]);
}

fn client_lists(w: &mut World, aggregate: String) {
    let aggregate = (!aggregate.is_empty()).then_some(aggregate);
    w.listing = Some(Listing {
        allowlist: Allowlist::none().read(ReadOp::ListStreams),
        answered: None,
        read: Arc::default(),
    });
    list_streams(w, aggregate);
}

/// The covers a list words (`order "order-1" on the main timeline, ...
/// and "fulfillment" "<uuid>" on the main timeline`).
fn covers_listed(w: &World, text: &str) -> Vec<Cover> {
    text.replace(", and ", ", ")
        .replace(" and ", ", ")
        .split(", ")
        .map(|item| {
            let quoted: Vec<&str> = item.split('"').collect();
            // `order "order-1" ...` splits as ["order ", "order-1", " ..."];
            // `"fulfillment" "<uuid>" ...` as ["", "fulfillment", " ", "<uuid>", " ..."].
            let (aggregate, root) = match quoted[0].trim() {
                "" => (quoted[1], quoted[3]),
                named => (named, quoted[1]),
            };
            w.cover(aggregate, root)
        })
        .collect()
}

/// The covers the last ListStreams answered, each by its text, in order.
fn listed_covers(w: &World) -> Vec<Cover> {
    match w
        .listing
        .as_ref()
        .and_then(|l| l.answered.as_ref())
        .expect("answered")
    {
        Ok(heads) => (heads.iter())
            .map(|head| head.cover.clone().expect("each entry names its stream"))
            .collect(),
        Err(status) => panic!("refused: {status:?}"),
    }
}

/// C-1220: the entry for `aggregate` `root` carries its head.
fn entry_has_head(w: &mut World, aggregate: String, root: String, head: u64) {
    let cover = w.cover(&aggregate, &root);
    let listing = w.listing.as_ref().expect("a caller");
    let Some(Ok(heads)) = listing.answered.as_ref() else {
        panic!("answered: {:?}", listing.answered);
    };
    let entry = (heads.iter())
        .find(|entry| entry.cover.as_ref() == Some(&cover))
        .expect("the stream listed");
    assert_eq!(entry.last_sequence, Some(Sequence::at(head)), "{entry:?}");
}

/// C-1220: the listing read no event: its heads are the store's.
fn no_event_read(w: &mut World) {
    let listing = w.listing.as_ref().expect("a caller");
    assert!(listing.answered.as_ref().is_some_and(Result::is_ok));
    assert_eq!(listing.read.load(Ordering::SeqCst), 0, "no event read");
}

fn exactly_one_cover_each(w: &mut World, listed: String) {
    let key = |covers: Vec<Cover>| {
        let mut keys: Vec<String> = covers.iter().map(|c| format!("{c:?}")).collect();
        keys.sort();
        keys
    };
    assert_eq!(key(listed_covers(w)), key(covers_listed(w, &listed)));
}

fn each_cover_named(w: &mut World) {
    for cover in listed_covers(w) {
        assert!(!cover.aggregate.is_empty(), "{cover:?}");
        assert_eq!(
            cover.root.as_ref().map(|r| r.value.len()),
            Some(16),
            "{cover:?}"
        );
        assert_eq!(cover.edition, None, "{cover:?}");
    }
}

fn no_cover_of(w: &mut World, aggregate: String) {
    assert!(listed_covers(w).iter().all(|c| c.aggregate != aggregate));
}

// ------------------------------------------------------------- refusals

/// The malformed subscription a row words (C-0830): a stream's or an
/// aggregate's.
fn malformed(w: &World, request: &str) -> SubscribeRequest {
    let order = w.cover("order", "order-1");
    match request {
        "no target set" => SubscribeRequest { target: None },
        "a stream target whose cover names no aggregate" => stream_from(Cover {
            aggregate: String::new(),
            ..order
        }),
        "a stream target whose root is not 16 bytes" => stream_from(Cover {
            root: Some(Uuid {
                value: vec![1, 2, 3].into(),
            }),
            ..order
        }),
        "an aggregate target naming no aggregate" => aggregate_from(""),
        other => panic!("no request worded {other:?}"),
    }
}

/// `request` made of the kernel's store served through the edge, `order`
/// exposed, by a caller allowed to subscribe: whether it is refused.
fn try_open(w: &mut World, request: SubscribeRequest) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let app = app_of(&runtime, &w.store, w.registry());
    let edge = edge(
        NoCommands,
        reads(w.store.clone(), served_to_all(&["order"]), &app),
        Allowed(Allowlist::none().read(ReadOp::Subscribe)),
        Arc::new(TokioSpawn::new(runtime.handle().clone())),
        Arc::new(TokioTime::new()),
    );
    let answered = runtime.block_on(edge.subscribe(Request::new(request)));
    w.subscribed = Some(Subscribed {
        refused: answered.err(),
    });
}

/// What a subscription to the stream `cover` is refused with.
pub(crate) fn refused_stream(w: &mut World, cover: Cover) -> Answered {
    try_open(w, stream_from(cover));
    let subscribed = w.subscribed.take().expect("subscribed");
    Answered::of_status(&subscribed.refused.expect("the subscription is refused"))
}

fn subscribes_with(w: &mut World, request: String) {
    let request = malformed(w, &w.resolve(&request));
    try_open(w, request);
}

fn subscription_refused(w: &mut World, grpc: String) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let status = subscribed.refused.as_ref().expect("refused");
    let code = crate::tests::answer::status(&grpc);
    assert_eq!(
        Code::try_from(status.code() as i32).ok(),
        Some(code),
        "{status:?}"
    );
}

/// A refused subscription opened no stream to the client, so sent it no
/// book (the scenario's "nothing is delivered", which a scenario with a
/// policy reads as its own: `steps/streams.test.rs`).
pub(crate) fn refused_delivered_nothing(w: &World) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    assert!(subscribed.refused.is_some());
}
