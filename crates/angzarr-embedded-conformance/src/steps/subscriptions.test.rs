//! subscriptions.feature's stream subscriptions (C-0822 to C-0826), its
//! aggregate subscriptions (C-0953 to C-0955, C-1081, C-1082), its slow
//! subscriber (C-0956), its refusals of a stream or aggregate target
//! (C-0830, C-0831) and its ListStreams (C-0832, C-0957, C-1086), on the
//! kernel's store as an embedded application serves it:
//! angzarr-embedded-serve's edge (its reads, upcast through the
//! application's upcasters, behind angzarr-coordinator-grpc's
//! `EventStreamService` and `EventQueryService`), called in process. The
//! slow subscriber's follow holds one book unsent per subscriber, for 20
//! ms.
//!
//! Every wait is forced, never a sleep hoped long enough: the read half
//! counts the server's reads, so a write is made only once the one before
//! it has been read (each travels as a book of its own), and the gate
//! keeps one token per subscriber's session, so the drop is seen when the
//! slow subscriber's session is let go.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{
    Allowlist, Arrival, Credential, Exposure, Gate, NoCommands, Principal, ReadOp, Served,
    Unauthenticated,
};
use angzarr_coordinator_grpc::{Edge, Follow, Follows, Queries, ServedReads};
use angzarr_embedded::angzarr_ports::{
    BoxFuture, ChangeToken, CommitWait, Follower, ListStreams as _,
};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::testing::{MemoryStore, Ready as _};
use angzarr_embedded::v1::{event_page, Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, OneEdition, StreamCursor, StreamFrom, StreamHead,
    SubscribeRequest,
};
use angzarr_reads::{Query, ReadError};
use tonic::codegen::tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Status};

use angzarr_embedded_serve::{edge, reads};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::edition_admin::Allowed;
use crate::tests::editions::in_edition;
use crate::tests::queries::{app_of, served_to_all};
use crate::tests::world::Coordinator as World;

/// The served stream of one subscription.
type Books = Pin<Box<dyn Stream<Item = Result<EventBook, Status>> + Send>>;

/// How long a forced wait may take before the step fails.
const PATIENCE: Duration = Duration::from_secs(60);

/// The slow subscriber's follow: one book held unsent, for 20 ms; live by
/// the push alone.
const HOLDS_ONE: Follow = Follow {
    poll: Duration::from_secs(3600),
    revalidate_every: NonZeroU32::new(1000).expect("non-zero"),
    revalidate: Duration::from_secs(3600),
    buffer: NonZeroUsize::new(1).expect("non-zero"),
    patience: Duration::from_millis(20),
};

/// A client that reads only when a step asks: its books are held, for as
/// long as a step may take; live by the push alone.
const PATIENT: Follow = Follow {
    poll: Duration::from_secs(3600),
    revalidate_every: NonZeroU32::new(1000).expect("non-zero"),
    revalidate: Duration::from_secs(3600),
    buffer: NonZeroUsize::new(64).expect("non-zero"),
    patience: PATIENCE,
};

/// The bearer the slow subscriber presents; any other is another
/// subscriber's.
const SLOW: &[u8] = b"slow";

/// A gate admitting everyone to subscribe, whose identity for the
/// slow subscriber holds a token: while its count is above one, a session
/// of the slow subscriber is open.
#[derive(Clone, Default)]
struct Sessions {
    slow: Arc<()>,
}

impl Gate for Sessions {
    type Identity = Option<Arc<()>>;

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<Option<Arc<()>>>, Unauthenticated>> {
        let slow = credential.is_some_and(|c| c.secret_matches(SLOW));
        let identity = slow.then(|| Arc::clone(&self.slow));
        Box::pin(async move {
            Ok(Principal::new(
                identity,
                Allowlist::none().read(ReadOp::Subscribe),
            ))
        })
    }

    fn owns(&self, _identity: &Option<Arc<()>>, _cover: &Cover) -> bool {
        true
    }
}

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

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.events.fetch_add(1, Ordering::SeqCst);
        self.reads.events(query)
    }
}

impl Follows for Counted {
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
    }
}

/// The served edge, its subscribers, and the runtime they run on.
pub(crate) struct Subscribed {
    runtime: tokio::runtime::Runtime,
    edge: Edge<NoCommands, Counted, Sessions>,
    sessions: Sessions,
    /// How many hold the slow token with no session open.
    baseline: usize,
    events: Arc<AtomicUsize>,
    slow: Option<Books>,
    /// What the other subscriber is sent, as it reads on, all along.
    other: Option<tokio::sync::mpsc::UnboundedReceiver<u64>>,
    /// The sequences the slow subscriber received, in order.
    received: Vec<u64>,
    /// How its stream ended.
    ended: Option<Status>,
    /// A client's subscription (any but the slow subscriber), and the
    /// books it was sent so far, in order.
    client: Option<Books>,
    delivered: Vec<EventBook>,
    /// The status a client's subscription was refused with.
    refused: Option<Status>,
}

impl std::fmt::Debug for Subscribed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscribed")
            .field("received", &self.received)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

/// A subscription to every stream of `aggregate` in every edition, from
/// `seen`, presenting `bearer`.
fn aggregate_from(
    aggregate: &str,
    seen: Vec<StreamCursor>,
    bearer: &[u8],
) -> Request<SubscribeRequest> {
    aggregate_in(aggregate, None, seen, bearer)
}

/// A subscription to every stream of `aggregate`, from `seen`, presenting
/// `bearer`: in every edition (`one` `None`), or on one edition's timeline.
fn aggregate_in(
    aggregate: &str,
    one: Option<OneEdition>,
    seen: Vec<StreamCursor>,
    bearer: &[u8],
) -> Request<SubscribeRequest> {
    let mut request = Request::new(SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: aggregate.to_string(),
            edition: one,
            seen,
        })),
    });
    let value = format!("Bearer {}", String::from_utf8_lossy(bearer));
    request
        .metadata_mut()
        .insert("authorization", value.parse().expect("ascii"));
    request
}

/// The next `count` sequences `books` delivers, in time.
async fn take(books: &mut Books, count: usize) -> Vec<u64> {
    let mut got = Vec::new();
    while got.len() < count {
        let next = tokio::time::timeout(PATIENCE, books.next()).await;
        let book = next.expect("in time").expect("open").expect("a book");
        got.extend(book.pages.iter().map(EventPage::plain_sequence));
    }
    got
}

impl Subscribed {
    /// The edge over the world's application, serving `aggregate`.
    fn serve(w: &World, aggregate: &str, follow: Follow) -> Subscribed {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        let app = app_of(&runtime, &w.store, w.registry());
        let events = Arc::new(AtomicUsize::new(0));
        let reads = Counted {
            reads: reads(w.store.clone(), served_to_all(&[aggregate]), &app),
            events: Arc::clone(&events),
        };
        let sessions = Sessions::default();
        let spawn = Arc::new(TokioSpawn::new(runtime.handle().clone()));
        let edge = edge(
            NoCommands,
            reads,
            sessions.clone(),
            spawn,
            Arc::new(TokioTime::new()),
        )
        .with_follow(follow);
        let baseline = Arc::strong_count(&sessions.slow);
        Subscribed {
            runtime,
            edge,
            sessions,
            baseline,
            events,
            slow: None,
            other: None,
            received: Vec::new(),
            ended: None,
            client: None,
            delivered: Vec::new(),
            refused: None,
        }
    }

    fn subscribe(&self, request: Request<SubscribeRequest>) -> Books {
        self.try_subscribe(request).expect("subscribed")
    }

    /// `request`'s subscription, or the status it is refused with.
    fn try_subscribe(&self, request: Request<SubscribeRequest>) -> Result<Books, Status> {
        let edge = self.edge.clone();
        let subscribed = self
            .runtime
            .block_on(async move { edge.subscribe(request).await });
        subscribed.map(tonic::Response::into_inner)
    }

    /// Whether the slow subscriber's every session is let go.
    fn let_go(&self) -> bool {
        Arc::strong_count(&self.sessions.slow) <= self.baseline
    }

    /// Wait until the server has read `count` times.
    fn read_by_server(&self, count: usize) {
        self.runtime.block_on(async {
            let read = tokio::time::timeout(PATIENCE, async {
                while self.events.load(Ordering::SeqCst) < count {
                    tokio::task::yield_now().await;
                }
            });
            read.await.expect("the server reads the commit");
        });
    }
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<World>] = &[
    given(
        r#"^a client subscribed to aggregate "([\w-]+)" and received order "([\w-]+)"'s pages (\d+) to (\d+)$"#,
        |w, c| {
            subscribed_and_received(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^the client stopped reading while order "([\w-]+)" committed more events than the server holds unsent for one subscriber$"#,
        |w, c| {
            stopped_reading(w, c.arg(0));
            done()
        },
    ),
    when(r"^the server drops the subscription$", |w, _| {
        server_drops(w);
        done()
    }),
    then(
        r"^the subscription ends RESOURCE_EXHAUSTED with reason (\w+)$",
        |w, c| {
            ends_exhausted(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^no committed event is lost: a new subscription from the client's cursors receives every page after sequence (\d+)$",
        |w, c| {
            resumes_losing_nothing(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^no other subscriber and no writer waited for the slow one$",
        |w, _| {
            nobody_waited(w);
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" is forked (?:from edition "([\w-]+)" )?into edition "([\w-]+)" at sequence (\d+), with (?:one event|events) of its own at (\d+)(?: and (\d+))?$"#,
        |w, c| {
            forked_with_own(
                w,
                c.arg(0),
                c.arg(1),
                c.arg(2),
                c.arg(3),
                c.arg(4),
                c.arg(5),
            );
            done()
        },
    ),
    when(
        r#"^a client subscribes to aggregate "(\w+)" (?:with no cursors(?: and no edition)?|in edition "([\w-]+)" only, with no cursors)$"#,
        |w, c| {
            client_subscribes(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" is then forked into edition "([\w-]+)" at sequence (\d+), and gains one event of its own in "[\w-]+" at (\d+)$"#,
        |w, c| {
            then_forked(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the client receives order "([\w-]+)"'s main pages (\d+) to (\d+), under covers naming the main timeline$"#,
        |w, c| {
            receives_main(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^it receives order "([\w-]+)"'s pages (\d+) and (\d+) of edition "([\w-]+)", under covers naming "[\w-]+"(?:, once each, after they commit)?$"#,
        |w, c| {
            receives_editions(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r"^it receives no main page twice under an edition's cover$",
        |w, _| {
            no_main_page_twice(w);
            done()
        },
    ),
    then(
        r#"^the client receives order "[\w-]+"'s main pages 0 to (\d+), edition "([\w-]+)"'s pages (\d+ and \d+), then edition "([\w-]+)"'s fork event at (\d+) and its own page (\d+), in that order$"#,
        |w, c| {
            receives_through_ancestors(
                w,
                c.arg(0),
                c.arg(1),
                c.arg(2),
                c.arg(3),
                c.arg(4),
                c.arg(5),
            );
            done()
        },
    ),
    then(
        r#"^every book's cover names edition "([\w-]+)"$"#,
        |w, c| {
            every_cover_names(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^it receives no page of edition "([\w-]+)" at or after sequence (\d+)$"#,
        |w, c| {
            receives_no_later_page_of(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^payment "([\w-]+)" has events on the main timeline$"#,
        |w, c| {
            payment_has_events(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^payment "([\w-]+)" has events at sequences 0 and (\d+) on the main timeline$"#,
        |w, c| {
            payment_has_events_to(w, c.arg(0), c.arg(1));
            done()
        },
    ),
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
    when(
        r#"^(?:a|the) client subscribes to order "([\w-]+)"(?: in edition "([\w-]+)")? from_sequence (\d+)$"#,
        |w, c| {
            subscribes_to_stream(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" then commits events at sequences (\d+) and (\d+)$"#,
        |w, c| {
            then_commits_two(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(
        r#"^order "([\w-]+)" then commits (?:an|the) event at sequence (\d+)$"#,
        |w, c| {
            then_commits_one(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" committed events at sequences (\d+) and (\d+) while it was down$"#,
        |w, c| {
            committed_while_down(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" committed the event at sequence (\d+) before the client subscribed$"#,
        |w, c| {
            committed_before_subscribing(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^the client receives the pages at sequences (\d+) to (\d+), then (\d+) and (\d+), in sequence order$",
        |w, c| {
            receives_caught_up_then_live(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^every book it receives has the cover of order "([\w-]+)"$"#,
        |w, c| {
            every_book_has_cover(w, c.arg(0));
            done()
        },
    ),
    then(r"^no page is received twice$", |w, _| {
        no_page_twice(w);
        done()
    }),
    then(
        r"^the client receives the pages at sequences (\d+) and (\d+) first$",
        |w, c| {
            receives_first(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r"^it receives no page (below|at or below) sequence (\d+)$",
        |w, c| {
            receives_none_below(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a client subscribed to order "([\w-]+)" from_sequence (\d+) and received the pages at sequences (\d+) to (\d+)$"#,
        |w, c| {
            subscribed_to_stream_and_received(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(r"^the subscription dropped$", |w, _| {
        subscription_dropped(w);
        done()
    }),
    then(
        r"^the client receives the pages at sequences (\d+), (\d+) and (\d+), in sequence order$",
        |w, c| {
            receives_three(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a client queried the events of order "([\w-]+)" and received sequences (\d+) to (\d+)$"#,
        |w, c| {
            queried_and_received(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the client receives the page at sequence (\d+)$",
        |w, c| {
            receives_the_page(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^it then receives live pages from sequence (\d+) on, with no gap$",
        |w, c| {
            then_live(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" is forked into edition "([\w-]+)"(?: at sequence (\d+))?$"#,
        |w, c| {
            order_forked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" in edition "([\w-]+)" has its own event at sequence (\d+)$"#,
        |w, c| {
            edition_own_event(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r"^the client receives main's pages at sequences (\d+) to (\d+), the fork event at (\d+), then the edition's own event at (\d+)$",
        |w, c| {
            receives_edition_timeline(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the client receives (order "[\w-]+"'s pages? \d.*)$"#,
        |w, c| {
            receives_streams(w, c.arg(0));
            done()
        },
    ),
    then(r"^each stream's pages arrive in sequence order$", |w, _| {
        each_in_sequence_order(w);
        done()
    }),
    then(r#"^no page of (\w+) "([\w-]+)" is received$"#, |w, c| {
        no_page_of(w, c.arg(0), c.arg(1));
        done()
    }),
    when(
        r#"^a client subscribes to aggregate "(\w+)" with the seen cursor order "([\w-]+)" next_sequence (\d+)$"#,
        |w, c| {
            subscribes_with_seen(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^it receives no page of order "([\w-]+)" below sequence (\d+)$"#,
        |w, c| {
            none_of_order_below(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the client receives order "([\w-]+)"'s pages as edition "([\w-]+)" reads them: main's pages (\d+) to (\d+), then the fork event at (\d+), then the edition's own$"#,
        |w, c| {
            receives_as_edition_reads(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(
        r#"^a process manager "(\w+)" has an instance stream at root "([^"]+)"$"#,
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
        r"^it receives exactly one entry for each of: (.+)$",
        |w, c| {
            exactly_one_cover_each(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^each entry's cover names its aggregate, its edition \(unset for main\) and its root$",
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
        r#"^the entry for (order|payment) "([\w-]+)" has next_sequence (\d+)$"#,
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
    when(
        r#"^a client subscribes to (?:order "([\w-]+)"|aggregate "(\w+)") in edition "([\w-]+)"$"#,
        |w, c| {
            subscribes_in_unforked(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^the subscription is refused (\w+)$", |w, c| {
        subscription_refused(w, c.arg(0));
        done()
    }),
];

fn subscribed_and_received(w: &mut World, aggregate: String, order: String, first: u64, last: u64) {
    let cover = w.cover(&aggregate, &order);
    assert_eq!(w.pages(&cover).len() as u64, last + 1, "the background's");
    let mut subscribed = Subscribed::serve(w, &aggregate, HOLDS_ONE);
    let mut slow = subscribed.subscribe(aggregate_from(&aggregate, Vec::new(), SLOW));
    let mut other = subscribed.subscribe(aggregate_from(&aggregate, Vec::new(), b"other"));
    let count = usize::try_from(last - first + 1).expect("small");
    let received = subscribed.runtime.block_on(take(&mut slow, count));
    assert_eq!(received, (first..=last).collect::<Vec<_>>());
    // The other subscriber reads on, all along.
    let (sent, other_got) = tokio::sync::mpsc::unbounded_channel();
    subscribed.runtime.spawn(async move {
        while let Some(Ok(book)) = other.next().await {
            for page in &book.pages {
                let _ = sent.send(page.plain_sequence());
            }
        }
    });
    subscribed.other = Some(other_got);
    subscribed.slow = Some(slow);
    subscribed.received = received;
    w.subscribed = Some(subscribed);
}

/// The buffer holds one book: commits, each read before the next is made
/// (so each tends to travel as a book of its own), are made until the
/// server has let the slow subscriber go: two books are already more than
/// it holds unsent. No count of commits is enough on its own: a slow
/// subscription the scheduler starves reads every commit made meanwhile in
/// one book, which its buffer holds, so the commits go on until it is let
/// go, for at most `PATIENCE`.
fn stopped_reading(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    let start = std::time::Instant::now();
    while start.elapsed() < PATIENCE {
        let subscribed = w.subscribed.as_ref().expect("subscribed");
        let reads = subscribed.events.load(Ordering::SeqCst);
        w.write(&cover, &["OrderNoteAdded"]);
        let subscribed = w.subscribed.as_ref().expect("subscribed");
        subscribed.read_by_server(reads + 1);
        if subscribed.let_go() {
            return;
        }
    }
}

fn server_drops(w: &mut World) {
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    subscribed.runtime.block_on(async {
        let let_go = tokio::time::timeout(PATIENCE, async {
            while !subscribed.let_go() {
                tokio::task::yield_now().await;
            }
        });
        let_go
            .await
            .expect("the slow subscriber's session is let go");
    });
    let mut books = subscribed.slow.take().expect("the slow subscription");
    let ended = subscribed.runtime.block_on(async {
        loop {
            match tokio::time::timeout(PATIENCE, books.next()).await {
                Ok(Some(Ok(book))) => {
                    let pages = book.pages.iter().map(EventPage::plain_sequence);
                    subscribed.received.extend(pages);
                }
                Ok(Some(Err(status))) => break Some(status),
                Ok(None) => break None,
                Err(_) => panic!("not ended in time"),
            }
        }
    });
    subscribed.ended = ended;
}

fn ends_exhausted(w: &mut World, reason: String) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let status = subscribed.ended.as_ref().expect("ended with a status");
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    assert_eq!(Some(from_status(status).key), Some(reason));
}

fn resumes_losing_nothing(w: &mut World, after: u64) {
    let cover = w.order();
    let head = w.pages(&cover).len() as u64;
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let received = &subscribed.received;
    assert_eq!(*received, (0..received.len() as u64).collect::<Vec<_>>());
    let next = received.last().map_or(0, |last| last + 1);
    let cursor = StreamCursor {
        cover: Some(cover),
        next_sequence: Some(Sequence::at(next)),
    };
    let mut resumed = subscribed.subscribe(aggregate_from("order", vec![cursor], SLOW));
    let rest = usize::try_from(head - next).expect("small");
    let got = subscribed.runtime.block_on(take(&mut resumed, rest));
    let mut every: Vec<u64> = received.iter().copied().filter(|&s| s > after).collect();
    every.extend(got);
    assert_eq!(every, (after + 1..head).collect::<Vec<_>>());
}

/// The writer's commits all landed while the slow subscriber read
/// nothing, and the other subscriber was sent every page.
fn nobody_waited(w: &mut World) {
    let cover = w.order();
    let head = w.pages(&cover).len() as u64;
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    let mut other = subscribed.other.take().expect("the other subscriber");
    let got = subscribed.runtime.block_on(async {
        let mut got = Vec::new();
        while (got.len() as u64) < head {
            let next = tokio::time::timeout(PATIENCE, other.recv()).await;
            got.push(next.expect("in time").expect("still sent"));
        }
        got
    });
    assert_eq!(got, (0..head).collect::<Vec<_>>());
}

// ------------------------------------------- an aggregate across editions

/// A fork from `parent` (`None`: main) into `edition` at `at`, then
/// `count` events of the stream's own after it, as ForkStream and the
/// stream's writers leave them.
fn fork_with_own(
    w: &mut World,
    order: &str,
    parent: Option<&str>,
    edition: &str,
    at: u64,
    count: usize,
) {
    let cover = in_edition(&w.cover("order", order), Some(edition));
    w.fork_from(&cover, parent, at).expect("forked");
    w.write(&cover, &vec!["OrderNoteAdded"; count]);
}

fn forked_with_own(
    w: &mut World,
    order: String,
    parent: String,
    edition: String,
    at: u64,
    first: u64,
    second: String,
) {
    assert_eq!(first, at + 1, "its own events follow its fork");
    let count = if second.is_empty() { 1 } else { 2 };
    let parent = (!parent.is_empty()).then_some(parent.as_str());
    fork_with_own(w, &order, parent, &edition, at, count);
}

fn client_subscribes(w: &mut World, aggregate: String, edition: String) {
    let one = (!edition.is_empty()).then_some(OneEdition {
        name: Some(edition),
    });
    let mut subscribed = Subscribed::serve(w, &aggregate, PATIENT);
    let request = aggregate_in(&aggregate, one, Vec::new(), b"client");
    subscribed.client = Some(subscribed.subscribe(request));
    w.subscribed = Some(subscribed);
}

/// The fork and its event commit after the subscription opened: what
/// carries them to the client is the live half.
fn then_forked(w: &mut World, order: String, edition: String, at: u64, own: u64) {
    assert_eq!(own, at + 1, "its own event follows its fork");
    fork_with_own(w, &order, None, &edition, at, 1);
}

/// The pages of `cover`'s stream the client was sent under `cover`, in
/// order.
fn sent_under(subscribed: &Subscribed, cover: &Cover) -> Vec<EventPage> {
    subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref() == Some(cover))
        .flat_map(|book| book.pages.iter().cloned())
        .collect()
}

/// The pages sent under `cover`, once at least `count` have come, in
/// time.
fn sent(w: &mut World, cover: &Cover, count: usize) -> Vec<EventPage> {
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    let mut client = subscribed.client.take().expect("a client's subscription");
    while sent_under(subscribed, cover).len() < count {
        let next = subscribed
            .runtime
            .block_on(async { tokio::time::timeout(PATIENCE, client.next()).await });
        let book = next.expect("in time").expect("open").expect("a book");
        subscribed.delivered.push(book);
    }
    subscribed.client = Some(client);
    sent_under(subscribed, cover)
}

fn sequences(pages: &[EventPage]) -> Vec<u64> {
    pages.iter().map(EventPage::plain_sequence).collect()
}

fn receives_main(w: &mut World, order: String, first: u64, last: u64) {
    let cover = w.cover("order", &order);
    let count = usize::try_from(last - first + 1).expect("small");
    let got = sent(w, &cover, count);
    assert_eq!(sequences(&got), (first..=last).collect::<Vec<_>>());
    assert_eq!(got, w.pages(&cover)[first as usize..=last as usize]);
}

fn receives_editions(w: &mut World, order: String, first: u64, second: u64, edition: String) {
    let cover = in_edition(&w.cover("order", &order), Some(&edition));
    let got = sent(w, &cover, 2);
    assert_eq!(sequences(&got), [first, second], "once each");
    let own = w.pages(&cover);
    assert_eq!(
        got,
        [own[first as usize].clone(), own[second as usize].clone()]
    );
}

fn no_main_page_twice(w: &mut World) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let mut seen = std::collections::BTreeSet::new();
    for book in &subscribed.delivered {
        let cover = book.cover.clone().expect("a cover");
        for page in &book.pages {
            let at = (
                cover.edition.clone(),
                cover.root.clone(),
                page.plain_sequence(),
            );
            assert!(seen.insert(format!("{at:?}")), "sent twice: {at:?}");
        }
    }
    let main: Vec<&EventPage> = subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref().is_some_and(|c| c.edition.is_none()))
        .flat_map(|book| &book.pages)
        .collect();
    let under_editions = subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref().is_some_and(|c| c.edition.is_some()))
        .flat_map(|book| &book.pages);
    for page in under_editions {
        assert!(
            !main.contains(&page),
            "a main page under an edition: {page:?}"
        );
    }
}

/// The stream is the one the background spoke of.
fn receives_through_ancestors(
    w: &mut World,
    last_main: u64,
    parent: String,
    parent_pages: String,
    edition: String,
    fork: u64,
    own: u64,
) {
    let main = w.order();
    let cover = in_edition(&main, Some(&edition));
    let count = usize::try_from(own + 1).expect("small");
    let got = sent(w, &cover, count);
    assert_eq!(sequences(&got), (0..=own).collect::<Vec<_>>(), "in order");
    assert_eq!(got, w.pages(&cover), "the edition's timeline as it reads");
    let at = |n: u64| &got[n as usize];
    let mains = w.pages(&main);
    assert_eq!(&got[..=last_main as usize], &mains[..=last_main as usize]);
    let parents = w.pages(&in_edition(&main, Some(&parent)));
    for n in parent_pages.split(" and ") {
        let n: u64 = n.parse().expect("a sequence");
        assert_eq!(at(n), &parents[n as usize], "the parent's page {n}");
    }
    assert!(
        angzarr_embedded::angzarr_ports::is_fork(at(fork)),
        "its fork"
    );
    assert_ne!(
        parents.get(own as usize),
        Some(at(own)),
        "its own, not its parent's"
    );
}

fn every_cover_names(w: &mut World, edition: String) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    assert!(!subscribed.delivered.is_empty());
    for book in &subscribed.delivered {
        let named = book.cover.as_ref().and_then(|c| c.edition.as_deref());
        assert_eq!(named, Some(edition.as_str()), "{book:?}");
    }
}

fn receives_no_later_page_of(w: &mut World, edition: String, from: u64) {
    let cover = in_edition(&w.order(), Some(&edition));
    let later: Vec<EventPage> = w.pages(&cover).split_off(from as usize);
    assert!(!later.is_empty(), "the edition has pages from {from}");
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    for book in &subscribed.delivered {
        for page in &book.pages {
            assert!(!later.contains(page), "{page:?}");
        }
    }
}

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

fn payment_has_events_to(w: &mut World, payment: String, last: usize) {
    let cover = w.cover("payment", &payment);
    w.write(&cover, &vec!["PaymentNoted"; last + 1]);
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

// ------------------------------------------------- one stream (StreamFrom)

/// `request` presenting `bearer`.
fn presenting(request: SubscribeRequest, bearer: &[u8]) -> Request<SubscribeRequest> {
    let mut request = Request::new(request);
    let value = format!("Bearer {}", String::from_utf8_lossy(bearer));
    request
        .metadata_mut()
        .insert("authorization", value.parse().expect("ascii"));
    request
}

/// A subscription to the stream `cover` names, from `from` (inclusive).
fn stream_from(cover: Cover, from: u64) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover: Some(cover),
            from_sequence: Some(Sequence::at(from)),
        })),
    }
}

/// A subscription to every stream of `aggregate`, in every edition, from
/// the `seen` cursors.
fn aggregate_seen(aggregate: &str, seen: Vec<StreamCursor>) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: aggregate.to_string(),
            edition: None,
            seen,
        })),
    }
}

/// `cover`'s cursor at `next`.
fn cursor(cover: Cover, next: u64) -> StreamCursor {
    StreamCursor {
        cover: Some(cover),
        next_sequence: Some(Sequence::at(next)),
    }
}

/// The world's edge, serving `order`, made at the scenario's first
/// subscription: a client that subscribes again reaches the same server.
fn serving(w: &mut World) -> &mut Subscribed {
    if w.subscribed.is_none() {
        w.subscribed = Some(Subscribed::serve(w, "order", PATIENT));
    }
    w.subscribed.as_mut().expect("served")
}

/// The client's subscription `request` opened on the world's edge, its
/// earlier one let go: what it is sent from now on.
fn open(w: &mut World, request: SubscribeRequest) {
    let subscribed = serving(w);
    subscribed.client = None;
    subscribed.delivered.clear();
    subscribed.client = Some(subscribed.subscribe(presenting(request, b"client")));
}

fn subscribes_to_stream(w: &mut World, order: String, edition: String, from: u64) {
    let edition = (!edition.is_empty()).then_some(edition.as_str());
    let cover = in_edition(&w.cover("order", &order), edition);
    w.speak_of_stream(cover.clone());
    open(w, stream_from(cover, from));
}

/// `count` events committed to `cover`, the first at `first`, its head.
fn commit_at(w: &mut World, cover: &Cover, first: u64, count: usize) {
    assert_eq!(w.pages(cover).len() as u64, first, "at the head");
    w.write(cover, &vec!["OrderNoteAdded"; count]);
}

fn then_commits_two(w: &mut World, order: String, first: u64, second: u64) {
    assert_eq!(second, first + 1, "consecutive");
    let cover = w.cover("order", &order);
    commit_at(w, &cover, first, 2);
}

fn then_commits_one(w: &mut World, order: String, at: u64) {
    let cover = w.cover("order", &order);
    commit_at(w, &cover, at, 1);
}

fn committed_while_down(w: &mut World, order: String, first: u64, second: u64) {
    then_commits_two(w, order, first, second);
}

fn committed_before_subscribing(w: &mut World, order: String, at: u64) {
    then_commits_one(w, order, at);
}

/// The sequences the client was sent under the stream the scenario speaks
/// of, once at least `count` have come, in order.
fn sequences_sent(w: &mut World, count: usize) -> Vec<u64> {
    let cover = w.order();
    sequences(&sent(w, &cover, count))
}

fn receives_caught_up_then_live(w: &mut World, first: u64, last: u64, a: u64, b: u64) {
    let mut expected: Vec<u64> = (first..=last).collect();
    expected.extend([a, b]);
    assert_eq!(sequences_sent(w, expected.len()), expected);
}

fn every_book_has_cover(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    assert!(!subscribed.delivered.is_empty());
    for book in &subscribed.delivered {
        assert_eq!(book.cover.as_ref(), Some(&cover), "{book:?}");
    }
}

/// Every page sent, as its stream and sequence, in order.
fn sent_pages(w: &World) -> Vec<(Cover, u64)> {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    (subscribed.delivered.iter())
        .flat_map(|book| {
            let cover = book.cover.clone().unwrap_or_default();
            (book.pages.iter()).map(move |page| (cover.clone(), page.plain_sequence()))
        })
        .collect()
}

fn no_page_twice(w: &mut World) {
    let pages = sent_pages(w);
    let distinct: BTreeSet<String> = pages.iter().map(|page| format!("{page:?}")).collect();
    assert_eq!(distinct.len(), pages.len(), "{pages:?}");
}

fn receives_first(w: &mut World, first: u64, second: u64) {
    let got = sequences_sent(w, 2);
    assert_eq!(got[..2], [first, second]);
}

fn receives_none_below(w: &mut World, how: String, bound: u64) {
    let lowest = match how.as_str() {
        "below" => bound,
        _ => bound + 1,
    };
    for (cover, at) in sent_pages(w) {
        assert!(at >= lowest, "{cover:?} at {at}");
    }
}

fn subscribed_to_stream_and_received(
    w: &mut World,
    order: String,
    from: u64,
    first: u64,
    last: u64,
) {
    subscribes_to_stream(w, order, String::new(), from);
    let count = usize::try_from(last - first + 1).expect("small");
    assert_eq!(sequences_sent(w, count), (first..=last).collect::<Vec<_>>());
}

fn subscription_dropped(w: &mut World) {
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    subscribed.client = None;
}

fn receives_three(w: &mut World, a: u64, b: u64, c: u64) {
    assert_eq!(sequences_sent(w, 3), [a, b, c]);
}

fn queried_and_received(w: &mut World, order: String, first: u64, last: u64) {
    let cover = w.cover("order", &order);
    let got = crate::tests::queries::query_pages(w, cover);
    let got: Vec<u64> = got.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(got, (first..=last).collect::<Vec<_>>());
}

fn receives_the_page(w: &mut World, at: u64) {
    assert_eq!(sequences_sent(w, 1), [at]);
}

/// Two events committed after the caught-up page, `from` the first: each
/// sent live after it, none missing.
fn then_live(w: &mut World, from: u64) {
    let cover = w.order();
    commit_at(w, &cover, from, 2);
    assert_eq!(sequences_sent(w, 3), [from - 1, from, from + 1]);
}

fn order_forked(w: &mut World, order: String, edition: String, at: String) {
    let main = w.cover("order", &order);
    let cover = in_edition(&main, Some(&edition));
    let at = at.parse().unwrap_or(w.pages(&main).len() as u64);
    w.fork_from(&cover, None, at).expect("forked");
}

fn edition_own_event(w: &mut World, order: String, edition: String, at: u64) {
    let cover = in_edition(&w.cover("order", &order), Some(&edition));
    commit_at(w, &cover, at, 1);
}

/// The edition's timeline as the store reads it: main's pages before the
/// fork, the fork event, then its own.
fn receives_edition_timeline(w: &mut World, first: u64, last: u64, fork: u64, own: u64) {
    let cover = w.order();
    let got = sent(w, &cover, usize::try_from(own + 1).expect("small"));
    assert_eq!(sequences(&got), (first..=own).collect::<Vec<_>>());
    let main = w.pages(&Cover {
        edition: None,
        ..cover.clone()
    });
    assert_eq!(got[..=last as usize], main[..=last as usize], "main's");
    assert!(
        angzarr_embedded::angzarr_ports::is_fork(&got[fork as usize]),
        "the fork"
    );
    assert_eq!(got, w.pages(&cover), "the edition's timeline");
}

// ------------------------------------------- one aggregate (AggregateFrom)

/// Each stream a list words (`order "order-1"'s pages 0 to 4, order
/// "order-2"'s pages 0 and 1, and order "order-3"'s page 0`), by its root's
/// name, with the sequences it names.
fn streams_listed(text: &str) -> Vec<(String, Vec<u64>)> {
    (text.split("order \"").skip(1))
        .map(|item| {
            let (root, rest) = item.split_once('"').expect("a quoted root");
            let words: Vec<&str> = (rest.split([' ', ','])).filter(|w| !w.is_empty()).collect();
            let numbers: Vec<u64> = words.iter().filter_map(|w| w.parse().ok()).collect();
            let sequences = match words.contains(&"to") {
                true => (numbers[0]..=numbers[1]).collect(),
                false => numbers,
            };
            (root.to_string(), sequences)
        })
        .collect()
}

fn receives_streams(w: &mut World, listed: String) {
    for (order, expected) in streams_listed(&listed) {
        let cover = w.cover("order", &order);
        let got = sequences(&sent(w, &cover, expected.len()));
        assert_eq!(got, expected, "order {order:?}");
    }
}

fn each_in_sequence_order(w: &mut World) {
    let mut last: BTreeMap<String, u64> = BTreeMap::new();
    for (cover, at) in sent_pages(w) {
        if let Some(before) = last.insert(format!("{cover:?}"), at) {
            assert!(before < at, "{cover:?}: {before} then {at}");
        }
    }
}

fn no_page_of(w: &mut World, aggregate: String, root: String) {
    let other = w.cover(&aggregate, &root);
    for (cover, at) in sent_pages(w) {
        let same = cover.aggregate == other.aggregate && cover.root == other.root;
        assert!(!same, "{cover:?} at {at}");
    }
}

fn subscribes_with_seen(w: &mut World, aggregate: String, order: String, next: u64) {
    let seen = cursor(w.cover("order", &order), next);
    open(w, aggregate_seen(&aggregate, vec![seen]));
}

fn none_of_order_below(w: &mut World, order: String, bound: u64) {
    let of = w.cover("order", &order);
    for (cover, at) in sent_pages(w) {
        assert!(cover != of || at >= bound, "{cover:?} at {at}");
    }
}

fn receives_as_edition_reads(
    w: &mut World,
    order: String,
    edition: String,
    first: u64,
    last: u64,
    fork: u64,
) {
    let cover = in_edition(&w.cover("order", &order), Some(&edition));
    let timeline = w.pages(&cover);
    let got = sent(w, &cover, timeline.len());
    assert_eq!(got, timeline, "the edition's timeline");
    assert_eq!(
        sequences(&got[..=last as usize]),
        (first..=last).collect::<Vec<_>>()
    );
    assert!(
        angzarr_embedded::angzarr_ports::is_fork(&got[fork as usize]),
        "the fork"
    );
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
            let edition = item
                .split_once("in edition \"")
                .map(|(_, rest)| rest.trim_end_matches('"'));
            in_edition(&w.cover(aggregate, root), edition)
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
    assert_eq!(entry.next_sequence, Some(Sequence::at(head)), "{entry:?}");
}

/// C-1220: the listing read no event: its heads are the store's.
/// No event read: by ListStreams' caller, or by the behind diagnostic
/// (catch_up.feature) when no caller listed.
fn no_event_read(w: &mut World) {
    let Some(listing) = w.listing.as_ref() else {
        return crate::tests::catch_up::read_no_event(w);
    };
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
        assert_ne!(cover.edition.as_deref(), Some(""), "{cover:?}");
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
    let stream = |cover: Cover| stream_from(cover, 0);
    match request {
        "no target set" => SubscribeRequest { target: None },
        "a stream target whose cover names no aggregate" => stream(Cover {
            aggregate: String::new(),
            ..order
        }),
        "a stream target whose root is not 16 bytes" => stream(Cover {
            root: Some(Uuid {
                value: vec![1, 2, 3].into(),
            }),
            ..order
        }),
        "an aggregate target naming no aggregate" => aggregate_seen("", Vec::new()),
        r#"an aggregate target with two cursors for order "order-1""# => {
            aggregate_seen("order", vec![cursor(order.clone(), 0), cursor(order, 0)])
        }
        r#"an aggregate target with a cursor of payment "pay-1""# => {
            aggregate_seen("order", vec![cursor(w.cover("payment", "pay-1"), 0)])
        }
        other => panic!("no request worded {other:?}"),
    }
}

/// The client's `request` refused, or open: what it is sent kept.
fn try_open(w: &mut World, request: SubscribeRequest) {
    let subscribed = serving(w);
    subscribed.delivered.clear();
    match subscribed.try_subscribe(presenting(request, b"client")) {
        Ok(books) => subscribed.client = Some(books),
        Err(status) => subscribed.refused = Some(status),
    }
}

fn subscribes_with(w: &mut World, request: String) {
    let request = malformed(w, &w.resolve(&request));
    try_open(w, request);
}

fn subscribes_in_unforked(w: &mut World, order: String, aggregate: String, edition: String) {
    let request = match aggregate.is_empty() {
        true => stream_from(in_edition(&w.cover("order", &order), Some(&edition)), 0),
        false => SubscribeRequest {
            target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
                aggregate,
                edition: Some(OneEdition {
                    name: Some(edition),
                }),
                seen: Vec::new(),
            })),
        },
    };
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

/// A refused subscription opened no stream to the client and sent it no
/// book (the scenario's "nothing is delivered", which a scenario with a
/// policy reads as its own: `steps/streams.test.rs`).
pub(crate) fn refused_delivered_nothing(w: &World) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    assert!(subscribed.refused.is_some() && subscribed.client.is_none());
    assert!(subscribed.delivered.is_empty());
}
