//! catch_up.feature: a catch-up projector joins without gap or duplicate.
//! angzarr-embedded's catch-up projector (`CatchUp`) has one path for both
//! halves: it reads its sources from the store past its positions, and is
//! stepped again for what commits after (`CatchUp::follow` steps it on each
//! commit), so the events it is handed live are read as its catch-up's
//! are, from its positions, marked only after it answers. A live event a
//! broker delivers again is the bus's: a projector served on the kernel's
//! bus (`angzarr_embedded::Bus`) over a transport that redelivers it.
//!
//! An event that arrives (decision 14.166) is one the kernel commits, with
//! the scenario's projector registered to run inline: the chain reads the
//! written stream from the projector's position before it hands the new
//! event. A start is the kernel's ([`Coordinator::resume`]), over a store
//! that counts what it is asked ([`Counted`]); once the scenario's
//! receivers were served on the bus before a crash, the start also reads
//! the change feed from each one's restart cursor ([`restart_read`]: the
//! receivers fed by the bus and driven until quiet, decision 14.171), as a
//! sync runtime's start does. The operator's diagnostic
//! and catch-up are the kernel's in-process calls
//! (`Kernel::behind_streams`, `Kernel::catch_up`), as a host makes them.

use std::future::{poll_fn, Future as _};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{
    Body, Bus, Credit, Delivery, Feed, Following, Opening, OrderingKey, PullTransport, Pumped,
    Report, Scope, Settle, Subscription,
};
use angzarr_embedded::angzarr_router::router::DynProjectorHandler;
use std::sync::atomic::{AtomicU64, Ordering};

use angzarr_embedded::angzarr_ports::{
    ChangeCursor, ChangeToken, Changed, Changes, DynLetterReads, DynOutbox, DynRuntimeStore,
    EventStore, FeedCursors, Head, ListStreams, Outbox, OutboxEntry, Position, PositionKey,
    PositionStore, Processed, ReactorState, ReadStore, ReadUnit, Slice, SnapshotStore, Uuid, Watch,
    Write, WriteLockHook, Written,
};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::Sequence;
use angzarr_embedded::v1::{Cover, EventBook, EventPage, Snapshot};
use angzarr_embedded::{CatchUpError, Host, StoreError, StreamRef};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope as CatchUp;
use angzarr_proto_transport_distributed::v1::{
    BehindStream, CatchUpBehind, CatchUpOutcome, StreamCatchUp,
};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::processed::catches_up;
use crate::tests::world::Coordinator;

/// Every book the projector `name` was handed, in order.
fn books(w: &Coordinator, name: &str) -> Vec<EventBook> {
    let projected = w.projectors.get(name).expect("the projector");
    projected.books.lock().unwrap().clone()
}

/// `name`, caught up, then `events` more committed to order `order`, then
/// stepped again, as its follow steps it on that commit.
async fn caught_up_then_live(w: &mut Coordinator, name: &str, order: &str, events: usize) {
    w.begin();
    catches_up(w, name.to_string()).await;
    let cover = w.cover("order", order);
    w.write(&cover, &vec!["Happened"; events]);
    catches_up(w, name.to_string()).await;
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // The restart cursor (decision 14.166 as amended, 14.171).
    given(
        r#"^the coordinator crashed after the event at sequence (\d+) of order "([\w-]+)" was committed and before "\w+" was handed it$"#,
        |w, c| {
            let (sequence, order) = (c.arg(0), c.arg(1));
            Box::pin(async move { crashed_after_commit(w, sequence, order).await })
        },
    ),
    given(
        r#"^order "([\w-]+)" had events at sequences 0 and 1 committed while "\w+" was served, and the coordinator crashed before it was handed them$"#,
        |w, c| {
            let order = c.arg(0);
            Box::pin(async move { committed_while_served(w, order, 2).await })
        },
    ),
    given(
        r#"^"(\w+)"'s place in the change feed is older than the store keeps$"#,
        |w, c| {
            let name = c.arg(0);
            Box::pin(async move { place_older_than_kept(w, name).await })
        },
    ),
    then(
        r#"^"(\w+)" is handed the event at sequence (\d+) of order "([\w-]+)", with no later event of it committed$"#,
        |w, c| {
            handed_only_at(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) and (\d+) of order "([\w-]+)", in sequence order$"#,
        |w, c| {
            let cover = stream(w, "order", c.text(3));
            handed_in_order(w, c.arg(0), (c.arg(1), c.arg(2)), cover);
            done()
        },
    ),
    then(
        r"^its start lists no stream and reads only the changes committed since its place in the change feed$",
        |w, _| {
            // The one order the scenario committed while served.
            let order = w
                .caught
                .served_order
                .clone()
                .expect("an order committed while served");
            start_read_only_changes(w, &order);
            done()
        },
    ),
    then(
        r#"^the start reports that it cannot tell what changed for "(\w+)" while it was down$"#,
        |w, c| {
            reports_overflow(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the coordinator starts "(\w+)" while order "([\w-]+)" commits the events at sequences (\d+) and (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                starts_while_committing(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3)).await
            })
        },
    ),
    given(r#"^"(\w+)" has processed nothing$"#, |w, c| {
        processed_nothing(w, c.arg(0));
        done()
    }),
    when(
        r"^the coordinator delivers the stored events at sequences 0 to (\d+) and then a live event at sequence (\d+)$",
        |w, c| Box::pin(async move { stored_then_live(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) to (\d+) of order "([\w-]+)", each exactly once, in sequence order$"#,
        |w, c| {
            handed_once_each(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^it is handed no event below sequence (\d+)$", |w, c| {
        none_below(w, c.arg(0));
        done()
    }),
    then(
        r#"^every delivery "(\w+)" receives is a book of one stream's events, with the same fields filled, whichever path it came by$"#,
        |w, c| {
            same_shape(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the bus delivers the event at sequence (\d+) of order "([\w-]+)" again$"#,
        |w, c| Box::pin(async move { delivers_again(w, c.arg(0), c.arg(1)).await }),
    ),
    then(r#"^"(\w+)" is not handed it$"#, |w, c| {
        not_handed_it(w, c.arg(0));
        done()
    }),
    // On demand (decision 14.166).
    when(
        r#"^the event at sequence (\d+) of (order|payment) "([\w-]+)" arrives for "(\w+)"$"#,
        |w, c| {
            let (sequence, aggregate, root, name) = (c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            Box::pin(async move { arrives_for(w, sequence, (aggregate, root), name).await })
        },
    ),
    when(
        r#"^an event appended to order "([\w-]+)" after the purge arrives for "\w+"$"#,
        |w, c| {
            let order: String = c.arg(0);
            let next = w.pages(&stream(w, "order", &order)).len() as u64;
            Box::pin(async move { arrives(w, next, "order".to_string(), order).await })
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 and 1$"#,
        |w, c| {
            let cover = stream(w, "order", &c.arg::<String>(0));
            w.write(&cover, &["Happened", "Happened"]);
            done()
        },
    ),
    given(
        r#"^a process manager "(\w+)" handling events of aggregates "([\w-]+)" and "([\w-]+)", with no position recorded$"#,
        |w, c| {
            manager_without_position(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) to (\d+) of (order|payment) "([\w-]+)", in sequence order$"#,
        |w, c| {
            let cover = stream(w, c.text(3), c.text(4));
            handed_in_order(w, c.arg(0), (c.arg(1), c.arg(2)), cover);
            done()
        },
    ),
    then(
        r#"^its start lists no stream and reads no event$"#,
        |w, _| {
            start_read_nothing(w);
            done()
        },
    ),
    then(r#"^"(\w+)" is handed nothing$"#, |w, c| {
        handed_nothing_at_all(w, c.arg(0));
        done()
    }),
    given(
        r#"^order "([\w-]+)"'s events were all committed before "(\w+)" was first served$"#,
        |w, c| {
            committed_before_served(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^the coordinator has restarted, and no event of order "([\w-]+)" has arrived since$"#,
        |w, c| Box::pin(async move { has_restarted(w, c.arg(0)).await }),
    ),
    when(
        r#"^the operator asks which streams "(\w+)" is behind on(?: in aggregate "([\w-]+)")?$"#,
        |w, c| Box::pin(async move { asks_behind(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^the answer holds order "([\w-]+)" (?:at position (\d+)|with no position), head (\d+), (\d+) events behind$"#,
        |w, c| {
            behind_at(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r#"^"(\w+)" has been handed nothing of it$"#, |w, _| {
        handed_nothing_of_it(w);
        done()
    }),
    given(
        r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+), order "([\w-]+)" to next_sequence (\d+), and nothing of order "([\w-]+)"$"#,
        |w, c| {
            let (first, second) = ((c.arg(1), c.arg(2)), (c.arg(3), c.arg(4)));
            processed_three(w, c.arg(0), first, second, c.arg(5));
            done()
        },
    ),
    given(
        r#"^"(\w+)" has processed order "([\w-]+)" to next_sequence (\d+) and nothing of order "([\w-]+)"$"#,
        |w, c| {
            processed_two(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^the answer holds nothing of order "([\w-]+)"$"#,
        |w, c| {
            behind_nothing_of(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^the operator asks for "(\w+)" to be caught up on order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { asks_stream(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^the operator asks for (?:"(\w+)"|the aggregate "([\w-]+)") to be caught up on every stream it is behind on$"#,
        |w, c| {
            let name = format!("{}{}", c.text(0), c.text(1));
            Box::pin(async move { asks_behind_all(w, name).await })
        },
    ),
    when(
        r#"^the operator asks for "(\w+)" to be caught up on an order stream whose root is not 16 bytes$"#,
        |w, c| Box::pin(async move { asks_short_root(w, c.arg(0)).await }),
    ),
    when(
        r#"^the operator asks for "(\w+)" to be caught up on order "([\w-]+)" while the events at sequences (\d+) and (\d+) of it arrive for "\w+"$"#,
        |w, c| {
            let (name, order, at) = (c.arg(0), c.arg(1), (c.arg(2), c.arg(3)));
            Box::pin(async move { asks_while_arriving(w, name, order, at).await })
        },
    ),
    then(r#"^it is handed nothing of order "([\w-]+)"$"#, |w, c| {
        let names: Vec<String> = w.projectors.keys().cloned().collect();
        for name in names {
            handed_nothing_of(w, name, c.arg(0));
        }
        done()
    }),
    then(
        r#"^the answer reports order "([\w-]+)" caught up from position (\d+) to (\d+), (\d+) of (\d+)$"#,
        |w, c| {
            reports_from_to(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) and (\d+) of order "([\w-]+)" and (\d+) and (\d+) of order "([\w-]+)", each stream in sequence order$"#,
        |w, c| {
            let first = (c.arg(1), c.arg(2), c.arg(3));
            let second = (c.arg(4), c.arg(5), c.arg(6));
            handed_two_streams(w, c.arg(0), first, second);
            done()
        },
    ),
    then(
        r"^the answer reports each of the two streams caught up, numbered 1 of 2 and 2 of 2 in the order they ended$",
        |w, _| {
            each_caught_numbered(w);
            done()
        },
    ),
    then(
        r#"^the diagnostic then answers no stream behind for "(\w+)"$"#,
        |w, c| Box::pin(async move { none_behind_then(w, c.arg(0)).await }),
    ),
    given(
        r#"^"(\w+)" has processed nothing, and its failure setting is (\w+)$"#,
        |w, c| {
            nothing_with_setting(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" fails on the event at sequence (\d+) of order "([\w-]+)"$"#,
        |w, c| {
            fails_at(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the event at sequence (\d+) of order "([\w-]+)" is dead-lettered$"#,
        |w, c| {
            sequence_lettered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the answer reports order "([\w-]+)" (caught up to|held at|halted at) position (\d+)(?:, with (\d+) letters? written)?$"#,
        |w, c| {
            reports_outcome(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(
        r#"^"(\w+)" reports (degraded and no other condition|degraded and not halted, the stream held|degraded and halted)$"#,
        |w, c| {
            reports_conditions(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the call fails (\w+) with reason (\w+)$", |w, c| {
        refused(w, c.arg(0), c.arg(1));
        done()
    }),
];

async fn starts_while_committing(w: &mut Coordinator, name: String, order: String, a: u64, b: u64) {
    let head = w.pages(&w.cover("order", &order)).len() as u64;
    assert_eq!((a, b), (head, head + 1), "the next two sequences");
    caught_up_then_live(w, &name, &order, 2).await;
}

fn processed_nothing(w: &mut Coordinator, name: String) {
    assert!(books(w, &name).is_empty());
}

async fn stored_then_live(w: &mut Coordinator, last: u64, live: u64) {
    assert_eq!(live, last + 1);
    let name = w.projectors.keys().next().expect("a projector").clone();
    let order = "0192a6b0-0000-7000-8000-000000000090";
    caught_up_then_live(w, &name, order, 1).await;
}

fn handed_once_each(w: &mut Coordinator, name: String, first: u64, last: u64, order: String) {
    if let Some(served) = crate::tests::readiness::served_sequences(w, &name, &order) {
        assert_eq!(served, (first..=last).collect::<Vec<_>>());
        return;
    }
    let cover = w.cover("order", &order);
    let sequences: Vec<u64> = (books(w, &name).iter())
        .filter(|book| book.cover.as_ref() == Some(&cover))
        .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
        .collect();
    assert_eq!(sequences, (first..=last).collect::<Vec<_>>());
}

fn none_below(w: &mut Coordinator, below: u64) {
    for name in w.projectors.keys().cloned().collect::<Vec<_>>() {
        let low: Vec<u64> = (books(w, &name).iter())
            .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
            .filter(|sequence| *sequence < below)
            .collect();
        assert_eq!(low, [], "{name}");
    }
}

/// Which of a page's fields are filled.
fn filled(page: &EventPage) -> (bool, bool, bool) {
    (
        page.sequence.is_some(),
        page.body.is_some(),
        page.meta.is_some(),
    )
}

fn same_shape(w: &mut Coordinator, name: String) {
    let books = books(w, &name);
    assert!(books.len() >= 2, "a stored run and a live one: {books:?}");
    let shapes: Vec<_> = (books.iter())
        .flat_map(|book| book.pages.iter().map(filled))
        .collect();
    assert!(shapes.windows(2).all(|p| p[0] == p[1]), "{shapes:?}");
    for book in &books {
        assert!(book.cover.is_some(), "{book:?}");
        assert_eq!(book.cover, books[0].cover, "one stream's events");
    }
}

/// A broker redelivering one event of a stream, by reference, once: what
/// a live delivery the handler's position already passed looks like at the
/// handover. Every settlement it is given is kept; then it waits for
/// nothing more, as a broker with nothing to deliver does. Its clones
/// share it.
#[derive(Clone, Default)]
pub(crate) struct Again(Arc<Redelivery>);

#[derive(Default)]
pub(crate) struct Redelivery {
    delivery: Mutex<Option<Delivery>>,
    settled: Mutex<Vec<Settle>>,
}

impl Again {
    pub(crate) fn of(delivery: Delivery) -> Again {
        let again = Again::default();
        *again.0.delivery.lock().unwrap() = Some(delivery);
        again
    }

    pub(crate) fn settled(&self) -> Vec<Settle> {
        self.0.settled.lock().unwrap().clone()
    }
}

/// [`Again`]'s one feed.
pub(crate) struct AgainFeed<'t>(&'t Again);

impl PullTransport for Again {
    type Token = ();
    type Error = StoreError;
    type Feed<'t> = AgainFeed<'t>;

    async fn open<'t>(&'t self, _: Opening<'_>) -> Result<AgainFeed<'t>, StoreError> {
        Ok(AgainFeed(self))
    }
}

impl Feed for AgainFeed<'_> {
    type Token = ();
    type Error = StoreError;

    async fn next(&self) -> Result<((), Box<Delivery>), StoreError> {
        let taken = self.0 .0.delivery.lock().unwrap().take();
        match taken {
            Some(delivery) => Ok(((), Box::new(delivery))),
            None => std::future::pending().await,
        }
    }

    async fn settle(&self, _: (), settle: Settle) -> Result<(), StoreError> {
        self.0 .0.settled.lock().unwrap().push(settle);
        Ok(())
    }

    async fn close(self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// How often the bus polls: never, here, since its transport is [`Again`].
pub(crate) const EVERY: Duration = Duration::from_millis(1);

/// `bus` served until `again` has settled its delivery, then stopped.
pub(crate) async fn served_until_settled<B: Bus>(bus: &mut B, again: &Again) {
    let (handle, stop) = angzarr_embedded::angzarr_bus::stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut fired = false;
    let served = poll_fn(|cx| {
        if let Poll::Ready(served) = serving.as_mut().poll(cx) {
            return Poll::Ready(served);
        }
        if !fired && !again.settled().is_empty() {
            fired = true;
            handle.fire();
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    })
    .await;
    assert!(served.is_ok(), "the bus served");
}

async fn delivers_again(w: &mut Coordinator, sequence: u64, order: String) {
    w.begin();
    let stream = w.cover("order", &order);
    let again = Again::of(Delivery {
        key: OrderingKey::of(&stream),
        stream,
        sequence,
        attempt: None,
        body: Body::Reference,
    });
    let (name, projected) = w.projectors.iter().next().expect("a projector");
    let projector: Box<dyn DynProjectorHandler> = Box::new(projected.recording(name));
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let host = Host::new(&w.store, &kernel, &w.waits, EVERY, Following::FullScan);
    let mut bus = angzarr_embedded::Bus::over(Pumped::new(again.clone()), host);
    let credit = Credit::new(NonZeroUsize::MIN);
    let subscription = Subscription::projector(Scope::aggregate("order"), credit, projector);
    bus.subscribe(subscription)
        .expect("the projector subscribes");
    served_until_settled(&mut bus, &again).await;
    assert_eq!(again.settled().len(), 1, "the bus settled the delivery");
}

fn not_handed_it(w: &mut Coordinator, name: String) {
    if let Some(nothing) = crate::tests::pm_events::manager_handed_nothing(w, &name) {
        assert!(nothing, "{name} is handed nothing");
        return;
    }
    if let Some(def) = w.policies.iter().find(|def| def.name == name) {
        let script = def.script.lock().unwrap();
        assert!(script.sources.is_empty(), "{name} is handed nothing");
        return;
    }
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}

/// Forgets what the policy `name` was handed so far, so a Then reads what
/// it is handed after.
pub(crate) fn forget_handed(w: &Coordinator, name: &str) {
    if let Some(def) = w.policies.iter().find(|def| def.name == name) {
        def.script.lock().unwrap().sources.clear();
    }
}

// ------------------------------------------- on demand (decision 14.166)

/// What catch_up.feature's arrivals, start and operator calls came to.
#[derive(Default)]
pub(crate) struct Caught {
    /// Whether the scenario's recording projectors run inline, in the
    /// registry: set once an event arrives or the operator calls.
    pub(crate) inline: bool,
    /// What the last start asked of the store.
    pub(crate) start: Option<Counts>,
    /// The last diagnostic's answer, and what it asked of the store.
    behind: Option<(Result<Vec<BehindStream>, CatchUpError>, Counts)>,
    /// The last catch-up's answer.
    caught: Option<Result<Vec<StreamCatchUp>, CatchUpError>>,
    /// Whether the scenario's receivers were served on the bus before the
    /// coordinator crashed, so a start reads the change feed from each
    /// one's restart cursor ([`restart_read`]).
    pub(crate) restarting: bool,
    /// The subscriptions whose restart cursor the last start's read
    /// found older than the feed keeps.
    overflowed: Vec<String>,
    /// The streams the last start read events of, once per read.
    pub(crate) start_streams: Vec<Cover>,
    /// The order committed while the receivers were served, before the
    /// crash.
    served_order: Option<String>,
}

/// What a [`Counted`] store was asked: the streams listed (`covers`,
/// `list_streams`) and the event reads (`read`, `find_command`,
/// `read_snapshot`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) listed: u64,
    pub(crate) read: u64,
}

/// The scenario's store, counting what it is asked: a start's cost and
/// the diagnostic's are what they ask of the store (decision 14.166: a
/// start's cost must not grow with the store). Yielding, each call first
/// yields once to the runtime, so calls made at once interleave at every
/// store call, as they do over a store that waits on its disk.
pub(crate) struct Counted {
    store: MemoryStore,
    listed: AtomicU64,
    read: AtomicU64,
    /// The stream of each event read, in order.
    streams: Mutex<Vec<Cover>>,
    yielding: bool,
}

impl Counted {
    pub(crate) fn over(store: MemoryStore) -> Counted {
        Counted {
            store,
            listed: AtomicU64::new(0),
            read: AtomicU64::new(0),
            streams: Mutex::default(),
            yielding: false,
        }
    }

    fn yielding(store: MemoryStore) -> Counted {
        Counted {
            yielding: true,
            ..Counted::over(store)
        }
    }

    pub(crate) fn counts(&self) -> Counts {
        Counts {
            listed: self.listed.load(Ordering::SeqCst),
            read: self.read.load(Ordering::SeqCst),
        }
    }

    async fn turn(&self) {
        if self.yielding {
            tokio::task::yield_now().await;
        }
    }

    fn listing(&self) {
        self.listed.fetch_add(1, Ordering::SeqCst);
    }

    fn reading(&self) {
        self.read.fetch_add(1, Ordering::SeqCst);
    }

    /// An event read of `stream`, counted and kept.
    fn reading_of(&self, stream: StreamRef<'_>) {
        self.reading();
        let cover = stream.to_cover();
        self.streams.lock().unwrap().push(cover);
    }

    /// The stream of each event read, in order.
    pub(crate) fn read_streams(&self) -> Vec<Cover> {
        self.streams.lock().unwrap().clone()
    }
}

impl EventStore for Counted {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.turn().await;
        self.store.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.reading_of(stream);
        self.turn().await;
        self.store.read(stream, from, to).await
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.turn().await;
        self.store.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.reading();
        self.turn().await;
        self.store.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.store.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.listing();
        self.turn().await;
        self.store.covers(aggregate).await
    }

    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn WriteLockHook,
    ) -> Result<Written, StoreError> {
        self.turn().await;
        self.store.write_hooked(write, hook).await
    }

    fn outbox(&self) -> Option<&dyn DynOutbox> {
        self.store.outbox()
    }

    fn letter_reads(&self) -> Option<&dyn DynLetterReads> {
        self.store.letter_reads()
    }

    fn runtime_store(&self) -> Option<&dyn DynRuntimeStore> {
        self.store.runtime_store()
    }
}

impl SnapshotStore for Counted {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.reading();
        self.turn().await;
        self.store.read_snapshot(stream).await
    }

    async fn read_reactor_state(&self, key: PositionKey<'_>) -> Result<ReactorState, StoreError> {
        self.store.read_reactor_state(key).await
    }
}

impl PositionStore for Counted {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.turn().await;
        self.store.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<angzarr_embedded::LetterId>)>, StoreError> {
        self.store.waiting(handler).await
    }
}

impl ListStreams for Counted {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.listing();
        self.turn().await;
        self.store.list_streams(aggregate).await
    }
}

impl Processed for Counted {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.turn().await;
        self.store.processed(handler).await
    }
}

impl Outbox for Counted {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        Outbox::pending(&self.store, limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        Outbox::clear(&self.store, owner, ids).await
    }
}

impl Watch for Counted {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.store.change_token().await
    }
}

impl Changes for Counted {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.store.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.store.changed_since(since, limit).await
    }
}

impl FeedCursors for Counted {
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        self.store.feed_cursor(key).await
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        self.store.keep_feed_cursor(key, cursor).await
    }
}

impl ReadStore for Counted {
    type Reads<'s>
        = CountedReads<'s>
    where
        Self: 's;

    async fn begin_read(&self) -> Result<CountedReads<'_>, StoreError> {
        let unit = self.store.begin_read().await?;
        Ok(CountedReads {
            unit,
            counted: self,
        })
    }
}

/// A read unit begun on a [`Counted`] store, its lists and reads counted
/// as the store's own are.
pub(crate) struct CountedReads<'s> {
    unit: <MemoryStore as ReadStore>::Reads<'s>,
    counted: &'s Counted,
}

impl ReadUnit for CountedReads<'_> {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.counted.listing();
        self.unit.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.counted.reading_of(stream);
        self.unit.read(stream, from, to).await
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        self.unit.head(stream).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.counted.reading();
        self.unit.read_snapshot(stream).await
    }
}

/// A start's restart read (decision 14.166 as amended, 14.171): the
/// scenario's receivers fed by the bus over `store`, driven from each
/// one's restart cursor until quiet; each subscription whose cursor the
/// feed no longer keeps kept in `w`'s [`Caught`]. A first read keeps the
/// feed's position and reads nothing.
pub(crate) async fn restart_read(w: &mut Coordinator, store: &Counted) {
    w.caught.inline = true;
    let registry = w.registry();
    let kernel = w.kernel(&registry);
    let following = Following::Changes(store);
    let host = Host::new(store, &kernel, &w.waits, Duration::MAX, following);
    let mut bus = angzarr_embedded::Bus::new(host.restarting(store, store));
    bus.registered().expect("the receivers subscribe");
    let mut overflowed = Vec::new();
    let driven = bus.drive(angzarr_embedded::angzarr_bus::Since::Restart, |report| {
        if let Report::Unstarted(angzarr_embedded::angzarr_bus::Unstarted::CursorOverflowed {
            subscription,
        }) = report
        {
            overflowed.push(subscription.to_string());
        }
    });
    let driven = w.logged.during(driven).await;
    driven.expect("the restart read");
    drop(bus);
    w.caught.overflowed = overflowed;
}

/// The receivers served on the bus, as before a crash: the start's read
/// that keeps each one's place in the change feed.
async fn served_before_the_crash(w: &mut Coordinator) {
    let store = Counted::over(w.store.clone());
    restart_read(w, &store).await;
    w.caught.restarting = true;
}

/// C-1262: the receivers were served, then the event at `sequence` of
/// `order` (and any before it) committed, and the coordinator crashed
/// before it was handed.
async fn crashed_after_commit(w: &mut Coordinator, sequence: u64, order: String) {
    served_before_the_crash(w).await;
    let cover = stream(w, "order", &order);
    let held = w.pages(&cover).len() as u64;
    let events = vec!["Happened"; (sequence + 1).saturating_sub(held) as usize];
    w.write(&cover, &events);
}

/// C-1263: `order` had `events` committed while the receivers were
/// served, and the coordinator crashed before they were handed.
async fn committed_while_served(w: &mut Coordinator, order: String, events: usize) {
    served_before_the_crash(w).await;
    let cover = stream(w, "order", &order);
    w.write(&cover, &vec!["Happened"; events]);
    w.caught.served_order = Some(order);
}

/// C-1264: `name`'s place in the change feed is one the store's feed no
/// longer keeps: from the store's side, a place it cannot read from, as
/// another store's is.
async fn place_older_than_kept(w: &mut Coordinator, name: String) {
    served_before_the_crash(w).await;
    let elsewhere = MemoryStore::new();
    let forgotten = elsewhere.changes_cursor().await.unwrap();
    w.store.keep_feed_cursor(&name, &forgotten).await.unwrap();
}

fn handed_only_at(w: &mut Coordinator, name: String, sequence: u64, order: String) {
    let cover = stream(w, "order", &order);
    assert_eq!(sequences(w, &name, &cover), [sequence], "{name}");
    let head = w.pages(&cover).len() as u64;
    assert_eq!(head, sequence + 1, "no later event of it committed");
}

/// C-1263: the start listed nothing, and every event it read is of the
/// one stream changed since the receiver's place.
fn start_read_only_changes(w: &mut Coordinator, order: &str) {
    let start = w.caught.start.expect("a start");
    assert_eq!(start.listed, 0, "a start lists no stream: {start:?}");
    let changed = stream(w, "order", order);
    let read = &w.caught.start_streams;
    assert!(!read.is_empty(), "it reads the changed stream");
    assert!(read.iter().all(|s| *s == changed), "{read:?}");
}

fn reports_overflow(w: &mut Coordinator, name: String) {
    assert_eq!(w.caught.overflowed, [name], "reported by the start");
}

/// `w`'s cover of `aggregate` `root`.
fn stream(w: &Coordinator, aggregate: &str, root: &str) -> Cover {
    w.cover(aggregate, root)
}

/// The sequences `name` was handed of `cover`, in the order handed.
fn sequences(w: &Coordinator, name: &str, cover: &Cover) -> Vec<u64> {
    (crate::tests::processed::handed(w, name, cover).iter())
        .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
        .collect()
}

/// The event at `sequence` of `aggregate` `root` committed through the
/// kernel, the scenario's projectors run inline: it arrives for every
/// handler of the aggregate.
async fn arrives(w: &mut Coordinator, sequence: u64, aggregate: String, root: String) {
    w.caught.inline = true;
    let cover = stream(w, &aggregate, &root);
    assert_eq!(w.pages(&cover).len() as u64, sequence, "the stream's next");
    w.begin();
    w.record(&cover, "Happened", None).await;
    let (_, answer) = w.handled.last().expect("the event's command");
    assert!(answer.is_ok(), "the event is recorded: {answer:?}");
}

/// The event arrives for `name`: inline, in the chain of the command that
/// records it; for a projector a readiness scenario serves on the App's
/// bus, delivered to it there.
async fn arrives_for(
    w: &mut Coordinator,
    sequence: u64,
    (aggregate, root): (String, String),
    name: String,
) {
    if crate::tests::own_position::declares(w, &name) {
        return crate::tests::own_position::arrives(w, sequence, root, name).await;
    }
    if crate::tests::readiness::projector_named(w, &name).is_some() {
        crate::tests::readiness::arrives_served(w, &name, sequence, &root).await;
        return;
    }
    arrives(w, sequence, aggregate, root).await;
}

fn manager_without_position(w: &mut Coordinator, name: String, first: String, second: String) {
    crate::tests::pm_events::handling_aggregates(w, name.clone(), first, second);
    assert_eq!(futures_ready(w.store.processed(&name)), [], "no position");
}

/// A future the in-memory store answers at once.
fn futures_ready<T>(future: impl std::future::Future<Output = Result<T, StoreError>>) -> T {
    angzarr_embedded::testing::block_on_ready(future).expect("the in-memory store")
}

fn mark(w: &Coordinator, name: &str, order: &str, at: u64) {
    let cover = stream(w, "order", order);
    let stream = StreamRef::try_from(&cover).expect("a stream");
    futures_ready(angzarr_embedded::testing::mark(&w.store, name, stream, at));
}

fn processed_two(w: &mut Coordinator, name: String, first: String, at: u64, nothing: String) {
    mark(w, &name, &first, at);
    assert_eq!(w.position(&name, &stream(w, "order", &nothing)), 0);
}

fn processed_three(
    w: &mut Coordinator,
    name: String,
    (first, at): (String, u64),
    (second, second_at): (String, u64),
    nothing: String,
) {
    mark(w, &name, &first, at);
    mark(w, &name, &second, second_at);
    assert_eq!(w.position(&name, &stream(w, "order", &nothing)), 0);
}

fn nothing_with_setting(w: &mut Coordinator, name: String, setting: String) {
    processed_nothing(w, name.clone());
    let mode = crate::tests::handler_failure::mode(&setting);
    crate::tests::handler_failure::own(w, &name, mode, None);
}

fn fails_at(w: &mut Coordinator, name: String, sequence: u64, order: String) {
    assert!(sequence < w.pages(&stream(w, "order", &order)).len() as u64);
    let projected = w.projectors.get_mut(&name).expect("the projector");
    projected.fails_at = Some(sequence);
}

/// The stream's events are in the store and the handler has been handed
/// none of them: the runner's handlers are inline, so none was ever served
/// on a bus, and no restart cursor covers the stream.
fn committed_before_served(w: &mut Coordinator, order: String, name: String) {
    let cover = stream(w, "order", &order);
    assert!(!w.pages(&cover).is_empty(), "the stream holds its events");
    assert_eq!(w.position(&name, &cover), 0, "nothing of it handed yet");
}

async fn has_restarted(w: &mut Coordinator, _order: String) {
    let resumed = w.resume().await;
    assert!(resumed.is_ok(), "the start: {:?}", resumed.err());
}

/// The diagnostic, as the operator asks it, over the counted store.
async fn asks_behind(w: &mut Coordinator, name: String, aggregate: String) {
    w.caught.inline = true;
    w.begin();
    let registry = w.registry();
    let store = Counted::over(w.store.clone());
    let kernel = w.kernel(&registry);
    let only = Some(aggregate.as_str()).filter(|a| !a.is_empty());
    let behind = kernel.behind_streams(&store, &name, only).await;
    w.caught.behind = Some((behind, store.counts()));
}

/// The catch-up, as the operator asks it.
async fn asks_catch_up(w: &mut Coordinator, name: &str, scope: CatchUp) {
    w.caught.inline = true;
    w.begin();
    let registry = w.registry();
    let sampled = w.next_sample();
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let caught = kernel.catch_up(&store, name, scope, &sampled);
    let caught = w.logged.during(caught).await;
    w.caught.caught = Some(caught);
}

async fn asks_stream(w: &mut Coordinator, name: String, order: String) {
    let cover = stream(w, "order", &order);
    asks_catch_up(w, &name, CatchUp::Stream(cover)).await;
}

async fn asks_behind_all(w: &mut Coordinator, name: String) {
    asks_catch_up(w, &name, CatchUp::Behind(CatchUpBehind { aggregate: None })).await;
}

async fn asks_short_root(w: &mut Coordinator, name: String) {
    let cover = Cover {
        root: Some(angzarr_embedded::v1::Uuid {
            value: vec![1, 2].into(),
        }),
        ..stream(w, "order", "0192a6b0-0000-7000-8000-000000000090")
    };
    asks_catch_up(w, &name, CatchUp::Stream(cover)).await;
}

/// The catch-up of `order` and, at once, the events at `first` and
/// `second` of it committed one after the other, over a store that
/// yields at each call so the two interleave at every store call.
async fn asks_while_arriving(
    w: &mut Coordinator,
    name: String,
    order: String,
    (first, second): (u64, u64),
) {
    w.caught.inline = true;
    let cover = stream(w, "order", &order);
    assert_eq!(w.pages(&cover).len() as u64, first, "the stream's next");
    assert_eq!(second, first + 1, "the one after");
    w.begin();
    let books = [
        w.command(&cover, "RecordHappened"),
        w.command(&cover, "RecordHappened"),
    ];
    let registry = w.registry();
    let samples = [w.next_sample(), w.next_sample(), w.next_sample()];
    let store = Counted::yielding(w.store.clone());
    let kernel = w.kernel(&registry);
    let scope = CatchUp::Stream(cover);
    let arriving = async {
        let mut answers = Vec::new();
        for (book, sampled) in books.into_iter().zip(&samples[1..]) {
            answers.push(kernel.handle_any(&store, book, sampled).await);
        }
        answers
    };
    let (caught, arrived) =
        tokio::join!(kernel.catch_up(&store, &name, scope, &samples[0]), arriving);
    assert!(arrived.iter().all(Result::is_ok), "{arrived:?}");
    w.caught.caught = Some(caught);
}

fn handed_in_order(w: &mut Coordinator, name: String, range: (u64, u64), cover: Cover) {
    let handed = sequences(w, &name, &cover);
    assert_eq!(handed, (range.0..=range.1).collect::<Vec<_>>(), "{name}");
}

fn handed_two_streams(
    w: &mut Coordinator,
    name: String,
    first: (u64, u64, String),
    second: (u64, u64, String),
) {
    for (a, b, order) in [first, second] {
        let handed = sequences(w, &name, &stream(w, "order", &order));
        assert_eq!(handed, [a, b], "{name} of {order}");
    }
}

fn start_read_nothing(w: &mut Coordinator) {
    let start = w.caught.start.expect("a start");
    assert_eq!(start, Counts::default(), "a start lists and reads nothing");
}

fn handed_nothing_at_all(w: &mut Coordinator, name: String) {
    let books = match crate::tests::pm_events::manager_books(w, &name) {
        Some(books) => books,
        None => books(w, &name),
    };
    assert_eq!(books, [], "{name} is handed nothing");
}

fn handed_nothing_of(w: &mut Coordinator, name: String, order: String) {
    assert_eq!(
        sequences(w, &name, &stream(w, "order", &order)),
        [],
        "{name}"
    );
}

fn handed_nothing_of_it(w: &mut Coordinator) {
    let names: Vec<String> = w.projectors.keys().cloned().collect();
    for name in names {
        handed_nothing_at_all(w, name);
    }
}

fn the_behind(w: &Coordinator) -> &[BehindStream] {
    let (behind, _) = w.caught.behind.as_ref().expect("a diagnostic");
    behind.as_ref().expect("the diagnostic is answered")
}

fn behind_at(w: &mut Coordinator, order: String, position: String, head: u64, behind: u64) {
    let cover = stream(w, "order", &order);
    let held = (the_behind(w).iter())
        .find(|b| b.cover.as_ref() == Some(&cover))
        .unwrap_or_else(|| panic!("{order} is behind: {:?}", the_behind(w)));
    let position = position.parse::<u64>().ok().map(Sequence::at);
    assert_eq!(held.position, position, "{held:?}");
    assert_eq!(
        (held.next_sequence, held.behind),
        (Some(Sequence::at(head)), behind),
        "{held:?}"
    );
}

fn behind_nothing_of(w: &mut Coordinator, order: String) {
    let cover = stream(w, "order", &order);
    assert!(
        the_behind(w)
            .iter()
            .all(|b| b.cover.as_ref() != Some(&cover)),
        "{:?}",
        the_behind(w)
    );
}

pub(crate) fn read_no_event(w: &mut Coordinator) {
    let (_, counts) = w.caught.behind.as_ref().expect("a diagnostic");
    assert_eq!(counts.read, 0, "{counts:?}");
}

fn the_caught(w: &Coordinator) -> &[StreamCatchUp] {
    let caught = w.caught.caught.as_ref().expect("a catch-up");
    caught.as_ref().expect("the catch-up is answered")
}

fn caught_of<'w>(w: &'w Coordinator, order: &str) -> &'w StreamCatchUp {
    let cover = stream(w, "order", order);
    (the_caught(w).iter())
        .find(|c| c.cover.as_ref() == Some(&cover))
        .unwrap_or_else(|| panic!("{order} reported: {:?}", the_caught(w)))
}

fn reports_from_to(w: &mut Coordinator, order: String, from: u64, to: u64, done: u64, total: u64) {
    let caught = caught_of(w, &order);
    assert_eq!(caught.outcome(), CatchUpOutcome::CaughtUp, "{caught:?}");
    assert_eq!(
        (caught.from_position, caught.position),
        (Some(Sequence::at(from)), Some(Sequence::at(to))),
        "{caught:?}"
    );
    assert_eq!((caught.done, caught.total), (done, total), "{caught:?}");
    assert_eq!(the_caught(w).len() as u64, total, "{:?}", the_caught(w));
}

fn each_caught_numbered(w: &mut Coordinator) {
    let numbered: Vec<_> = (the_caught(w).iter())
        .map(|c| (c.outcome(), c.done, c.total))
        .collect();
    let caught_up = CatchUpOutcome::CaughtUp;
    assert_eq!(numbered, [(caught_up, 1, 2), (caught_up, 2, 2)]);
}

async fn none_behind_then(w: &mut Coordinator, name: String) {
    asks_behind(w, name, String::new()).await;
    assert_eq!(the_behind(w), [], "nothing behind");
}

fn sequence_lettered(w: &mut Coordinator, sequence: u64, order: String) {
    use angzarr_embedded::v1::angzarr_dead_letter::Payload;
    let cover = stream(w, "order", &order);
    let letters = w.log.letters();
    let holds = letters.iter().any(|letter| match &letter.payload {
        Some(Payload::RejectedEvents(book)) => {
            book.cover.as_ref() == Some(&cover)
                && book.pages.iter().any(|p| p.plain_sequence() == sequence)
        }
        _ => false,
    });
    assert!(holds, "{sequence} dead-lettered: {letters:?}");
}

fn reports_outcome(w: &mut Coordinator, order: String, said: String, at: u64, letters: String) {
    let caught = caught_of(w, &order);
    let outcome = match said.as_str() {
        "caught up to" => CatchUpOutcome::CaughtUp,
        "held at" => CatchUpOutcome::Held,
        "halted at" => CatchUpOutcome::Halted,
        other => panic!("no outcome {other}"),
    };
    assert_eq!(
        (caught.outcome(), caught.position),
        (outcome, Some(Sequence::at(at))),
        "{caught:?}"
    );
    if let Ok(letters) = letters.parse::<u32>() {
        assert_eq!(caught.dead_lettered, letters, "{caught:?}");
    }
}

fn reports_conditions(w: &mut Coordinator, name: String, said: String) {
    use angzarr_embedded::v1::ReadinessCondition::{Degraded, Halted};
    crate::tests::readiness::read(w, &name);
    let read = crate::tests::readiness::the_read(w);
    let conditions: Vec<_> = read.conditions().collect();
    let (expected, held) = match said.as_str() {
        "degraded and no other condition" => (vec![Degraded], false),
        "degraded and not halted, the stream held" => (vec![Degraded], true),
        "degraded and halted" => (vec![Degraded, Halted], false),
        other => panic!("no conditions {other}"),
    };
    assert_eq!(conditions, expected, "{read:?}");
    assert_eq!(!read.held_streams.is_empty(), held, "{read:?}");
}

fn refused(w: &mut Coordinator, status: String, reason: String) {
    use angzarr_embedded::coded_diagnostic::Diagnostic as _;
    let behind = w.caught.behind.as_ref().map(|(b, _)| b.as_ref().err());
    let caught = w.caught.caught.as_ref().map(|c| c.as_ref().err());
    let error = (behind.or(caught).flatten()).expect("the call is refused");
    assert_eq!(error.code(), reason, "{error:?}");
    let status = crate::tests::answer::status(&status);
    assert_eq!(error.status(), status, "{error:?}");
}
