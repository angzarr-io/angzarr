//! catch_up.feature: a catch-up projector joins without gap or duplicate.
//! A projector caught up is handed its sources from the store past its
//! positions, and again what commits after, so the events it is handed live
//! are read as its catch-up's are. A live event delivered again is a
//! running handler told of its stream again.
//!
//! An event that arrives (decision 14.166) is one the kernel commits, the
//! scenario's handlers running: each reads the stream from its position on.
//! A start is [`Coordinator::resume`], over a store that counts what it is
//! asked ([`Counted`]). The operator's diagnostic and catch-up are the
//! kernel's in-process calls (`Kernel::behind_streams`, `Kernel::catch_up`),
//! as a host makes them.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{
    CommitNotify, CommitWait, DynLetterReads, DynOutbox, DynRuntimeStore, EventStore, Follower,
    Head, ListStreams, Outbox, OutboxEntry, Position, PositionKey, PositionStore, Processed,
    ReactorState, ReadStore, ReadUnit, Slice, SnapshotStore, Uuid, Write, WriteLockHook, Written,
};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::Sequence;
use angzarr_embedded::v1::{Cover, EventBook, EventPage, Snapshot};
use angzarr_embedded::{CatchUpError, StoreError, StreamRef};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope as CatchUp;
use angzarr_proto_transport_distributed::v1::{
    BehindStream, CatchUpBehind, CatchUpOutcome, StreamCatchUp,
};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// Every book the projector `name` was handed, in order.
fn books(w: &Coordinator, name: &str) -> Vec<EventBook> {
    let projected = w.projectors.get(name).expect("the projector");
    projected.books.lock().unwrap().clone()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r#"^"(\w+)" has processed nothing$"#, |w, c| {
        processed_nothing(w, c.arg(0));
        done()
    }),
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
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 and 1$"#,
        |w, c| {
            let cover = stream(w, "order", &c.arg::<String>(0));
            w.write(&cover, &["Happened", "Happened"]);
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
    then(r#"^"(\w+)" is handed nothing$"#, |w, c| {
        handed_nothing_at_all(w, c.arg(0));
        done()
    }),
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
        r#"^the answer reports order "([\w-]+)" (caught up to|held at|halted at|failed at) position (\d+)(?:, with (\d+) letters? written)?$"#,
        |w, c| {
            reports_outcome(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^the call fails (\w+) with reason (\w+)$", |w, c| {
        refused(w, c.arg(0), c.arg(1));
        done()
    }),
    given(
        r#"^payment "([\w-]+)" holds events at sequences 0 and 1$"#,
        |w, c| {
            let cover = stream(w, "payment", c.text(0));
            w.write(&cover, &["Happened", "Happened"]);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" has processed order "([\w-]+)" to next_sequence (\d+)$"#,
        |w, c| {
            w.policy(c.text(0), c.text(1), c.text(2));
            mark(w, c.text(0), c.text(3), c.arg(4));
            done()
        },
    ),
    when(
        r#"^the event at sequence (\d+) of it arrives for (?:a policy )?"(\w+)"(?: translating from "order" to "inventory")? while (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let second = match w.resolve(c.text(2)).as_str() {
                    "the bus delivers the same event a second time" => Second::Delivery,
                    asks if asks.starts_with("the operator asks for") => Second::CatchUp,
                    other => panic!("no such cause: {other}"),
                };
                arrives_with(w, c.arg(1), c.arg(0), second).await;
            })
        },
    ),
    then(
        r#"^(?:a policy )?"(\w+)"(?: translating from "order" to "inventory")? is handed the events at sequences (\d+) to (\d+) of it, each exactly once, in sequence order$"#,
        |w, c| {
            handed_in_order(w, c.arg(0), (c.arg(1), c.arg(2)), stream(w, "order", IT));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed every event of both, one in each call, each stream's in sequence order$"#,
        |w, c| {
            every_event_of_both(w, c.arg(0));
            done()
        },
    ),
];

fn processed_nothing(w: &mut Coordinator, name: String) {
    assert!(books(w, &name).is_empty());
}

fn not_handed_it(w: &mut Coordinator, name: String) {
    if let Some(def) = w.policies.iter().find(|def| def.name == name) {
        let script = def.script.lock().unwrap();
        assert!(script.sources.is_empty(), "{name} is handed nothing");
        return;
    }
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}

// ------------------------------------------- on demand (decision 14.166)

/// What catch_up.feature's arrivals, start and operator calls came to.
#[derive(Default)]
pub(crate) struct Caught {
    /// Whether the scenario's recording projectors are registered, in the
    /// registry: set once an event arrives or the operator calls.
    pub(crate) inline: bool,
    /// The last diagnostic's answer, and what it asked of the store.
    behind: Option<(Result<Vec<BehindStream>, CatchUpError>, Counts)>,
    /// The last catch-up's answer.
    caught: Option<Result<Vec<StreamCatchUp>, CatchUpError>>,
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
#[derive(Clone)]
pub(crate) struct Counted {
    store: MemoryStore,
    listed: Arc<AtomicU64>,
    read: Arc<AtomicU64>,
    /// The stream of each event read, in order.
    streams: Arc<Mutex<Vec<Cover>>>,
    yielding: bool,
}

impl Counted {
    pub(crate) fn over(store: MemoryStore) -> Counted {
        Counted {
            store,
            listed: Arc::default(),
            read: Arc::default(),
            streams: Arc::default(),
            yielding: false,
        }
    }

    pub(crate) fn yielding(store: MemoryStore) -> Counted {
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

impl CommitNotify for Counted {
    fn next_commit(&self) -> CommitWait {
        self.store.next_commit()
    }

    fn follow(&self) -> Follower {
        self.store.follow()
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
/// kernel, the scenario's projectors registered with it: it arrives for every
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

/// The event arrives for `name`: in the chain of the command that
/// records it; for a projector a readiness scenario serves on the App's
/// bus, delivered to it there.
async fn arrives_for(
    w: &mut Coordinator,
    sequence: u64,
    (aggregate, root): (String, String),
    name: String,
) {
    if crate::tests::readiness::projector_named(w, &name).is_some() {
        crate::tests::readiness::arrives_served(w, &name, sequence, &root).await;
        return;
    }
    arrives(w, sequence, aggregate, root).await;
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

fn fails_at(w: &mut Coordinator, name: String, sequence: u64, order: String) {
    assert!(sequence < w.pages(&stream(w, "order", &order)).len() as u64);
    let projected = w.projectors.get_mut(&name).expect("the projector");
    projected.fails_at = Some(sequence);
}

/// The diagnostic, as the operator asks it, over the counted store.
async fn asks_behind(w: &mut Coordinator, name: String, aggregate: String) {
    w.caught.inline = true;
    w.begin();
    let registry = Arc::new(w.registry());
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
    let registry = Arc::new(w.registry());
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

/// `name` caught up on every stream it is behind on.
pub(crate) async fn catches_up_behind(w: &mut Coordinator, name: &str) {
    asks_catch_up(w, name, CatchUp::Behind(CatchUpBehind { aggregate: None })).await;
    let caught = w.caught.caught.as_ref().expect("asked");
    assert!(caught.is_ok(), "{caught:?}");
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

fn handed_nothing_at_all(w: &mut Coordinator, name: String) {
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}

fn handed_nothing_of(w: &mut Coordinator, name: String, order: String) {
    assert_eq!(
        sequences(w, &name, &stream(w, "order", &order)),
        [],
        "{name}"
    );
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
        "held at" | "failed at" => CatchUpOutcome::Held,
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

fn refused(w: &mut Coordinator, status: String, reason: String) {
    use angzarr_embedded::coded_diagnostic::Diagnostic as _;
    let behind = w.caught.behind.as_ref().map(|(b, _)| b.as_ref().err());
    let caught = w.caught.caught.as_ref().map(|c| c.as_ref().err());
    let error = (behind.or(caught).flatten()).expect("the call is refused");
    assert_eq!(error.code(), reason, "{error:?}");
    let status = crate::tests::answer::status(&status);
    assert_eq!(error.status(), status, "{error:?}");
}

/// The order catch_up.feature's background has the store hold.
const IT: &str = "0192a6b0-0000-7000-8000-000000000090";

/// What has the runtime look at a stream beside the event that arrives.
#[derive(Clone, Copy)]
enum Second {
    Delivery,
    CatchUp,
}

/// The event at `at` of the order [`IT`] committed, and the runtime told of
/// the stream a second time at once, over a store that yields at each call
/// so the two interleave.
async fn arrives_with(w: &mut Coordinator, name: String, at: u64, second: Second) {
    w.caught.inline = true;
    let cover = stream(w, "order", IT);
    assert_eq!(w.pages(&cover).len() as u64, at, "the stream's next");
    w.begin();
    let book = w.command(&cover, "RecordHappened");
    let registry = Arc::new(w.registry());
    let samples = [w.next_sample(), w.next_sample()];
    let store = Counted::yielding(w.store.clone());
    let kernel = w.kernel(&registry);
    let looking = async {
        match second {
            Second::Delivery => {
                let told = kernel.told_of(&store, std::slice::from_ref(&cover)).await;
                told.expect("the stream's head is read");
            }
            Second::CatchUp => {
                let scope = CatchUp::Stream(cover.clone());
                let caught = kernel.kernel().catch_up(&store, &name, scope, &samples[1]);
                caught.await.expect("the catch-up is answered");
            }
        }
    };
    let arriving = kernel.kernel().handle_any(&store, book, &samples[0]);
    let both = async { tokio::join!(looking, arriving) };
    let ((), arrived) = kernel.during(&store, both).await;
    assert!(arrived.is_ok(), "{arrived:?}");
}

/// Each event of the order's and the payment's streams handed to `name`
/// once, one in each call, each stream's in sequence order.
fn every_event_of_both(w: &mut Coordinator, name: String) {
    let books = books(w, &name);
    assert!(books.iter().all(|book| book.pages.len() == 1), "{books:?}");
    let payment = "0192a6b0-0000-7000-8000-000000000071";
    let order = "0192a6b0-0000-7000-8000-000000000070";
    let streams = [stream(w, "order", order), stream(w, "payment", payment)];
    for cover in &streams {
        let held: Vec<u64> = (w.pages(cover).iter())
            .map(EventPage::plain_sequence)
            .collect();
        assert!(!held.is_empty(), "{cover:?} holds events");
        assert_eq!(sequences(w, &name, cover), held, "{cover:?}");
    }
}
