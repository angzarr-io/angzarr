//! The publisher on the hub, over a broker the test scripts: what is sent, in
//! what order, and what is left where it cannot be. On a real server:
//! angzarr-bus-nats, `tests/it/publisher.rs`.

use angzarr_proto::time::TimeLimit;
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::trace::{self, TraceContext};
use angzarr_ports::{CommitNotify, EventStore, StreamRef, Write};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::CodedError;
use coded_diagnostic::{Arg, Diagnostic};

use super::super::fixture::{append_to, event, ledger, now, position_in, put_in, told_by, RETRY};
use super::super::{positions_of, start, Events, Hub, Parts};
use super::Publisher;
use crate::component::fixture::{some, ManualTime, COMPONENT};
use crate::component::local_pool::{locked, LocalPool};
use crate::Publish;

const SECOND: Duration = Duration::from_secs(1);

/// The broker does not answer.
#[derive(Debug)]
struct Away;

impl fmt::Display for Away {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Away {
    fn code(&self) -> &str {
        "broker-away"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

/// A broker: what it was sent, in order, and which attempts it refuses.
#[derive(Clone, Default)]
struct Broker(Arc<Mutex<Sent>>);

#[derive(Default)]
struct Sent {
    /// Each page it took: its stream's root and its sequence.
    taken: Vec<(Cover, u64)>,
    /// The trace that each came beside.
    traces: Vec<Option<String>>,
    /// For each attempt to come, whether it is refused; none, taken.
    refuses: VecDeque<bool>,
    attempts: usize,
}

impl Broker {
    fn refuses(&self, attempts: impl IntoIterator<Item = bool>) {
        locked(&self.0).refuses.extend(attempts);
    }

    fn taken_of(&self, root: u8) -> Vec<u64> {
        let sent = locked(&self.0);
        let of = sent
            .taken
            .iter()
            .filter(|(cover, _)| *cover == ledger(root));
        of.map(|(_, sequence)| *sequence).collect()
    }

    fn attempts(&self) -> usize {
        locked(&self.0).attempts
    }
}

impl Publish for Broker {
    type Error = Away;

    async fn publish<'a>(&'a self, stream: &'a Cover, pages: &'a [EventPage]) -> Result<(), Away> {
        let mut sent = locked(&self.0);
        sent.attempts += 1;
        if sent.refuses.pop_front().unwrap_or(false) {
            return Err(Away);
        }
        let pages = pages.iter().map(|page| page.plain_sequence());
        let taken: Vec<_> = pages.map(|sequence| (stream.clone(), sequence)).collect();
        sent.taken.extend(taken);
        sent.traces
            .push(trace::taken().map(|trace| trace.traceparent.clone()));
        Ok(())
    }
}

/// One process with the publisher, over a store and a broker that outlive it.
struct World {
    pool: LocalPool,
    time: Arc<ManualTime>,
    store: Arc<FaultyStore<MemoryStore>>,
    broker: Broker,
}

impl World {
    fn new() -> World {
        World {
            pool: LocalPool::new(),
            time: Arc::default(),
            store: Arc::new(FaultyStore::new(MemoryStore::new())),
            broker: Broker::default(),
        }
    }

    fn start(&self) -> Hub<Publisher<Broker>> {
        let positions = positions_of(Arc::clone(&self.store), COMPONENT);
        let coded = |error: &dyn Diagnostic| CodedError::new(Code::Unavailable, error.code(), []);
        let publisher = Publisher::new(self.broker.clone(), Arc::clone(&positions), coded);
        let parts = Parts {
            handler: Arc::new(publisher),
            positions,
            events: Arc::new(Events::new(Arc::clone(&self.store))),
            instances: some(1),
            retry: RETRY,
        };
        let hub = start(COMPONENT, parts, &*self.pool.spawner(), self.time.clone());
        let commits = self.store.inner().follow();
        self.pool.spawner().spawn(told_by(&hub, commits));
        hub
    }

    fn commit(&self, root: u8, count: u64) {
        append_to(self.store.inner(), &ledger(root), count);
    }

    fn position(&self, root: u8) -> u64 {
        position_in(self.store.inner(), &ledger(root))
    }

    fn run(&mut self) {
        self.pool.run_until_stalled();
    }

    fn pass(&mut self, span: Duration) {
        self.time.pass(span);
        self.run();
    }
}

/// Why: the publisher is a handler of the hub, not a step of the commit: what
/// is committed is sent, every stream's in its own order, and the position is
/// the last event sent.
#[test]
fn what_is_committed_is_published_in_order_and_kept_by_position() {
    let mut world = World::new();
    let _hub = world.start();
    world.commit(1, 3);
    world.commit(2, 1);
    world.run();
    world.commit(1, 2);
    world.run();
    assert_eq!(world.broker.taken_of(1), [0, 1, 2, 3, 4]);
    assert_eq!(world.broker.taken_of(2), [0]);
    assert_eq!(world.position(1), 5);
}

/// Why: ruling 36. However often the broker refuses, the publisher does not
/// give up or skip: it goes on at the event that failed, by itself, and the
/// later ones wait behind it. It writes nothing meanwhile, and leaves no
/// letter: nothing is wrong with the event.
#[test]
fn an_outage_holds_the_stream_and_it_resumes_in_place() {
    let mut world = World::new();
    let _hub = world.start();
    world.commit(1, 1);
    world.run();
    world.broker.refuses([true; 12]);
    let writes = world.store.attempts();
    world.commit(1, 1);
    world.run();
    world.commit(1, 1);
    world.run();
    for _ in 0..12 {
        assert_eq!(world.broker.taken_of(1), [0], "nothing overtakes it");
        assert_eq!(world.position(1), 1);
        assert_eq!(world.store.attempts(), writes);
        world.pass(TimeLimit::from(RETRY.max).into());
    }
    assert_eq!(world.broker.taken_of(1), [0, 1, 2]);
    assert_eq!(world.position(1), 3);
}

/// Why: a broker can take some events of a book and refuse one (the next is
/// too large, or the stream is full). Were the whole book sent again at each
/// attempt, one event that never fits would have those before it published
/// again and again, past the broker's own window for repeats, until they fill
/// the stream for everybody. What was taken is kept by the position.
#[test]
fn what_the_broker_took_of_a_book_is_not_sent_again() {
    let mut world = World::new();
    world.broker.refuses([false, false, true, true]);
    let _hub = world.start();
    world.commit(1, 5);
    world.run();
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    assert_eq!(world.position(1), 2);
    world.pass(SECOND);
    world.pass(2 * SECOND);
    assert_eq!(world.broker.taken_of(1), [0, 1, 2, 3, 4], "each once");
    assert_eq!(world.position(1), 5);
}

/// Why (C-1477): a process that dies in an outage forgot which streams it
/// could not send. What was not sent goes out with the stream's next event,
/// before it.
#[test]
fn what_a_crash_left_unsent_goes_out_with_the_streams_next_event() {
    let mut world = World::new();
    let hub = world.start();
    world.broker.refuses([true]);
    world.commit(1, 2);
    world.run();
    drop(hub);
    world.pool = LocalPool::new();

    let _hub = world.start();
    world.run();
    assert!(world.broker.taken_of(1).is_empty());
    world.commit(1, 1);
    world.run();
    assert_eq!(world.broker.taken_of(1), [0, 1, 2]);
    assert_eq!(world.position(1), 3);
}

/// Why: the broker has the event and the position could not be saved. The
/// stream is held for the store's own failure and the event sent again: a
/// repeat, which receivers drop, never a loss.
#[test]
fn a_position_that_cannot_be_saved_repeats_the_event_and_loses_none() {
    let mut world = World::new();
    let _hub = world.start();
    world.store.fail([Fault::Unavailable]);
    world.commit(1, 1);
    world.run();
    assert_eq!(world.broker.taken_of(1), [0]);
    assert_eq!(world.position(1), 0);
    world.pass(SECOND);
    assert_eq!(world.broker.taken_of(1), [0, 0]);
    assert_eq!(world.position(1), 1);
}

/// Why: another process, or a person, moved the publisher's position while it
/// sent. That is no failure: it goes on from there.
#[test]
fn a_position_moved_meanwhile_is_gone_on_from() {
    let mut world = World::new();
    let _hub = world.start();
    world
        .store
        .before(angzarr_ports::faulty::At::Write, |store| {
            put_in(store, &ledger(1), 1);
        });
    world.commit(1, 1);
    world.run();
    assert_eq!(world.position(1), 1);
    assert_eq!(world.broker.attempts(), 1);
}

/// Why (MANAGE-TRACE-001): a handler in another process stands in the trace of the
/// command, so its event goes to the broker with that, each with its own, the ones sent
/// after an outage too.
#[test]
fn an_event_is_published_with_the_trace_it_was_recorded_in() {
    let mut world = World::new();
    let _hub = world.start();
    world.broker.refuses([true]);
    let (stream, first) = (ledger(1), "first".to_string());
    let trace = Arc::new(TraceContext {
        traceparent: first.clone(),
        ..TraceContext::default()
    });
    let at = StreamRef::try_from(&stream).expect("a stream");
    let pages = [event(0), event(1)];
    let write = Write {
        trace: Some(&trace),
        ..Write::append(at.aggregate, at, 0, &pages)
    };
    now(world.store.inner().write(write)).expect("committed");
    world.commit(1, 1);
    world.run();
    world.pass(TimeLimit::from(RETRY.max).into());
    assert_eq!(world.broker.taken_of(1), [0, 1, 2]);
    let traces = locked(&world.broker.0).traces.clone();
    assert_eq!(traces, [Some(first.clone()), Some(first), None]);
}
