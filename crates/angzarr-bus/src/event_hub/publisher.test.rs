//! The publisher over a store in memory and a broker the test scripts: what is sent, in
//! what order, by whom, and which entries go. On a real server: angzarr-bus-nats,
//! `tests/it/publisher.rs`.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::time::Inert;
use angzarr_ports::trace::{self, TraceContext};
use angzarr_ports::{Delete as _, EventStore, Hearer, Time, Touched, Write};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::{Cover, EventPage, Uuid};
use angzarr_proto::CodedError;
use coded_diagnostic::{Arg, Diagnostic};
use futures_channel::oneshot;

use super::super::fixture::{event, key, ledger, now, RETRY};
use super::{Publisher, Publishing, StreamKey};
use crate::component::fixture::{some, ManualTime, COMPONENT};
use crate::component::local_pool::{locked, LocalPool};
use crate::{Publish, PublishFailure, PublishFault};

const SECOND: Duration = Duration::from_secs(1);
/// From one second look to the next.
const LOOK: Duration = Duration::from_secs(10);

/// Why the broker does not take an event.
#[derive(Debug)]
enum Untaken {
    /// It cannot be reached.
    Away,
    /// There is no room for it.
    Full,
    /// It will not have this one.
    Refused,
}

impl std::error::Error for Untaken {}

impl PublishFailure for Untaken {
    fn fault(&self) -> PublishFault {
        match self {
            Untaken::Away => PublishFault::Away,
            Untaken::Full => PublishFault::Full,
            Untaken::Refused => PublishFault::Refused,
        }
    }
}

impl fmt::Display for Untaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Untaken {
    fn code(&self) -> &str {
        match self {
            Untaken::Away => "broker-away",
            Untaken::Full => "broker-full",
            Untaken::Refused => "broker-refuses",
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

/// A broker: what it took, in order, which it refuses, and when it is away.
#[derive(Clone, Default)]
struct Broker(Arc<Mutex<Sent>>);

#[derive(Default)]
struct Sent {
    /// Each event it took: its stream and its sequence.
    taken: Vec<(Cover, u64)>,
    /// The trace that each came beside.
    traces: Vec<Option<String>>,
    /// For each attempt to come, whether it is away; none, it is not.
    aways: VecDeque<bool>,
    /// It is, whoever tries.
    away: bool,
    /// The events that it has no room for.
    full: Option<fn(&Cover, u64) -> bool>,
    /// The events that it never takes.
    never: BTreeSet<u64>,
    attempts: usize,
    /// It answers this attempt only then.
    hangs: HashMap<usize, oneshot::Receiver<()>>,
}

impl Broker {
    fn away_for(&self, attempts: impl IntoIterator<Item = bool>) {
        locked(&self.0).aways.extend(attempts);
    }

    fn away(&self, away: bool) {
        locked(&self.0).away = away;
    }

    fn full_for(&self, events: fn(&Cover, u64) -> bool) {
        locked(&self.0).full = Some(events);
    }

    fn never_takes(&self, events: impl IntoIterator<Item = u64>) {
        locked(&self.0).never = events.into_iter().collect();
    }

    /// The next attempt is not answered until this is dropped.
    fn hangs(&self) -> oneshot::Sender<()> {
        let (answers, hangs) = oneshot::channel();
        let mut sent = locked(&self.0);
        let at = sent.attempts + 1;
        sent.hangs.insert(at, hangs);
        answers
    }

    fn taken_of(&self, root: u8) -> Vec<u64> {
        let sent = locked(&self.0);
        let of = sent.taken.iter().filter(|(on, _)| *on == ledger(root));
        of.map(|(_, sequence)| *sequence).collect()
    }

    fn attempts(&self) -> usize {
        locked(&self.0).attempts
    }
}

impl Publish for Broker {
    type Error = Untaken;

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), Untaken> {
        let trace = trace::taken().map(|trace| trace.traceparent.clone());
        let hangs = {
            let mut sent = locked(&self.0);
            sent.attempts += 1;
            let at = sent.attempts;
            sent.hangs.remove(&at)
        };
        if let Some(hangs) = hangs {
            let _ = hangs.await;
        }
        let [page] = pages else {
            panic!("one after another");
        };
        let sequence = page.plain_sequence();
        let mut sent = locked(&self.0);
        if sent.aways.pop_front().unwrap_or(false) || sent.away {
            return Err(Untaken::Away);
        }
        if sent.full.is_some_and(|full| full(stream, sequence)) {
            return Err(Untaken::Full);
        }
        if sent.never.contains(&sequence) {
            return Err(Untaken::Refused);
        }
        sent.taken.push((stream.clone(), sequence));
        sent.traces.push(trace);
        Ok(())
    }
}

type Store = FaultyStore<MemoryStore>;

/// What outlives a copy of the program: the store and the broker.
struct World {
    time: Arc<ManualTime>,
    store: Arc<Store>,
    broker: Broker,
}

/// What a publisher told its host of each sweep that left something.
type Held = Arc<Mutex<Vec<(Option<u64>, u32)>>>;

/// What it told him of each stream that waits no more: the root's first byte, and the next event.
type Ends = Arc<Mutex<Vec<(u8, u64)>>>;

/// One running copy of the program.
struct Copy {
    pool: LocalPool,
    publisher: Publisher,
    held: Held,
    over: Ends,
}

impl Copy {
    fn run(&mut self) {
        self.pool.run_until_stalled();
    }

    fn held(&self) -> Vec<(Option<u64>, u32)> {
        std::mem::take(&mut locked(&self.held))
    }

    fn over(&self) -> Vec<(u8, u64)> {
        std::mem::take(&mut locked(&self.over))
    }
}

/// `count` more events on the ledger of `root`, saved for the broker in `trace`: what the
/// save tells the publisher.
fn saved(store: &Store, root: u8, count: u64, trace: Option<&Arc<TraceContext>>) -> Touched {
    saved_on(store, &ledger(root), count, trace)
}

/// The same on `cover`.
fn saved_on(
    store: &Store,
    cover: &Cover,
    count: u64,
    trace: Option<&Arc<TraceContext>>,
) -> Touched {
    saved_in(store.inner(), cover, count, trace)
}

/// The same, whatever the store is made to do.
fn saved_in(
    store: &MemoryStore,
    cover: &Cover,
    count: u64,
    trace: Option<&Arc<TraceContext>>,
) -> Touched {
    let stream = StreamKey::try_from(cover).expect("a stream");
    let head = now(EventStore::head(store, stream.at())).expect("read");
    let head = head.next_sequence;
    let pages: Vec<EventPage> = (head..head + count).map(event).collect();
    let hearers = [Hearer {
        name: COMPONENT,
        aggregate: stream.at().aggregate,
    }];
    let mut write = Write::append("ledger", stream.at(), head, &pages);
    write.events.as_mut().expect("events").hearers = &hearers;
    let written = now(store.write(write)).expect("saved");
    let mut touched = [Touched::wrote(cover.clone(), &pages)];
    Touched::within(&mut touched, trace);
    written.waiting[0].told(&touched[0])
}

impl World {
    fn new() -> World {
        World {
            time: Arc::default(),
            store: Arc::new(FaultyStore::new(MemoryStore::new())),
            broker: Broker::default(),
        }
    }

    fn copy(&self) -> Copy {
        self.copy_on(self.time.clone())
    }

    fn copy_on(&self, time: Arc<dyn Time>) -> Copy {
        let (pool, held) = (LocalPool::new(), Held::default());
        let told = Arc::clone(&held);
        let over = Ends::default();
        let ended = Arc::clone(&over);
        let publishing = Publishing {
            to: self.broker.clone(),
            store: Arc::clone(&self.store),
            instances: some(1),
            retry: RETRY,
            coded: |error: &dyn Diagnostic| CodedError::new(Code::Unavailable, error.code(), []),
            held: Arc::new(
                move |_: &StreamKey, at: Option<u64>, _: &CodedError, failures: u32| {
                    locked(&told).push((at, failures));
                },
            ),
            over: Arc::new(move |stream: &StreamKey, next: u64| {
                let root = stream.cover().root.as_ref().expect("a root").value[0];
                locked(&ended).push((root, next));
            }),
        };
        let publisher = Publisher::start(COMPONENT, publishing, &*pool.spawner(), time);
        Copy {
            pool,
            publisher,
            held,
            over,
        }
    }

    /// `count` more events on the ledger of `root`, saved by `copy`.
    fn commit(&self, copy: &Copy, root: u8, count: u64) {
        copy.publisher.told(saved(&self.store, root, count, None));
    }

    /// `count` more events there, saved by a copy that dies before it says so.
    fn left(&self, root: u8, count: u64) {
        drop(saved(&self.store, root, count, None));
    }

    /// The events of `root` that wait for the broker, the first 64.
    fn waiting(&self, root: u8) -> Vec<u64> {
        let stream = key(root);
        let waiting = self.store.waiting(stream.at(), COMPONENT, 0, 64);
        now(waiting).expect("read")
    }

    /// `span` passes for `copies`, and what waited for it runs.
    fn pass<const N: usize>(&self, span: Duration, copies: [&mut Copy; N]) {
        self.time.pass(span);
        copies.into_iter().for_each(Copy::run);
    }
}

/// Why (BUS-FEED-007): each event reaches the broker, a stream's in its order, and its entry
/// goes with that: one that stayed would be sent again at every start.
#[test]
fn what_is_saved_is_sent_in_order_and_its_entries_go() {
    let world = World::new();
    let mut copy = world.copy();
    world.commit(&copy, 1, 3);
    world.commit(&copy, 2, 1);
    copy.run();
    world.commit(&copy, 1, 2);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 1, 2, 3, 4]);
    assert_eq!(world.broker.taken_of(2), [0]);
    assert_eq!((world.waiting(1), world.waiting(2)), (vec![], vec![]));
    assert_eq!(copy.held(), []);
}

/// Why (C-2479): an event may be such that the broker never takes it. It would hold up its
/// stream's others for ever. Its own entry stays, and none but its own: were all up to 2
/// removed as 2 is taken, 1 would be lost. A new event goes out at once, and not after the pause.
#[test]
fn an_event_that_the_broker_refuses_stops_none_after_it_and_is_sent_again() {
    let world = World::new();
    let mut copy = world.copy();
    world.broker.never_takes([1]);
    world.commit(&copy, 1, 3);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 2]);
    assert_eq!(world.waiting(1), [1]);

    world.commit(&copy, 1, 1);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 2, 3], "no time has passed");
    assert_eq!(copy.held(), [(Some(1), 1), (Some(1), 1)]);

    world.broker.never_takes([]);
    world.pass(2 * SECOND, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [0, 2, 3, 1]);
    assert_eq!(world.waiting(1), [0; 0]);
}

/// Why (C-1506, C-2466): however long the broker is away, nothing is given up, nothing is
/// written, and once it is back all goes out by itself, with no further event. The host
/// hears of each sweep once.
#[test]
fn an_outage_is_waited_out_and_all_goes_out_by_itself() {
    let world = World::new();
    let mut copy = world.copy();
    world.broker.away_for([true; 24]);
    let writes = world.store.attempts();
    world.commit(&copy, 1, 2);
    copy.run();
    for failures in 1..=12 {
        assert_eq!(copy.held(), [(Some(0), failures)]);
        assert_eq!(world.waiting(1), [0, 1]);
        assert_eq!(world.store.attempts(), writes);
        world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
    }
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    assert_eq!(world.waiting(1), [0; 0]);
}

/// Why (BUS-AWAY-002): whoever was told that a stream is held hears once that it is not any more,
/// though another copy sent what waited. While one of its events is refused still it is held, and a
/// stream that nothing was wrong with is not told of.
#[test]
fn a_stream_that_was_held_is_told_of_once_as_nothing_is_left() {
    let world = World::new();
    let (mut copy, mut other) = (world.copy(), world.copy());
    other.run();
    world.broker.never_takes([0, 1]);
    world.commit(&copy, 1, 3);
    copy.run();
    world.broker.never_takes([1]);
    world.pass(SECOND, [&mut copy]);
    assert_eq!(world.waiting(1), [1]);
    assert_eq!(copy.over(), [], "it is held still");

    world.broker.never_takes([]);
    let root = ledger(1);
    other.publisher.told(Touched::at(root, 3));
    other.run();
    assert_eq!(world.waiting(1), [0; 0]);
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy, &mut other]);
    assert_eq!(copy.over(), [(1, 3)]);

    world.commit(&copy, 1, 1);
    copy.run();
    assert_eq!((copy.over(), other.over()), (vec![], vec![]));
}

/// Why (race review D2): each save has its stream swept at once. Were each such sweep one more
/// failure in a row, a stream with a dozen saves in an outage of a moment would wait for the
/// longest pause after it, and its host would be alerted at once.
#[test]
fn many_saves_in_a_short_outage_lengthen_no_pause() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.broker.away(true);
    for _ in 0..12 {
        world.commit(&copy, 1, 1);
        copy.run();
    }
    assert_eq!(copy.held(), [(Some(0), 1); 12]);
    world.broker.away(false);
    world.pass(SECOND, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), (0..12).collect::<Vec<u64>>());
}

/// Why (race review D2): an outage has to come to an alert on a stream that is always written to
/// as well. Its sweeps begun by new events leave the pause the end that it had.
#[test]
fn a_stream_that_is_always_written_to_counts_its_pauses_all_the_same() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.broker.away(true);
    let mut most = 0;
    // The pauses: 1, 2 and 4 seconds.
    for _ in 0..15 {
        world.commit(&copy, 1, 1);
        copy.run();
        world.pass(SECOND / 2, [&mut copy]);
        most = (copy.held().iter()).fold(most, |most, (_, failures)| most.max(*failures));
    }
    assert_eq!(most, 4);
}

/// Why (BUS-RUN-005, C-1541): a process that dies has told nobody what it had not sent. The
/// next start sends it, on a stream that has no other event too.
#[test]
fn what_a_crash_left_goes_out_at_the_next_start() {
    let world = World::new();
    world.left(1, 2);
    world.left(2, 1);
    let mut copy = world.copy();
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    assert_eq!(world.broker.taken_of(2), [0]);
    assert_eq!((world.waiting(1), world.waiting(2)), (vec![], vec![]));
}

/// Why (race review D4): after a long outage every stream may have something that waits. A start
/// that took them all up while the broker is still away would hold each in memory, and try and
/// read each again after every pause. It keeps to those it has, and goes on by itself.
#[test]
fn a_start_takes_up_no_further_streams_until_the_broker_is_back() {
    let world = World::new();
    world.broker.away(true);
    for n in 0..600 {
        drop(saved_on(&world.store, &one_of_many(n), 1, None));
    }
    let mut copy = world.copy();
    copy.run();
    assert_eq!(world.broker.attempts(), 256);
    let mut held = copy.held().len();
    for _ in 0..8 {
        world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
        held = held.max(copy.held().len());
    }
    assert_eq!(held, 256, "and none more after a pause");
    world.broker.away(false);
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
    assert_eq!(locked(&world.broker.0).taken.len(), 600);
}

/// Why (race review D9): a stream that has more to send has its next turn from the start alone. A
/// start that waited for the broker with such a one in hand, in an outage of one send, would
/// wait for what only it could find out, for ever.
#[test]
fn an_outage_of_one_send_holds_no_start() {
    let world = World::new();
    let backlog = |n| if n == 255 { 100 } else { 1 };
    for n in 0..300 {
        drop(saved_on(&world.store, &one_of_many(n), backlog(n), None));
    }
    // The last of the first page is away, after those before it on its stream.
    world
        .broker
        .away_for((1..=255 + 64).map(|at| at == 255 + 64));
    let mut copy = world.copy();
    copy.run();
    world.pass(2 * SECOND, [&mut copy]);
    assert_eq!(locked(&world.broker.0).taken.len(), 299 + 100);
    let quiet = copy.pool.spawn_watched(copy.publisher.quiet());
    copy.run();
    assert!(quiet.take().is_some(), "the start is over");
}

/// Why (C-2473): the broker has the event, and the store did not take the removal. The event is
/// sent again: a repeat, which receivers drop, never a loss.
#[test]
fn an_entry_that_could_not_be_removed_repeats_the_event_and_loses_none() {
    let world = World::new();
    let mut copy = world.copy();
    world.store.fail([Fault::Unavailable]);
    world.commit(&copy, 1, 1);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0]);
    assert_eq!(world.waiting(1), [0]);
    assert_eq!(copy.held(), [(None, 1)]);
    world.pass(SECOND, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [0, 0]);
    assert_eq!(world.waiting(1), [0; 0]);
}

/// Why (BUS-FEED-007): while the broker is away, a sweep of a long backlog would knock once for
/// each event. It ends after a page of which none was taken, and not after one of which all
/// but one was refused: behind that others may go.
#[test]
fn a_sweep_ends_after_a_page_of_which_the_broker_took_nothing() {
    let world = World::new();
    world.left(1, 200);
    world.broker.away_for([true; 64]);
    let mut copy = world.copy();
    copy.run();
    assert_eq!(world.broker.attempts(), 64);

    world.broker.away_for((0..63).map(|_| true));
    world.pass(SECOND, [&mut copy]);
    let first: Vec<u64> = (63..200).collect();
    assert_eq!(world.broker.taken_of(1), first);
    assert_eq!(world.waiting(1), (0..63).collect::<Vec<u64>>());

    world.pass(2 * SECOND, [&mut copy]);
    assert_eq!(world.waiting(1), [0; 0]);
    assert_eq!(world.broker.taken_of(1).len(), 200, "each once");
}

/// Why (C-2479, race review D5): a stream may have a page and more of events that the broker will
/// never take. A sweep that ended there would keep every later event back for ever. It goes on
/// behind them, in turns, so that other streams wait for one page at most, and it has an end.
#[test]
fn a_page_that_the_broker_refuses_whole_stops_none_behind_it() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.broker.never_takes(1..131);
    world.commit(&copy, 1, 131);
    copy.run();
    assert_eq!(world.broker.attempts(), 131, "each once");
    assert_eq!(copy.held().len(), 1, "told of once");
    world.commit(&copy, 1, 3);
    world.commit(&copy, 2, 1);
    copy.run();
    let taken = locked(&world.broker.0).taken.clone();
    let of = |root: u8, sequence: u64| (ledger(root), sequence);
    assert_eq!(
        taken,
        [of(1, 0), of(2, 0), of(1, 131), of(1, 132), of(1, 133)],
        "the other had its turn between"
    );
}

/// Why (race review D10): a broker that is full takes the event once there is room. One that was sent past
/// it would be on the broker before it, and each try of all that waits is a read and a send to a
/// broker that has enough to do. So the stream stops at the event: it is tried again after
/// pauses that grow, and once with each new event. Then all goes out in order.
#[test]
fn a_stream_that_a_full_broker_has_no_room_for_waits_at_its_event() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.broker.full_for(|_, sequence| sequence >= 2);
    world.left(1, 200);
    for _ in 0..10 {
        world.commit(&copy, 1, 1);
        copy.run();
    }
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    assert_eq!(world.broker.attempts(), 2 + 10);
    // Pauses of 1, 2, 4 and 8 seconds.
    copy.held();
    for _ in 0..15 {
        world.pass(SECOND, [&mut copy]);
    }
    let held = [2, 3, 4, 5].map(|failures| (Some(2), failures));
    assert_eq!(copy.held(), held);

    world.broker.full_for(|_, _| false);
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
    assert_eq!(world.broker.taken_of(1), (0..210).collect::<Vec<u64>>());
    assert_eq!(world.waiting(1), [0; 0]);
}

/// Why (race review D10): what a start takes up while the broker has no room is held in memory,
/// each stream of it. It goes on by itself once there is room.
#[test]
fn a_start_takes_up_no_further_streams_until_a_full_broker_has_room() {
    let world = World::new();
    world.broker.full_for(|_, _| true);
    for n in 0..600 {
        drop(saved_on(&world.store, &one_of_many(n), 1, None));
    }
    let mut copy = world.copy();
    copy.run();
    assert_eq!(copy.held().len(), 256);
    assert_eq!(world.broker.attempts(), 256);
    world.broker.full_for(|_, _| false);
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
    assert_eq!(locked(&world.broker.0).taken.len(), 600);
}

/// Why (race review D10): the queue of one handler may be full alone, for as long as that handler is
/// away. The streams that go elsewhere wait for nothing: a start goes on to them, and
/// the second look finds what a dead copy left.
#[test]
fn what_is_full_for_some_streams_holds_up_no_other() {
    let world = World::new();
    world
        .broker
        .full_for(|stream, _| (0..10).any(|n| *stream == one_of_many(n)));
    for n in 0..600 {
        drop(saved_on(&world.store, &one_of_many(n), 1, None));
    }
    let mut copy = world.copy();
    copy.run();
    assert_eq!(locked(&world.broker.0).taken.len(), 590);
    world.left(1, 1);
    for _ in 0..2 {
        world.pass(LOOK, [&mut copy]);
    }
    assert_eq!(world.broker.taken_of(1), [0]);
}

/// Why: a save answers at most 64 entries. Where more wait, there is a hole between these and the
/// event that was just saved: sent behind them, that would be on the broker before the others.
#[test]
fn an_event_saved_behind_a_full_page_waits_for_those_between() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.left(1, 100);
    world.commit(&copy, 1, 1);
    copy.run();
    assert_eq!(world.broker.taken_of(1), (0..=100).collect::<Vec<u64>>());
}

/// Why (C-2478): the copy that records an event sends it. If it left it to the copy that is
/// sending, which has found nothing after its own, nobody would send it. Both may send what
/// waits, and neither sends a later event before an earlier one that it has.
#[test]
fn an_event_saved_while_another_copy_sends_is_sent_by_the_copy_that_saved_it() {
    let world = World::new();
    let (mut one, mut other) = (world.copy(), world.copy());
    let answers = world.broker.hangs();
    world.commit(&one, 1, 1);
    one.run();
    world.commit(&other, 1, 1);
    other.run();
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    drop(answers);
    one.run();
    assert_eq!(
        world.broker.taken_of(1),
        [0, 1, 0],
        "a repeat, which receivers drop"
    );
    assert_eq!(world.waiting(1), [0; 0]);
    assert_eq!((one.held(), other.held()), (vec![], vec![]));
}

/// Why: what another copy has sent need not be sent again, where the store is read for the
/// stream anyway.
#[test]
fn what_another_copy_has_sent_is_forgotten_as_the_store_names_what_waits() {
    let world = World::new();
    let (mut one, mut other) = (world.copy(), world.copy());
    world.broker.away_for([true]);
    world.commit(&one, 1, 1);
    one.run();
    world.commit(&other, 1, 1);
    other.run();
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    world.left(1, 1);
    world.commit(&one, 1, 1);
    one.run();
    assert_eq!(world.broker.taken_of(1), [0, 1, 2, 3], "each once");
}

/// Why: whoever was answered that a stream is deleted counts on its content being gone. The send
/// under way cannot be called back, and none after it goes out but the delete.
#[test]
fn nothing_that_was_deleted_is_sent_after_the_send_under_way() {
    let world = World::new();
    let mut copy = world.copy();
    let answers = world.broker.hangs();
    world.commit(&copy, 1, 4);
    copy.run();
    copy.publisher.told(deleted(&world.store, 1));
    copy.run();
    drop(answers);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 4]);
    assert_eq!(world.waiting(1), [0; 0]);
}

/// The ledger of `root` is deleted: what that tells the publisher.
fn deleted(store: &Store, root: u8) -> Touched {
    let (stream, store) = (key(root), store.inner());
    let hearers = [Hearer {
        name: COMPONENT,
        aggregate: stream.at().aggregate,
    }];
    let head = now(EventStore::head(store, stream.at())).expect("read");
    let (head, meta) = (head.next_sequence, Default::default());
    now(store.delete(stream.at(), head, &meta, &hearers)).expect("deleted");
    let mark = angzarr_ports::tombstone::page(head, meta);
    Touched::wrote(ledger(root), &[mark])
}

/// Why (BUS-FEED-007, the limit after a delete): a copy that had read what waits before another
/// deleted the stream finds nothing of it any more. That is no failure, and its delete is
/// not lost.
#[test]
fn what_another_copy_deleted_is_no_failure() {
    let world = World::new();
    world.left(1, 3);
    let store = Arc::clone(&world.store);
    world
        .store
        .before(angzarr_ports::faulty::At::Read, move |_| {
            let _ = deleted(&store, 1);
        });
    let mut copy = world.copy();
    copy.run();
    assert_eq!(copy.held(), []);
    assert_eq!(world.broker.taken_of(1), [0; 0]);
    assert_eq!(
        world.waiting(1),
        [3],
        "by the copy that deleted it, or a start"
    );
}

/// Why (race review D3): what a copy keeps in an outage may be hours old when the broker is back.
/// Sent from memory it would put on the broker what another copy has deleted meanwhile, and
/// what another copy has sent, once more. So after a pause the store is asked what waits.
#[test]
fn nothing_is_sent_after_a_pause_that_waits_no_more() {
    let world = World::new();
    let (mut one, mut other) = (world.copy(), world.copy());
    world.broker.away(true);
    world.commit(&one, 1, 2);
    world.commit(&one, 2, 2);
    one.run();
    world.pass(600 * SECOND, [&mut one, &mut other]);
    let _ = deleted(&world.store, 1);
    world.broker.away(false);
    // Another copy has sent it.
    let (stream, gone) = (key(2), 0..1);
    let write = Write {
        taken: &[(stream.at(), gone)],
        ..Write::by(COMPONENT)
    };
    now(world.store.inner().write(write)).expect("removed");
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut one]);
    assert_eq!(world.broker.taken_of(1), [2], "the delete alone");
    assert_eq!(world.broker.taken_of(2), [1]);
}

/// Why (race review D8): whoever saved was told that nobody knows, and the store may still be at
/// it. A look before that has ended finds nothing, and nobody tells of the event again: it
/// would wait for the second look.
#[test]
fn a_save_that_lands_after_its_answer_was_lost_is_sent_at_once() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world
        .store
        .before(angzarr_ports::faulty::At::Write, |inner| {
            drop(saved_in(inner, &ledger(1), 1, None));
        });
    copy.publisher.told(Touched::at(ledger(1), 0));
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0]);
}

/// Why: an entry whose event the store has lost can never be sent. It is no reason to keep the
/// others back, and none to be silent.
#[test]
fn an_event_that_the_store_lost_is_told_of() {
    let world = World::new();
    world.left(1, 2);
    world.store.hollow(true);
    let mut copy = world.copy();
    copy.run();
    assert_eq!(copy.held(), [(Some(0), 1)]);
    assert_eq!(world.broker.taken_of(1), [1]);
    world.store.hollow(false);
    world.pass(SECOND, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [1, 0]);
}

/// Why (MANAGE-TRACE-001): a handler in another program stands in the trace of the command, so
/// its event goes to the broker with that, each with its own, those sent after an outage too.
#[test]
fn an_event_is_published_with_the_trace_it_was_recorded_in() {
    let world = World::new();
    let mut copy = world.copy();
    world.broker.away_for([true; 3]);
    let first = Arc::new(TraceContext {
        traceparent: "first".to_string(),
        ..TraceContext::default()
    });
    let told = saved(&world.store, 1, 2, Some(&first));
    copy.publisher.told(told);
    world.commit(&copy, 1, 1);
    copy.run();
    world.pass(SECOND, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [0, 1, 2]);
    let first = || Some("first".to_string());
    assert_eq!(locked(&world.broker.0).traces, [first(), first(), None]);
}

/// Why (ruling 727): a copy that is gone for good starts no more, and a quiet stream has no next
/// event. Another copy sends what it left, but not at its first look: a copy that lives may be
/// just about to.
#[test]
fn what_a_copy_left_that_is_gone_is_sent_by_another_at_its_second_look() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.left(1, 2);
    world.pass(LOOK, [&mut copy]);
    assert_eq!(world.broker.attempts(), 0, "seen for the first time");
    world.pass(LOOK, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [0, 1]);
    assert_eq!(world.waiting(1), [0; 0]);
}

/// Why (ruling 442): what a store pays for a call its own tests count, and how often the
/// publisher calls, nobody else does. One read more at a save is paid at every event, and one
/// more at a look by every copy, every ten seconds, for each stream that waits.
#[test]
fn a_start_a_save_and_a_look_read_the_store_this_often() {
    let world = World::new();
    let mut before = (0, 0);
    let mut paid = |world: &World| {
        let now = world.store.reads();
        let (streams, outbox) = std::mem::replace(&mut before, now);
        (now.0 - streams, now.1 - outbox)
    };
    let mut copy = world.copy();
    copy.run();
    assert_eq!(paid(&world), (0, 1), "a start: which streams wait");
    world.commit(&copy, 1, 3);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0, 1, 2]);
    assert_eq!(paid(&world), (0, 0), "a save tells all that a sweep needs");
    world.pass(LOOK, [&mut copy]);
    assert_eq!(paid(&world), (0, 1), "a look at nothing");

    for root in [1, 2] {
        world.left(root, 2);
    }
    world.pass(LOOK, [&mut copy]);
    let look = (0, 1 + 2);
    assert_eq!(paid(&world), look, "and at each stream that waits");
    world.pass(LOOK, [&mut copy]);
    assert_eq!(world.broker.taken_of(2), [0, 1]);
    let swept = (2, 2);
    let both = (look.0 + swept.0, look.1 + swept.1);
    assert_eq!(paid(&world), both, "each swept: what waits, and its events");
}

/// Why (ruling 727): a copy at work on a long backlog is alive. A look that joined it would send
/// all of that twice.
#[test]
fn a_stream_that_another_copy_makes_progress_on_is_left_to_it() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.left(1, 9);
    let taken = |event: u64| {
        let (stream, name) = (key(1), COMPONENT);
        let gone = [(stream.at(), event..event + 1)];
        let write = Write {
            taken: &gone,
            ..Write::by(name)
        };
        now(world.store.inner().write(write)).expect("removed");
    };
    for event in 0..4 {
        world.pass(LOOK, [&mut copy]);
        taken(event);
    }
    assert_eq!(world.broker.attempts(), 0);
}

/// Why (ruling 727): what this copy waits to send again is on the host's curve. A look that took
/// it up would end the pause every ten seconds, and one that remembered what it saw in an
/// outage would, once that is over, send what the other copies are sending.
#[test]
fn a_look_neither_ends_a_pause_nor_remembers_what_it_saw_in_an_outage() {
    let world = World::new();
    let mut copy = world.copy();
    world.commit(&copy, 2, 1);
    copy.run();
    // Seen once before the outage.
    world.left(1, 1);
    world.pass(LOOK, [&mut copy]);
    world.broker.away(true);
    world.commit(&copy, 2, 1);
    copy.run();
    // Its pauses: 1, 2, 4, 8 and 16 seconds.
    for _ in 0..4 {
        world.pass(16 * SECOND, [&mut copy]);
    }
    let attempts = world.broker.attempts();
    world.pass(LOOK, [&mut copy]);
    assert_eq!(world.broker.attempts(), attempts);

    world.broker.away(false);
    world.pass(TimeLimit::from(RETRY.max).into(), [&mut copy]);
    assert_eq!(world.broker.taken_of(2), [0, 1]);
    assert_eq!(
        world.broker.taken_of(1),
        [0; 0],
        "seen for the first time again"
    );
    world.pass(LOOK, [&mut copy]);
    world.pass(LOOK, [&mut copy]);
    assert_eq!(world.broker.taken_of(1), [0]);
}

/// Why (ruling 727, race review D1): an event that the broker refuses for good is its own trouble. In a
/// copy that has no other traffic nothing but this refusal says how the broker is. Taken for an
/// outage it would turn the look off for as long as that event waits, which may be for ever.
#[test]
fn an_event_that_the_broker_refuses_for_good_turns_no_look_off() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.broker.never_takes([1]);
    world.commit(&copy, 2, 2);
    copy.run();
    world.left(1, 1);
    for _ in 0..2 {
        world.pass(LOOK, [&mut copy]);
    }
    assert_eq!(world.broker.taken_of(1), [0]);
    assert_eq!(world.waiting(2), [1]);
}

/// Why (race review D11): that a broker is away is known of a stream that could not send, and only
/// that one's next try finds out more. Once another copy has sent what waited there, nobody
/// here knows: kept on for the sake of another stream, which has nothing that can be sent, it
/// would turn the look off for as long as that one waits.
#[test]
fn an_outage_is_over_with_the_last_stream_that_met_it() {
    let world = World::new();
    let mut copy = world.copy();
    copy.run();
    world.store.hollow(true);
    world.left(2, 2);
    copy.publisher.told(Touched::at(ledger(2), 2));
    world.broker.away(true);
    world.commit(&copy, 1, 1);
    copy.run();
    world.broker.away(false);
    let gone = |root| {
        let stream = key(root);
        let write = Write {
            taken: &[(stream.at(), 0..1)],
            ..Write::by(COMPONENT)
        };
        now(world.store.inner().write(write)).expect("removed");
    };
    // Another copy has sent it.
    gone(1);
    world.pass(SECOND, [&mut copy]);
    world.left(3, 3);
    gone(3);
    for _ in 0..2 {
        world.pass(LOOK, [&mut copy]);
    }
    assert!(copy.held().contains(&(Some(1), 1)), "it was taken up");
}

/// The `n`th of many ledgers, by the store's order.
fn one_of_many(n: u32) -> Cover {
    let mut root = [0; 16];
    root[..4].copy_from_slice(&n.to_be_bytes());
    Cover {
        root: Some(Uuid::from_bytes(root)),
        ..ledger(0)
    }
}

/// Why (BUS-FEED-007, rulings 727 and 728): a look reads 256 streams. If those can never be
/// sent, and it began with them each time, it would never come to what a dead copy left behind
/// them; nor would it if it took them for an outage, in which it does nothing. The streams of
/// one that sends hold it up as little.
#[test]
fn streams_that_cannot_be_sent_keep_no_look_from_those_behind_them() {
    let world = World::new();
    let mut copy = world.copy();
    world.broker.never_takes([0]);
    for n in 0..512 {
        let told = saved_on(&world.store, &one_of_many(n), 1, None);
        copy.publisher.told(told);
    }
    copy.run();
    // The broker is there: it takes what it can.
    world.commit(&copy, 255, 2);
    copy.run();
    drop(saved_on(&world.store, &one_of_many(512), 2, None));
    let sent = || {
        locked(&world.broker.0)
            .taken
            .contains(&(one_of_many(512), 1))
    };
    for look in 1..=6 {
        assert!(!sent(), "before the page's second look, {look}");
        world.pass(LOOK, [&mut copy]);
    }
    assert!(sent(), "twice for each page of 256");
}

/// Why: behind the last page the looks begin anew. What is left later in front of where they
/// are would wait for the next start.
#[test]
fn a_look_begins_anew_behind_the_last_stream() {
    let world = World::new();
    let mut copy = world.copy();
    world.broker.never_takes([0]);
    for n in 1..=300 {
        let told = saved_on(&world.store, &one_of_many(n), 1, None);
        copy.publisher.told(told);
    }
    copy.run();
    world.commit(&copy, 255, 2);
    copy.run();
    for _ in 0..3 {
        world.pass(LOOK, [&mut copy]);
    }
    drop(saved_on(&world.store, &one_of_many(0), 2, None));
    for _ in 0..3 {
        world.pass(LOOK, [&mut copy]);
    }
    let taken = &locked(&world.broker.0).taken;
    assert!(taken.contains(&(one_of_many(0), 1)));
}

/// Why: a host whose time does not pass has every sleep end at once. A look every ten seconds of
/// that would read the store without end.
#[test]
fn a_time_that_does_not_pass_has_no_second_look() {
    let world = World::new();
    let mut copy = world.copy_on(Arc::new(Inert));
    copy.run();
    // The dispatcher and the instance.
    assert_eq!(copy.pool.live(), 2);
    world.commit(&copy, 1, 1);
    copy.run();
    assert_eq!(world.broker.taken_of(1), [0]);
}

/// Why: a host closes the store once the stop is over. Nothing may read it then, and what is not
/// sent is the next start's.
#[test]
fn a_stop_ends_the_start_the_look_and_every_task() {
    let world = World::new();
    world.left(1, 1);
    let (_open, hangs) = oneshot::channel::<()>();
    world.store.hold_outbox_read(async move {
        let _ = hangs.await;
    });
    let mut copy = world.copy();
    copy.run();
    let stopped = copy.pool.spawn_watched(copy.publisher.stop());
    copy.pool.run_until_stalled();
    assert_eq!(stopped.take(), Some(0), "it had not come to know of any");
    assert_eq!(copy.pool.live(), 0);
    assert_eq!(world.waiting(1), [0]);
}
