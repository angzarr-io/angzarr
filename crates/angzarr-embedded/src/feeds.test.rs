//! Why: a handler may be in another process than its aggregate, or have copies that
//! share a broker's events. Its positions and dead letters are its own, the events the
//! other's; and whatever dies, is lost or comes twice, each event is handled once.
//!
//! Two processes, each a [`World`]: `there` has the bank and publishes, `here` has the
//! policy of it. The broker between them is in memory. The clock is tokio's, stopped.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, AnyFeed, Brought, Feed, Feeds, Notice, StreamKey};
use angzarr_bus::Publish as _;
use angzarr_bus::Scope;
use angzarr_ports::faulty::{At, Fault};
use angzarr_ports::metrics::Recorder;

use angzarr_ports::{
    BoxFuture, Cause, EventRead, Head, RuntimeStore as _, Slice, Store as _, StoreError, StreamRef,
    Suspended, Suspension,
};
use angzarr_proto_transport_distributed::v1 as wire;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;
use coded_diagnostic::Report;
use tokio::sync::Notify;

use super::direct_tests::{
    aggregate, does, message, notes, Desk, Does, Fails, Live, OfDesk, Rule, World, HOUR,
};
use crate::angzarr_router::error::{Code, CodedError};
use crate::angzarr_router::{cpb, Deadline};
use crate::event_handler::tests::Clock;
use crate::event_handlers::EventHandlers;
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::Declares as _;
use crate::toys::{at, cover, position, BrokerDown};
use crate::v1::{
    component_descriptor, CommandBook, ComponentDescriptor, ComponentKind as Kind, Cover,
    DeleteStreamRequest, EventBook, EventPage, ReactorDescriptor, ReadinessCondition,
    ReferenceBook, UpcastRule, UpcasterDescriptor,
};
use crate::{Letter, Misconfigured, Registry, Remote, Settings, UpcasterDescription};
use angzarr_ports::trace::{taken, OpenTelemetry, TraceContext, HANDLER, SEQUENCE};
use coded_diagnostic::Diagnostic as _;
use tracing::Instrument as _;

/// The policy here of the bank there.
pub(super) const POLICY: &str = "BankToStock";

/// A broker in memory: it keeps every event, and brings each to one connection of
/// each consumer until it is answered.
#[derive(Clone, Default)]
pub(super) struct Broker(Arc<(Mutex<Held>, Notify)>);

#[derive(Default)]
struct Held {
    log: Vec<(Cover, EventPage)>,
    /// The trace beside each.
    traces: Vec<Option<Arc<TraceContext>>>,
    /// Of each consumer, what waits, by its place in the log.
    waiting: BTreeMap<String, VecDeque<usize>>,
    /// Of each consumer, what a connection was brought and has not answered.
    out: Vec<(String, usize)>,
    /// So many connections are refused first.
    refuses: usize,
    opened: usize,
    /// The connections up to this one are broken.
    broken: usize,
    /// Every event is brought so many times over.
    copies: usize,
    /// Each time to another connection.
    apart: bool,
    /// What each connection was brought.
    brought: std::collections::BTreeSet<(usize, usize)>,
}

impl Held {
    /// The next event that waits for `consumer`, for its connection `nth`.
    fn next(&mut self, consumer: &str, nth: usize) -> Option<usize> {
        let waiting = self.waiting.get_mut(consumer).unwrap();
        let brought = |event: &usize| self.apart && self.brought.contains(&(nth, *event));
        let at = waiting.iter().position(|event| !brought(event))?;
        let event = waiting.remove(at)?;
        self.brought.insert((nth, event));
        Some(event)
    }
}

impl Broker {
    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.0 .0.lock().unwrap()
    }

    /// Every connection breaks: what it had not answered is another's.
    pub(super) fn breaks(&self) {
        let mut held = self.held();
        held.broken = held.opened;
        // They wait in the order that they came in.
        for (consumer, nth) in std::mem::take(&mut held.out).into_iter().rev() {
            held.waiting.entry(consumer).or_default().push_front(nth);
        }
        drop(held);
        self.0 .1.notify_waiters();
    }

    /// Every event is brought so many `times` from now on.
    pub(super) fn brings_each(&self, times: usize) {
        self.held().copies = times;
    }

    /// As [`Broker::brings_each`], each time to another connection.
    pub(super) fn brings_each_to_another(&self, times: usize) {
        let mut held = self.held();
        (held.copies, held.apart) = (times, true);
    }

    /// Whether as many connections were opened.
    pub(super) fn opened(&self, connections: usize) -> bool {
        self.held().opened >= connections
    }

    /// Whether `consumer` was opened, and has answered everything.
    pub(super) fn owes_nothing(&self, consumer: &str) -> bool {
        let held = self.held();
        let waiting = held.waiting.get(consumer);
        let out = held.out.iter().any(|(of, _)| of == consumer);
        waiting.is_some_and(VecDeque::is_empty) && !out
    }

    /// Until `consumer` has answered everything.
    pub(super) async fn is_empty_for(&self, consumer: &str) {
        let empty = async {
            while !self.owes_nothing(consumer) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let empty = tokio::time::timeout(HOUR, empty).await;
        empty.expect("everything is answered");
    }
}

impl angzarr_bus::Publish for Broker {
    type Error = BrokerDown;

    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), BrokerDown> {
        let trace = taken();
        let mut held = self.held();
        let copies = held.copies.max(1);
        for page in pages {
            let nth = held.log.len();
            held.traces.push(trace.clone());
            held.log.push((stream.clone(), page.clone()));
            for waiting in held.waiting.values_mut() {
                waiting.extend(std::iter::repeat_n(nth, copies));
            }
        }
        drop(held);
        self.0 .1.notify_waiters();
        Ok(())
    }
}

impl Feeds for Broker {
    fn is_a_broker(&self) -> bool {
        true
    }

    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        _: Arc<dyn crate::Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        assert_eq!(
            scope,
            &Scope::aggregate("bank"),
            "what is read, and no more"
        );
        let mut held = self.held();
        if held.refuses > 0 {
            held.refuses -= 1;
            let refused = Report::of(&BrokerDown::at(0));
            return Box::pin(std::future::ready(Err(refused)));
        }
        held.opened += 1;
        let all = (0..held.log.len()).collect();
        held.waiting.entry(component.to_string()).or_insert(all);
        let connection = Connection {
            broker: self.clone(),
            consumer: component.to_string(),
            nth: held.opened,
        };
        Box::pin(std::future::ready(Ok(AnyFeed::new(connection))))
    }
}

/// A consumer's connection, the `nth` that the broker opened.
struct Connection {
    broker: Broker,
    consumer: String,
    nth: usize,
}

impl Feed for Connection {
    type Ticket = usize;
    type Error = BrokerDown;

    async fn next(&self) -> Result<Brought<usize>, BrokerDown> {
        loop {
            let told = self.broker.0 .1.notified();
            {
                let mut held = self.broker.held();
                if self.nth <= held.broken {
                    return Err(BrokerDown::at(0));
                }
                let next = held.next(&self.consumer, self.nth);
                if let Some(nth) = next {
                    held.out.push((self.consumer.clone(), nth));
                    let (stream, page) = held.log[nth].clone();
                    return Ok(Brought::Notice(Notice {
                        stream: StreamKey::try_from(&stream).unwrap(),
                        head: page.plain_sequence() + 1,
                        pages: vec![page],
                        trace: held.traces[nth].clone(),
                        redelivered: false,
                        ticket: Some(nth),
                    }));
                }
            }
            told.await;
        }
    }

    async fn answer(&self, ticket: usize, answer: Answer) -> Result<(), BrokerDown> {
        let mut held = self.broker.held();
        if self.nth <= held.broken {
            return Err(BrokerDown::at(0));
        }
        let of = (self.consumer.clone(), ticket);
        let out = held.out.iter().position(|one| one == &of);
        let after = match answer {
            Answer::Again(after) => after,
            Answer::Left => angzarr_ports::SignedDuration::ZERO,
            Answer::Done => {
                held.out.remove(out.expect("brought"));
                return Ok(());
            }
        };
        drop(held);
        let (broker, nth) = (self.broker.clone(), self.nth);
        tokio::spawn(async move {
            tokio::time::sleep(after.unsigned_abs()).await;
            let mut held = broker.held();
            // Broken meanwhile, it waits already.
            if nth <= held.broken {
                return;
            }
            let out = held.out.iter().position(|one| one == &of);
            held.out.remove(out.expect("brought"));
            held.waiting.get_mut(&of.0).unwrap().push_back(of.1);
            held.brought.retain(|(_, event)| *event != of.1);
            drop(held);
            broker.0 .1.notify_waiters();
        });
        Ok(())
    }
}

/// The coordinator of another process, as this one's reaches it.
struct Process(Arc<World>);

impl wire::CommandHandlerCoordinatorService for Process {
    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<wire::CommandResult, CodedError>> {
        unreachable!("nothing here commands the bank")
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        _: Deadline,
    ) -> BoxFuture<'a, Result<wire::Accepted, CodedError>> {
        Box::pin(async move {
            let world = &self.0;
            let recorded = world
                .kernel
                .record_any(&*world.store, book.clone(), at(5000));
            let recorded = recorded.await.expect("recorded");
            Ok(wire::Accepted {
                events: None,
                delivery: recorded.delivery().into(),
            })
        })
    }

    crate::toys::never_called! {
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
    }
}

/// The process that has the bank, putting its events on `broker`.
pub(super) fn there(broker: &Broker) -> Arc<World> {
    let mut banks = Registry::new();
    let bank = OfDesk(Arc::new(Desk::default()));
    let added = banks.command_handler("bank", bank, aggregate("bank", None));
    added.expect("registered");
    let to = Arc::new(broker.clone());
    let set = |settings: Settings| settings.publish_to(to).traces(Arc::new(OpenTelemetry));
    Arc::new(World::set(banks, 0, [], set))
}

/// A process that has `rule`, of the bank of `there`, fed by `broker`.
fn here(there: &Arc<World>, broker: &Broker, rule: Rule) -> World {
    here_trying(0, there, broker, rule)
}

fn here_trying(retries: u32, there: &Arc<World>, broker: &Broker, rule: Rule) -> World {
    here_reading(Arc::clone(&there.store), retries, there, broker, rule)
}

/// [`here_trying`], the bank's events read as `events` gives them.
fn here_reading(
    events: impl EventRead + 'static,
    retries: u32,
    there: &Arc<World>,
    broker: &Broker,
    rule: Rule,
) -> World {
    here_set(events, retries, (there, broker), rule, |settings| settings)
}

/// [`here_reading`], its platform setting what `set` does too.
fn here_set(
    events: impl EventRead + 'static,
    retries: u32,
    (there, broker): (&Arc<World>, &Broker),
    rule: Rule,
    set: impl FnOnce(Settings) -> Settings,
) -> World {
    let remote = Remote::new(Process(Arc::clone(there))).events(events);
    let mut registry = Registry::new();
    registry.remote("bank", remote).expect("registered");
    let feeds = Arc::new(broker.clone());
    let set = |settings: Settings| {
        let settings = set(settings.fed_by(&["bank"], feeds));
        settings.traces(Arc::new(OpenTelemetry))
    };
    World::set(registry, retries, [rule], set)
}

/// The next sequence of the bank `n` that the policy has yet to handle, by its store.
fn stands_at(world: &World, n: u128) -> u64 {
    position(world.store.inner(), POLICY, &cover("bank", n))
}

fn noting() -> Rule {
    Rule::new((POLICY, "bank"), |value, _| vec![notes("stock", 7, value)])
}

/// `broker` has brought everything that `there` published, and `live` is done with it.
async fn all_handled(there: &Live, broker: &Broker, here: &Live) {
    there.quiet().await;
    broker.is_empty_for(POLICY).await;
    here.quiet().await;
}

/// Why: that the handler is elsewhere must show nowhere: its events come in order,
/// what it sends goes out, and its positions are in its own store, not the bank's.
#[tokio::test(start_paused = true)]
async fn a_policy_handles_the_events_of_an_aggregate_in_another_process() {
    let broker = Broker::default();
    let there = there(&broker);
    let here = here(&there, &broker, noting());
    let (banks, live) = (there.started().await, here.started().await);
    for value in [10, 11, 12] {
        there.records("bank", 3, value).await;
    }
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.recorded("stock", 7), [10, 11, 12]);
    assert_eq!(stands_at(&here, 3), 3);
    assert_eq!(stands_at(&there, 3), 0, "nothing of it is the bank's");
    assert_eq!(here.recorded("bank", 3), [0; 0], "nor the events its own");
    let ready = here.kernel.component_readiness(&*here.store, POLICY).await;
    assert_eq!(ready.unwrap().conditions, [0; 0]);
}

/// Why (MANAGE-TRACE-001, MANAGE-TRACE-002): who follows a request must not lose it where
/// a broker takes it to another program: not at the publisher, which sends it long after
/// the command is answered. An event that was missed is read in the trace of the one that
/// showed the gap.
#[tokio::test(start_paused = true)]
async fn a_command_and_its_event_in_another_process_are_one_trace() {
    let traced = crate::traced::Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let broker = Broker::default();
    let there = there(&broker);
    let records = async |caller: &'static str, value| {
        let caller = tracing::info_span!("caller", name = caller);
        there.records("bank", 3, value).instrument(caller).await;
    };
    let banks = there.started().await;
    records("missed", 10).await;
    banks.quiet().await;
    // It keeps nothing for a handler that it does not know yet.
    broker.held().log.clear();
    broker.held().traces.clear();
    let here = here(&there, &broker, noting());
    let live = here.started().await;
    records("first", 11).await;
    records("second", 12).await;
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.asked(POLICY), [10, 11, 12]);

    let callers = traced.named("caller");
    let of = |name: &str| {
        let caller = callers.iter().find(|caller| caller.field("name") == name);
        caller.expect("a caller").trace
    };
    let events = traced.named("event").into_iter();
    let mut events: Vec<_> = events
        .filter(|event| event.field(HANDLER) == POLICY)
        .map(|event| {
            (
                event.field(SEQUENCE).to_string(),
                event.trace,
                event.from_text,
            )
        })
        .collect();
    events.sort_by(|one, other| one.0.cmp(&other.0));
    let expected = [("0", "first"), ("1", "first"), ("2", "second")];
    let expected = expected.map(|(sequence, caller)| (sequence.to_string(), of(caller), true));
    assert_eq!(events, expected);
    let read = traced.named("load_missed");
    assert_eq!(read.len(), 1, "the one that was missed: {read:?}");
    assert_eq!(read[0].trace, of("first"));
}

/// Why (rulings 442, C-1453): what a handler missed is read from the store that has it,
/// once a later event shows the gap, or an operator asks; his catch-up of all that is
/// behind finds the streams there too.
#[tokio::test(start_paused = true)]
async fn what_was_missed_is_read_from_the_process_that_has_it() {
    let broker = Broker::default();
    let there = there(&broker);
    let banks = there.started().await;
    for value in [10, 11] {
        there.records("bank", 3, value).await;
    }
    there.records("bank", 4, 20).await;
    banks.quiet().await;
    // It keeps nothing for a handler that it does not know yet.
    broker.held().log.clear();
    let here = here(&there, &broker, noting());
    let live = here.started().await;
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.asked(POLICY), [0; 0], "a start asks for nothing");
    // The first word of the stream is of its last event.
    there.records("bank", 3, 12).await;
    banks.quiet().await;
    broker.is_empty_for(POLICY).await;
    assert_eq!(here.asked(POLICY), [10, 11, 12]);

    let behind = crate::toys::Scope::Behind(wire::CatchUpBehind { aggregate: None });
    let caught = here.kernel.catch_up(&*here.store, POLICY, behind);
    let caught = crate::testing::to_end(caught).await.expect("answered");
    let caught: Vec<_> = (caught.iter())
        .map(|one| (one.cover.clone().unwrap(), one.outcome()))
        .collect();
    assert_eq!(caught, [(cover("bank", 4), CatchUpOutcome::CaughtUp)]);
    assert_eq!(here.asked(POLICY), [10, 11, 12, 20]);
}

/// Why (rulings 528, 607): the process dies once the refusal is compensated and before
/// the position is saved, and the event comes again as if it were new. The bank's stream,
/// in the other process, is where the compensation is: not asked there, the stock would
/// take the command now, and the hold and its decline both stand.
#[tokio::test(start_paused = true)]
async fn a_compensation_is_looked_for_where_the_aggregate_is() {
    // Beside it, a stream with more events than one read brings.
    for later in [0_u64, 100] {
        let told = Arc::new(AtomicUsize::new(0));
        let heard = Arc::clone(&told);
        let rule = Rule::new((POLICY, "bank"), |value, _| match value {
            10 => vec![does("stock", 7, value)],
            _ => Vec::new(),
        });
        let gate = Arc::new(Notify::new());
        let rule = rule.sending("test.bank.v1.Note").working_until(&gate);
        let rule = rule.refused(move |_| {
            heard.fetch_add(1, Ordering::SeqCst);
            Some(message("bank", "Note", 99))
        });
        let broker = Broker::default();
        let there = there(&broker);
        let here = here(&there, &broker, rule);
        here.desk.answers(&cover("stock", 7), [Does::Refuses]);
        let (banks, live) = (there.started().await, here.started().await);
        // That it compensates is noted, and then nothing is written here: not the position.
        let away = std::iter::repeat_n(Fault::Unavailable, 99);
        here.store.fail([Fault::Sound].into_iter().chain(away));
        there.records("bank", 3, 10).await;
        for value in 0..later {
            there.records("bank", 3, 1000 + value).await;
        }
        gate.notify_one();
        banks.quiet().await;
        live.stuck().await;
        assert_eq!(there.recorded("bank", 3).last(), Some(&99), "compensated");
        assert_eq!(stands_at(&here, 3), 0, "and nothing says so");
        live.crash().await;
        broker.breaks();
        here.store.fail([]);

        let live = here.started().await;
        all_handled(&banks, &broker, &live).await;
        assert_eq!(here.desk.reached(&cover("stock", 7)).len(), 1, "sent once");
        assert_eq!(told.load(Ordering::SeqCst), 1, "told once");
        assert_eq!(here.recorded("stock", 7), [0; 0]);
        assert_eq!(stands_at(&here, 3), later + 2);
        assert_eq!(here.letters(), []);
    }
}

/// Why: a crash after the policy's message is taken and before its position is saved
/// brings the event again. Its message goes out under the same id, so the target has it
/// once; and the event is not lost, though the broker's connection went with it.
#[tokio::test(start_paused = true)]
async fn a_crash_between_the_send_and_the_position_loses_and_doubles_nothing() {
    let broker = Broker::default();
    let there = there(&broker);
    let here = here(&there, &broker, noting());
    let (banks, live) = (there.started().await, here.started().await);
    let mut faults = vec![Fault::Sound];
    faults.extend(std::iter::repeat_n(Fault::Unavailable, 99));
    here.store.fail(faults);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    live.stuck().await;
    assert_eq!(here.recorded("stock", 7), [10], "sent");
    assert_eq!(stands_at(&here, 3), 0, "and not saved");
    live.crash().await;
    broker.breaks();
    here.store.fail([]);

    let live = here.started().await;
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.recorded("stock", 7), [10], "once");
    assert_eq!(stands_at(&here, 3), 1);
}

/// Why (ruling 607): two copies of a handler share one store, and a broker may give one
/// event to both. Each write of a position is conditional on the one that it read, so
/// the one that comes second drops its work: nothing is doubled, and no failure is told.
#[tokio::test(start_paused = true)]
async fn of_two_copies_that_have_one_event_the_second_drops_its_work() {
    let broker = Broker::default();
    broker.brings_each(2);
    let there = there(&broker);
    let gates = [(); 2].map(|()| Arc::new(Notify::new()));
    let copy = |gate| here(&there, &broker, noting().working_until(gate));
    let [one, other] = [copy(&gates[0]), copy(&gates[1])];
    let banks = there.started().await;
    let (live, second) = (one.started().await, other.started_over(&one.store).await);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let asked = [&one, &other].map(|copy| copy.asked(POLICY));
    assert_eq!(asked, [[10], [10]], "both are at it");
    gates.iter().for_each(|gate| gate.notify_one());
    there.records("bank", 3, 11).await;
    all_handled(&banks, &broker, &live).await;
    second.quiet().await;
    assert_eq!(one.recorded("stock", 7), [10, 11]);
    assert_eq!(stands_at(&one, 3), 2);
    for copy in [&one, &other] {
        assert_eq!(copy.letters(), []);
        assert_eq!(copy.alerts(), 0);
    }
}

/// Why: an event that a handler cannot handle stops its own stream. The broker's
/// messages of it wait, and those of every other stream must go on coming.
#[tokio::test(start_paused = true)]
async fn a_stopped_stream_holds_up_no_other_of_the_feed() {
    let broker = Broker::default();
    let there = there(&broker);
    let fails = std::iter::repeat_n(Fails::With(Code::Internal, "BROKEN"), 1);
    let here = here(&there, &broker, noting().failing(fails));
    let (banks, live) = (there.started().await, here.started().await);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    live.quiet().await;
    assert_eq!(here.letter(), (0, "BROKEN".to_string(), 1));
    for n in 4..=6 {
        there.records("bank", n, n as u64).await;
    }
    banks.quiet().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    live.quiet().await;
    for n in 4..=6 {
        assert_eq!(stands_at(&here, n), 1, "{n}");
    }
    assert_eq!(stands_at(&here, 3), 0, "it is not passed over");
}

/// The banks' store, whose process cannot give the first event of bank 3 in the form
/// that it has now, until it can.
struct Withholding {
    store: Arc<FaultyStore<MemoryStore>>,
    withholds: Arc<AtomicBool>,
}

impl EventRead for Withholding {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let withheld = stream.to_cover() == cover("bank", 3) && from == 0;
        if withheld && self.withholds.load(Ordering::SeqCst) {
            return Err(StoreError::Unreadable {
                stream: Box::new(stream.to_cover()),
                sequence: 0,
                reason: Cause::new("test-old-form", []),
            });
        }
        self.store.read(stream, from, to).await
    }

    async fn head(&self, _: StreamRef<'_>) -> Result<Head, StoreError> {
        unreachable!("a listing of its whole aggregate, for each stream")
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.store.covers(aggregate).await
    }
}

/// Why (C-1519): the process that has an event cannot translate it, and no waiting mends
/// that. Held as if that process were away, the stream would wait for ever and nobody be
/// told of an event to look at. It is the event's failure, of its stream alone, and
/// passes as any does once the event can be given.
#[tokio::test(start_paused = true)]
async fn an_event_that_its_process_cannot_give_is_the_handlers_failure_at_it() {
    let broker = Broker::default();
    let there = there(&broker);
    let withholds = Arc::new(AtomicBool::new(true));
    let events = Withholding {
        store: Arc::clone(&there.store),
        withholds: Arc::clone(&withholds),
    };
    let here = here_reading(events, 0, &there, &broker, noting());
    for n in [3, 4] {
        for value in [10 * n as u64, 10 * n as u64 + 1] {
            there.records("bank", n, value).await;
        }
    }
    let live = here.started().await;
    let behind = crate::toys::Scope::Behind(wire::CatchUpBehind { aggregate: None });
    let caught = here.kernel.catch_up(&*here.store, POLICY, behind);
    let caught = crate::testing::to_end(caught).await.expect("answered");
    let caught: Vec<_> = caught.iter().map(|one| one.outcome()).collect();
    assert_eq!(caught, [CatchUpOutcome::Failed, CatchUpOutcome::CaughtUp]);
    let (sequence, code, failures) = here.letter();
    assert_eq!((sequence, failures), (0, 1));
    assert_eq!(code, "angzarr-embedded-unreadable");
    assert_eq!(
        here.asked(POLICY),
        [40, 41],
        "the other bank's, and none of its"
    );

    withholds.store(false, Ordering::SeqCst);
    let banks = there.started().await;
    there.records("bank", 3, 32).await;
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.asked(POLICY), [40, 41, 30, 31, 32]);
    assert_eq!(here.letters(), []);
}

/// The bank `n` deleted by the process that has it.
pub(super) async fn deleted(there: &World, n: u128) {
    let request = DeleteStreamRequest {
        stream: Some(cover("bank", n)),
        request_id: Some(crate::toys::another_id()),
        ..DeleteStreamRequest::default()
    };
    let deleted = there.kernel.delete_stream(&*there.store, &request).await;
    deleted.expect("deleted");
}

/// The policy suspended on the bank `n`.
async fn suspends(here: &World, n: u128) {
    let whole = cover("bank", n);
    let whole = angzarr_ports::StreamRef::try_from(&whole).unwrap();
    let suspension = Suspended {
        suspension: Suspension::of_stream(whole, POLICY),
        since: at(1),
    };
    let runtime = here.store.inner().runtime_store();
    runtime.suspend(&suspension).await.expect("suspended");
}

/// Always failing for good, on a delete too.
fn failing() -> Rule {
    let fails = std::iter::repeat_n(Fails::With(Code::Internal, "BROKEN"), 99);
    noting().failing(fails)
}

/// Why (ruling 682): a delete is of everything that angzarr holds of the stream, and
/// this store, which has a dead letter with the event in it, hears of it by the event
/// alone. It must go though the handler fails on the delete as on all else, and though it
/// is suspended and is handed nothing.
#[tokio::test(start_paused = true)]
async fn a_delete_elsewhere_wipes_what_is_kept_here_of_the_stream() {
    for suspended in [false, true] {
        let broker = Broker::default();
        let there = there(&broker);
        let here = here(&there, &broker, failing());
        let (banks, live) = (there.started().await, here.started().await);
        for n in [3, 4] {
            there.records("bank", n, 10).await;
            banks.quiet().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
            live.quiet().await;
        }
        assert_eq!(here.letters().len(), 2);
        if suspended {
            suspends(&here, 3).await;
        }
        deleted(&there, 3).await;
        banks.quiet().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        live.quiet().await;

        let left = here.letters().into_iter().map(|letter| {
            let stream = letter.stream.clone();
            (stream, letter.event.plain_sequence())
        });
        let other = (cover("bank", 4), 0);
        match suspended {
            true => assert_eq!(left.collect::<Vec<_>>(), [other]),
            // What it failed on is the delete, which has nothing of the event.
            false => {
                let mut left: Vec<_> = left.collect();
                left.sort_by_key(|(_, sequence)| *sequence);
                assert_eq!(left, [other, (cover("bank", 3), 1)]);
            }
        }
        assert_eq!(stands_at(&here, 3), 1, "at the delete");
    }
}

/// The banks' store as another process gives it: the list of its streams names no
/// deleted one (C-1220).
struct Listing(Arc<FaultyStore<MemoryStore>>);

impl EventRead for Listing {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.0.read(stream, from, to).await
    }

    async fn head(&self, _: StreamRef<'_>) -> Result<Head, StoreError> {
        unreachable!("a listing of its whole aggregate, for each stream")
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let mut named = Vec::new();
        for cover in self.0.covers(aggregate).await? {
            let pages = self.0.read(StreamRef::try_from(&cover)?, 0, None).await?;
            if !(pages.pages.last()).is_some_and(angzarr_ports::tombstone::is) {
                named.push(cover);
            }
        }
        Ok(named)
    }
}

/// Why (MANAGE-BACKFILL, STORE-DELETE-001): the broker lost the word of a delete, or kept
/// it for less time than the handler was away. A deleted stream has no next event to show
/// the gap, so only the operator's backfill is left to find it. Until it does, the deleted
/// event stays in a dead letter here, though the handler has no position on the stream; or
/// the handler, which has one and no dead letter, keeps what it made of the event.
#[tokio::test(start_paused = true)]
async fn a_backfill_of_all_finds_a_stream_that_was_deleted_elsewhere() {
    let whole = [None, Some("bank".to_string())];
    let cases = whole.map(|aggregate| [(aggregate.clone(), true), (aggregate, false)]);
    for (aggregate, fails) in cases.into_iter().flatten() {
        let broker = Broker::default();
        let there = there(&broker);
        let events = Listing(Arc::clone(&there.store));
        let rule = if fails { failing() } else { noting() };
        let here = here_reading(events, 0, &there, &broker, rule);
        let (banks, live) = (there.started().await, here.started().await);
        there.records("bank", 3, 10).await;
        banks.quiet().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        live.quiet().await;
        let kept = || {
            let letters = here.letters();
            let sequences = letters.iter().map(|letter| letter.event.plain_sequence());
            (stands_at(&here, 3), sequences.collect::<Vec<_>>())
        };
        let before = if fails { (0, vec![0]) } else { (1, vec![]) };
        assert_eq!(kept(), before, "of the event");
        // Nothing brings the word of the delete.
        banks.crash().await;
        deleted(&there, 3).await;

        let behind = crate::toys::Scope::Behind(wire::CatchUpBehind { aggregate });
        let caught = here.kernel.catch_up(&*here.store, POLICY, behind);
        let caught = crate::testing::to_end(caught).await.expect("answered");
        let found: Vec<_> = caught.iter().map(|one| one.cover.clone()).collect();
        assert_eq!(found, [Some(cover("bank", 3))]);
        // What it fails on now is the delete, which has nothing of the event.
        let after = if fails { (1, vec![1]) } else { (2, vec![]) };
        assert_eq!(kept(), after, "of the delete");
    }
}

/// Why (ruling 682, STORE-DELETE-001): a dead letter of an event that the handler went on
/// past has the event in it as any other has, and no position that moves takes it. It goes
/// with the word of the delete, though the handler is suspended and handed nothing.
#[tokio::test(start_paused = true)]
async fn a_delete_elsewhere_takes_the_dead_letters_that_are_behind_here() {
    for suspended in [false, true] {
        let broker = Broker::default();
        let there = there(&broker);
        let rule = Rule::new((POLICY, "bank"), |value, _| match value {
            10 => vec![notes("stock", 7, value)],
            _ => Vec::new(),
        });
        let here = here(&there, &broker, rule);
        let over = Does::Fails(Code::FailedPrecondition, "ANGZARR_REASON_STREAM_ENDED");
        here.desk.answers(&cover("stock", 7), [over; 9]);
        let (banks, live) = (there.started().await, here.started().await);
        for n in [3, 4] {
            for value in [10, 11] {
                there.records("bank", n, value).await;
            }
        }
        all_handled(&banks, &broker, &live).await;
        let behind = |letter: &Letter| (letter.stream.clone(), letter.behind);
        let both = [(cover("bank", 3), true), (cover("bank", 4), true)];
        let mut left: Vec<_> = here.letters().iter().map(behind).collect();
        left.sort_by_key(|(stream, _)| *stream != both[0].0);
        assert_eq!(left, both);
        assert_eq!(stands_at(&here, 3), 2, "it went on");
        if suspended {
            suspends(&here, 3).await;
        }
        deleted(&there, 3).await;
        banks.quiet().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        live.quiet().await;
        let left: Vec<_> = here.letters().iter().map(behind).collect();
        assert_eq!(left, both[1..], "suspended: {suspended}");
    }
}

/// Why (ruling 682): the delete is made while the handler is writing its dead letter,
/// before this process can have heard of it. The letter lands, and must not outlive
/// the word of the delete.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_written_as_the_stream_is_deleted_elsewhere_goes_too() {
    let broker = Broker::default();
    let there = there(&broker);
    let here = here(&there, &broker, failing());
    let kept = Arc::new(AtomicUsize::new(0));
    let (deleting, keeps) = (Arc::clone(&there), Arc::clone(&kept));
    here.store.before_nth(At::Write, 1, move |_| {
        keeps.fetch_add(1, Ordering::SeqCst);
        let deleting = Box::pin(deleted(&deleting, 3));
        futures_util::FutureExt::now_or_never(deleting).expect("at once");
    });
    let (banks, live) = (there.started().await, here.started().await);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    live.quiet().await;
    assert_eq!(kept.load(Ordering::SeqCst), 1, "one was written");
    let (sequence, ..) = here.letter();
    assert_eq!(sequence, 1, "of the delete, and none of the event");
    assert_eq!(stands_at(&here, 3), 1);
}

/// Why (rulings 607, 682): one copy is at an event as another hears that its stream is
/// deleted. What the first keeps after that would never be wiped: nobody hears of the
/// delete again.
#[tokio::test(start_paused = true)]
async fn no_copy_keeps_a_dead_letter_of_a_stream_that_another_heard_deleted() {
    let (broker, others) = (Broker::default(), Broker::default());
    let there = there(&broker);
    let gate = Arc::new(Notify::new());
    let once = [Fails::With(Code::Internal, "BROKEN")];
    let late = here(&there, &broker, noting().failing(once).working_until(&gate));
    let quick = here(&there, &others, noting());
    let (banks, live) = (there.started().await, late.started().await);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(late.asked(POLICY), [10], "at it");
    // The broker goes, and only the other copy hears of the delete.
    banks.crash().await;
    deleted(&there, 3).await;
    let second = quick.started_over(&late.store).await;
    let tombstone = crate::toys::pages(there.store.inner(), &cover("bank", 3));
    (others.publish(&cover("bank", 3), &tombstone).await).expect("published");
    others.is_empty_for(POLICY).await;
    second.quiet().await;
    assert_eq!(stands_at(&late, 3), 2, "the other copy is past the delete");

    gate.notify_one();
    broker.is_empty_for(POLICY).await;
    live.quiet().await;
    assert_eq!(late.letters(), []);
    assert_eq!(late.recorded("stock", 7), [u64::MAX], "the delete, once");
}

/// Why (C-1452, C-1520): a connection that is down is nobody's failure to handle an
/// event: it is made again however often it takes, an operator hears of it once it is
/// no blip, and may ask whether it is down.
#[tokio::test(start_paused = true)]
async fn a_connection_is_made_again_until_it_stands_and_told_of_each_time() {
    let broker = Broker::default();
    broker.held().refuses = 4;
    let there = there(&broker);
    let here = here_trying(2, &there, &broker, noting());
    let ready = || here.kernel.component_readiness(&*here.store, POLICY);
    let disconnected = [i32::from(ReadinessCondition::Disconnected)];
    let (banks, live) = (there.started().await, here.started().await);
    there.records("bank", 3, 10).await;
    banks.quiet().await;
    assert_eq!(ready().await.unwrap().conditions, disconnected);
    broker.is_empty_for(POLICY).await;
    live.quiet().await;
    assert_eq!(ready().await.unwrap().conditions, [0; 0]);
    let down = BrokerDown::at(0).code().to_string();
    let lost = |alert| (down.clone(), alert);
    let told = [lost(false), lost(false), lost(true), lost(true)];
    assert_eq!(here.reports.lost(), told);

    broker.breaks();
    there.records("bank", 3, 11).await;
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.recorded("stock", 7), [10, 11]);
    assert_eq!(here.reports.lost().len(), 5);
}

/// Why: a stop must not wait for a broker that is away, and leaves no connection behind
/// that takes an event nobody will handle.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_connection_whether_it_stands_or_not() {
    for refuses in [0, usize::MAX] {
        let broker = Broker::default();
        broker.held().refuses = refuses;
        let there = there(&broker);
        let here = here(&there, &broker, noting());
        let (_banks, live) = (there.started().await, here.started().await);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let stopped = tokio::time::timeout(Duration::from_secs(1), live.stops()).await;
        stopped.expect("at once");
        broker.breaks();
        tokio::time::sleep(HOUR).await;
        assert_eq!(broker.held().opened, usize::from(refuses == 0));
    }
}

/// Why: under load a broker always has more. A copy that took it all the same while it
/// stops would work until its time is up, and then be cut off in the midst of an event.
/// It finishes what it has begun, and all the rest is handled by the next copy, each
/// event once.
#[tokio::test(start_paused = true)]
async fn a_stop_finishes_what_it_has_begun_and_leaves_the_rest_to_the_next_copy() {
    const WITHIN: Duration = Duration::from_secs(20);
    let broker = Broker::default();
    let there = there(&broker);
    let gate = Arc::new(Notify::new());
    let leaves = here(&there, &broker, noting().working_until(&gate));
    let next = here(&there, &broker, noting());
    let (banks, live) = (there.started().await, leaves.started().await);
    let records = async |values: std::ops::Range<u64>| {
        for value in values {
            there.records("bank", 3, value).await;
        }
        banks.quiet().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    records(0..50).await;
    assert_eq!(leaves.asked(POLICY), [0], "at it, with the others in hand");
    let asked = tokio::time::Instant::now();
    let done = async {
        records(50..100).await;
        gate.notify_one();
    };
    tokio::join!(live.stops_within(WITHIN), done);
    assert!(asked.elapsed() < WITHIN / 2, "it waits for no more");
    assert_eq!(leaves.asked(POLICY), [0]);

    let second = next.started_over(&leaves.store).await;
    all_handled(&banks, &broker, &second).await;
    assert_eq!(leaves.recorded("stock", 7), (0..100).collect::<Vec<_>>());
    assert_eq!(next.asked(POLICY).len(), 99, "each of them once");
}

/// Why (ruling 684, [`Misconfigured::InputAggregateAbsent`]): a handler of an aggregate
/// elsewhere that nothing brings events, or whose events cannot be read, would never
/// run, or never mend a gap, and nothing would say so.
#[test]
fn a_handler_of_an_aggregate_elsewhere_starts_only_where_its_events_come_and_are_read() {
    for (read, fed) in [(true, true), (true, false), (false, true)] {
        let mut registry = Registry::new();
        let remote = Remote::new(crate::toys::Elsewhere);
        let remote = match read {
            true => remote.events(angzarr_ports::memory::MemoryStore::new()),
            false => remote,
        };
        registry.remote("bank", remote).unwrap();
        let policy = angzarr_router::policy::PolicyDispatch::new(POLICY);
        let policy = policy.on_event("bank", "test.bank.v1.Done", |_, _| Ok(Vec::new()));
        registry.dispatch_policy(policy).unwrap();
        let settings = Settings::new(registry);
        let settings = match fed {
            true => settings.fed_by(&["bank"], Arc::new(Broker::default())),
            false => settings,
        };
        let absent = Err(Misconfigured::InputAggregateAbsent {
            component: POLICY.to_string(),
            aggregate: "bank".to_string(),
        });
        let expected = if read && fed { Ok(()) } else { absent };
        assert_eq!(EventHandlers::admitted(&settings), expected, "{read} {fed}");
    }
}

// ----------------------------------------------- a handler's own upcaster

const OLD: &str = "test.bank.v1.Done";
const NEW: &str = "test.bank.v2.Done";
/// A handler of each kind.
const HANDLERS: [(&str, Kind); 3] = [
    ("policy", Kind::Policy),
    ("projector", Kind::Projector),
    ("reactor", Kind::Reactor),
];

/// A handler that keeps the stream and the type of each event that it is given.
#[derive(Clone, Default)]
struct Given(Arc<Mutex<Vec<(Cover, String)>>>);

impl Given {
    fn takes(&self, book: Option<&EventBook>) {
        let book = book.expect("events");
        let stream = book.cover.clone().expect("a cover");
        let events = book
            .pages
            .iter()
            .filter_map(crate::angzarr_router::page_event);
        let types = events.map(|event| crate::type_name(&event.type_url).to_string());
        let mut given = self.0.lock().unwrap();
        given.extend(types.map(|name| (stream.clone(), name)));
    }

    /// The types that it was given of the bank `n`.
    fn of(&self, n: u128) -> Vec<String> {
        let given = self.0.lock().unwrap();
        let of = given
            .iter()
            .filter(|(stream, _)| *stream == cover("bank", n));
        of.map(|(_, name)| name.clone()).collect()
    }
}

impl cpb::PolicyService for Given {
    fn react<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        self.takes(Some(&crate::toys::handed(request)));
        Box::pin(std::future::ready(Ok(Default::default())))
    }
}

impl cpb::ProjectorService for Given {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.takes(Some(&crate::toys::handed(request)));
        Box::pin(std::future::ready(Ok(Default::default())))
    }
}

impl cpb::ReactorService for Given {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        self.takes(request.trigger.as_ref());
        Box::pin(std::future::ready(Ok(Default::default())))
    }

    fn verdict<'a>(
        &'a self,
        _: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        let deliver = cpb::VerdictResponse {
            verdict: cpb::ReactorVerdict::Deliver.into(),
            ..Default::default()
        };
        Box::pin(std::future::ready(Ok(deliver)))
    }
}

/// An upcaster beside, which makes a [`NEW`] of whatever it is sent.
struct Upcasts;

impl cpb::UpcasterService for Upcasts {
    fn upcast<'a>(
        &'a self,
        call: &'a cpb::UpcastCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<Vec<cpb::UpcastResponse>, CodedError>> {
        let answers = call.payloads.iter().map(|sent| {
            let Some(cpb::upcast_request::Input::Event(page)) = &sent.input else {
                panic!("a handler is given events alone");
            };
            let event = crate::angzarr_router::page_event(page).expect("an event");
            let payload = crate::Any {
                type_url: format!("/{NEW}"),
                value: event.value.clone(),
            };
            cpb::UpcastResponse {
                key: page.sequence.map(cpb::upcast_response::Key::Sequence),
                payload: Some(payload),
                serialization: None,
            }
        });
        Box::pin(std::future::ready(Ok(answers.collect())))
    }
}

/// What the upcaster of `handler` says that it is.
fn upcasts(handler: &str) -> ComponentDescriptor {
    let rule = UpcastRule {
        from_type: OLD.to_string(),
        to_type: NEW.to_string(),
    };
    ComponentDescriptor {
        name: handler.to_string(),
        program_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Upcaster(UpcasterDescriptor {
            component: handler.to_string(),
            rules: vec![rule],
        })),
    }
}

/// A process that has `handler`, of the bank of `there`, fed by `broker`, with an
/// upcaster of its own that has not said yet what it is.
fn upcasting(
    there: &Arc<World>,
    broker: &Broker,
    (handler, kind): (&str, Kind),
) -> (World, Given, UpcasterDescription) {
    let given = Given::default();
    let mut registry = Registry::new();
    let remote = Remote::new(Process(Arc::clone(there))).events(Arc::clone(&there.store));
    registry.remote("bank", remote).expect("registered");
    let policy = crate::toys::policy_descriptor(handler, &["bank"], &[]);
    let added = match kind {
        Kind::Policy => registry.described_policy(policy, given.clone()),
        Kind::Projector => {
            let described = crate::toys::projector_descriptor(handler, &["bank"]);
            registry.described_projector(described, given.clone())
        }
        _ => {
            let reactor = component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec!["bank".to_string()],
                ..Default::default()
            });
            let described = ComponentDescriptor {
                kind: Some(reactor),
                ..policy
            };
            registry.reactor(described, given.clone())
        }
    };
    added.expect("registered");
    let upcaster = registry.upcast_sidecar(handler, "beside", Upcasts);
    let upcaster = upcaster.expect("registered");
    let feeds = Arc::new(broker.clone());
    let set = |settings: Settings| settings.fed_by(&["bank"], feeds);
    (World::set(registry, 0, [], set), given, upcaster)
}

/// The first event of the bank `n`, of type `name`, put on `broker`.
async fn waits(broker: &Broker, n: u128, name: &str) {
    let published = broker.publish(&cover("bank", n), &[event_of(name)]).await;
    published.expect("published");
}

/// The first event of a bank, of type `name`.
fn event_of(name: &str) -> EventPage {
    let event = crate::Any {
        type_url: format!("/{name}"),
        value: 10u64.to_be_bytes().to_vec().into(),
    };
    EventPage {
        sequence: Some(crate::v1::Sequence::at(0)),
        body: Some(crate::v1::event_page::Body::Event(event)),
        ..Default::default()
    }
}

/// C-2522. Why (434): an event was of today as it was published, and waited in the broker
/// while a release of the handler came that does not know its type any more. The handler
/// would say that it has nothing to do, and nobody would hear that it missed one.
// @spec C-2522
#[tokio::test(start_paused = true)]
async fn an_event_that_waited_over_a_release_is_given_in_its_present_form() {
    for (name, kind) in HANDLERS {
        let broker = Broker::default();
        let there = there(&broker);
        waits(&broker, 3, OLD).await;
        waits(&broker, 4, NEW).await;
        let (here, given, upcaster) = upcasting(&there, &broker, (name, kind));
        upcaster.replace(upcasts(name)).expect("sound");
        let live = here.started().await;
        broker.is_empty_for(name).await;
        live.quiet().await;
        assert_eq!(given.of(3), [NEW], "{name}");
        assert_eq!(given.of(4), [NEW], "{name}");
        assert_eq!(here.letters().len(), 0, "{name}");
    }
}

/// Why: two upcasters may stand before one handler, the aggregate's and its own. Whoever
/// is told that one is away looks for it by the name, so an answer never gives the
/// handler's name for an aggregate's, nor the other way round.
#[test]
fn an_upcaster_that_is_away_is_named_as_the_aggregates_or_as_the_handlers_own() {
    let mut registry = Registry::new();
    let bank = ComponentDescriptor {
        name: "bank-books".to_string(),
        ..aggregate("bank", None)
    };
    let desk = OfDesk(Arc::new(Desk::default()));
    let bank = registry.command_handler("bank", desk, bank);
    bank.expect("registered");
    let view = crate::toys::projector_descriptor("view", &["bank"]);
    let view = registry.described_projector(view, Given::default());
    view.expect("registered");
    let mut away = |of| (registry.upcast_sidecar(of, "beside", Upcasts)).expect("one");
    let (of_the_bank, _of_the_view) = (away("bank"), away("view"));
    let catalog = registry.catalog();
    let stream = cover("bank", 1);
    let step = catalog.open_calls().step(("view", &stream), false);
    let told = || {
        let page = event_of("test.bank.v0.Done");
        let error = crate::testing::Ready::ready(catalog.upcast_event("bank", page, &step));
        let coded = error.expect_err("away").coded("bank");
        assert_eq!(coded.key, "ANGZARR_REASON_UPCASTER_UNAVAILABLE");
        ["aggregate", "component"].map(|name| coded.args.get(name).cloned())
    };
    assert_eq!(told(), [Some("bank".to_string()), None]);
    let mut nothing = upcasts("bank-books");
    if let Some(component_descriptor::Kind::Upcaster(upcaster)) = &mut nothing.kind {
        upcaster.rules.clear();
    }
    of_the_bank.replace(nothing).expect("sound");
    assert_eq!(told(), [None, Some("view".to_string())]);
}

/// C-2523. Why (436, 453): nothing that is away makes an event fail, and a handler that
/// was given an old one would pass over it. Until its upcaster has once said what it takes
/// nobody knows what is old, so all waits; from then on its outage holds up the old alone.
// @spec C-2523
#[tokio::test(start_paused = true)]
async fn an_old_event_waits_for_the_handlers_upcaster() {
    for (name, kind) in HANDLERS {
        for was_there in [false, true] {
            let broker = Broker::default();
            let there = there(&broker);
            let (here, given, upcaster) = upcasting(&there, &broker, (name, kind));
            if was_there {
                upcaster.replace(upcasts(name)).expect("sound");
                upcaster.withdraw();
            }
            let live = here.started().await;
            waits(&broker, 3, OLD).await;
            waits(&broker, 4, NEW).await;
            tokio::time::sleep(HOUR).await;
            assert_eq!(given.of(3), [""; 0], "{name}, {was_there}");
            assert_eq!(
                given.of(4).len(),
                usize::from(was_there),
                "{name}, {was_there}"
            );
            assert_eq!(here.letters().len(), 0, "{name}, {was_there}");

            upcaster.replace(upcasts(name)).expect("sound");
            broker.is_empty_for(name).await;
            live.quiet().await;
            assert_eq!(given.of(3), [NEW], "{name}, {was_there}");
            assert_eq!(given.of(4), [NEW], "{name}, {was_there}");
        }
    }
}

/// [`Clock`], its day so many seconds after the epoch, and going on.
struct OfDay(i64, tokio::time::Instant);

impl crate::Time for OfDay {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Clock.sleep(span)
    }

    fn draw(&self) -> f64 {
        Clock.draw()
    }

    fn now(&self) -> crate::Timestamp {
        at(self.0) + self.1.elapsed()
    }

    fn steady(&self) -> Duration {
        Clock.steady()
    }
}

/// What a collection is told of [`POLICY`], once the one before it had the store read: how
/// many events wait in the store, and the age of the oldest that waits.
async fn told_of_waiting(recorder: &Recorder) -> (u64, u64) {
    recorder.waits();
    tokio::time::sleep(Duration::from_nanos(1)).await;
    let waits = recorder.waits();
    let of: Vec<_> = waits.iter().filter(|one| one.handler == POLICY).collect();
    let [wait] = of[..] else {
        panic!("one of it: {waits:?}");
    };
    (wait.entries, wait.oldest_age.as_secs())
}

/// Why (C-2606, ruling 870): nothing of a broker's is in the store, so of one stream that
/// waits for an hour, while all others get on, nobody would hear: the target works, and
/// there is no dead letter.
// @spec MANAGE-MEASURE-003
#[tokio::test(start_paused = true)]
async fn the_age_of_the_oldest_event_that_waits_is_told_behind_a_broker_too() {
    let broker = Broker::default();
    let there = there(&broker);
    let recorder = Arc::new(Recorder::new());
    let day = Arc::new(OfDay(2_000, tokio::time::Instant::now()));
    let set = |set: Settings| set.metrics(Arc::clone(&recorder) as _).time_with(day);
    let sends = |value, stream: &Cover| match *stream == cover("bank", 3) {
        true => vec![notes("stock", 7, value)],
        false => vec![notes("stock", 8, value)],
    };
    let rule = Rule::new((POLICY, "bank"), sends);
    let events = Arc::clone(&there.store);
    let here = here_set(events, 0, (&there, &broker), rule, set);
    let away = std::iter::repeat_n(Does::Away, 1000);
    here.desk.answers(&cover("stock", 7), away);
    let (banks, live) = (there.started().await, here.started().await);
    assert_eq!(told_of_waiting(&recorder).await, (0, 0), "nothing waits");
    // Recorded 690 seconds before the first moment here, and 591.
    there.records("bank", 3, 10).await;
    there.records("bank", 4, 9).await;
    banks.quiet().await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(here.recorded("stock", 8), [9], "the other stream got on");
    assert_eq!(told_of_waiting(&recorder).await, (0, 3600 + 690));

    here.desk.answers(&cover("stock", 7), []);
    all_handled(&banks, &broker, &live).await;
    assert_eq!(here.recorded("stock", 7), [10]);
    assert_eq!(told_of_waiting(&recorder).await, (0, 0));
}
