//! Several copies of one reactor behind a broker (HANDLER-ACT-002), each on a hub of
//! its own over one store: who asks, who acts, and when the next may.
//!
//! The clock is tokio's, stopped: it moves only when every task waits. Each copy has
//! one of its own that goes by it, and that a test sets ahead. No race is waited for:
//! a copy is held at the point that its script names, and the other brought the event
//! meanwhile.

use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use angzarr_bus::event_hub::{
    start, Answer, AnyFeed, Brought, Events, Feed, Feeds, Hub, Notice, Parts, Turned,
};
use angzarr_bus::Outcome;
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::trace::{OpenTelemetry, TraceContext, OUTCOME};
use angzarr_ports::{Backoff, BoxFuture, CommitNotify as _, DeadLetterStore as _, StoreError};
use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING, TIMEOUT};
use tokio::sync::{mpsc, Notify};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::AnotherAtWork;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::policy::{caused_by, command};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{account, away, bug, key, told_by, Heard};
use crate::event_handler::EventHandler;
use crate::event_handlers::{EventHandlers, OnTasks};
use crate::toys::prelude::*;
use crate::toys::{
    at, cover, ledger, ledger_root, letters, nth, pages, registry, Account, AccountCmd,
};
use crate::v1::{reason_args as args, AngzarrReason, Cover, EventBook};
use crate::{Kernel, OnRetryable, Payload as _, Settings, StreamRef, Timestamp};
use angzarr_proto::v1::{component_descriptor, ComponentDescriptor, ReactorDescriptor};
use coded_diagnostic::Diagnostic as _;

const BOOKER: &str = "reactor-carrier";
/// How long a start holds with the limits that these tests set none of.
const HOLDS: Duration = Duration::from_secs(70);
/// How soon a message comes again, at the latest.
const RETURN: Duration = Duration::from_secs(5);

/// The pauses of a hub and of the kernel.
const PAUSE: Backoff = Backoff {
    initial: angzarr_ports::SignedDuration::from_secs(1),
    multiplier: 2.0,
    max: angzarr_ports::SignedDuration::from_secs(4),
    jitter: 0.0,
};

fn secs(secs: u64) -> Duration {
    Duration::from_secs(secs)
}

/// What an effect does; one with no script books, and says so.
enum Act {
    /// It answers with this, nothing booked.
    Fails(CodedError),
    /// It books, and its caller hears this.
    BooksUnheard(CodedError),
    /// It books once it is let go.
    Waits(Arc<Notify>),
    /// It books, and answers once it is let go.
    BooksThenWaits(Arc<Notify>),
}

/// The carrier, which all the copies book at.
#[derive(Default)]
struct Carrier {
    /// Which copy asked whether the event at which sequence was booked, and what it
    /// heard.
    asked: Vec<(usize, u64, bool)>,
    booked: Vec<(usize, u64)>,
    /// The cancelled bookings.
    cancelled: Vec<usize>,
    acts: VecDeque<Act>,
    /// A verdict is given once this is let go.
    verdict: Option<Arc<Notify>>,
    /// The same of a cancelling.
    cancels: Option<Arc<Notify>>,
}

#[derive(Clone, Default)]
struct Outside(Arc<Mutex<Carrier>>);

impl Outside {
    fn at(&self) -> MutexGuard<'_, Carrier> {
        self.0.lock().unwrap()
    }

    fn next_acts(&self, acts: impl IntoIterator<Item = Act>) {
        self.at().acts.extend(acts);
    }

    fn asked(&self) -> Vec<usize> {
        self.at().asked.iter().map(|(copy, ..)| *copy).collect()
    }

    fn bookings(&self) -> Vec<(usize, u64)> {
        self.at().booked.clone()
    }
}

/// The reactor's logic in one copy.
struct Booker {
    copy: usize,
    outside: Outside,
    /// It orders something that is refused, too.
    refused: bool,
}

/// The sequence of the event `book` hands.
fn sequence(book: Option<&EventBook>) -> u64 {
    book.expect("a book").pages[0].plain_sequence()
}

impl Booker {
    /// What it reports of the event at `sequence`.
    fn outputs(&self, sequence: u64) -> Vec<cpb::Output> {
        let record = crate::pack(&ledger::Record {
            source_sequence: sequence,
            cents: 1,
        });
        let mut outputs = vec![command(Some(ledger_root()), record)];
        if self.refused {
            // Nobody opened it.
            let other = cover("account", 2).root;
            outputs.push(command(other, AccountCmd::Deposit(1).into_any()));
        }
        caused_by(outputs, crate::v1::Sequence::at(sequence))
    }

    async fn react(&self, sequence: u64) -> Result<cpb::ReactorResponse, CodedError> {
        let booked = || self.outside.at().booked.push((self.copy, sequence));
        let act = self.outside.at().acts.pop_front();
        match act {
            None => booked(),
            Some(Act::Fails(error)) => return Err(error),
            Some(Act::BooksUnheard(error)) => {
                booked();
                return Err(error);
            }
            Some(Act::Waits(until)) => {
                until.notified().await;
                booked();
            }
            Some(Act::BooksThenWaits(until)) => {
                booked();
                until.notified().await;
            }
        }
        let outputs = self.outputs(sequence);
        Ok(cpb::ReactorResponse { outputs })
    }

    async fn verdict(&self, cause: &cpb::verdict_request::Cause) -> cpb::VerdictResponse {
        let cpb::verdict_request::Cause::Trigger(trigger) = cause else {
            return cpb::VerdictResponse {
                verdict: cpb::ReactorVerdict::Deliver.into(),
                outputs: Vec::new(),
            };
        };
        let sequence = sequence(trigger.trigger.as_ref());
        let (done, until) = {
            let mut outside = self.outside.at();
            let done = outside.booked.iter().any(|(_, booked)| *booked == sequence);
            outside.asked.push((self.copy, sequence, done));
            (done, outside.verdict.take())
        };
        if let Some(until) = until {
            until.notified().await;
        }
        let (verdict, outputs) = match done {
            true => (cpb::ReactorVerdict::Skip, self.outputs(sequence)),
            false => (cpb::ReactorVerdict::Deliver, Vec::new()),
        };
        cpb::VerdictResponse {
            verdict: verdict.into(),
            outputs,
        }
    }

    async fn cancel(&self) -> cpb::HandleRefusalResponse {
        let until = self.outside.at().cancels.take();
        if let Some(until) = until {
            until.notified().await;
        }
        self.outside.at().cancelled.push(self.copy);
        cpb::HandleRefusalResponse::default()
    }
}

impl cpb::ReactorService for Booker {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(Booker::react(self, sequence(request.trigger.as_ref())))
    }

    fn verdict<'a>(
        &'a self,
        request: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        let cause = request.cause.as_ref().expect("a cause");
        Box::pin(async move { Ok(Booker::verdict(self, cause).await) })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a cpb::ReactorRefusal,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Ok(self.cancel().await) })
    }
}

fn descriptor(idempotent: bool) -> ComponentDescriptor {
    ComponentDescriptor {
        name: BOOKER.to_string(),
        program_version: crate::toys::TOY_PROGRAM_VERSION.to_string(),
        kind: Some(component_descriptor::Kind::Reactor(ReactorDescriptor {
            input_aggregates: vec!["account".to_string()],
            sends: crate::toys::sends!(ledger::Record, crate::toys::account::cmd::Deposit).to_vec(),
            idempotent,
            shared_facts: Vec::new(),
        })),
    }
}

/// The error a program answers its caller with that gave no answer, for `cause`.
fn unanswered(cause: &str) -> CodedError {
    let args = [(args::COMPONENT, BOOKER), (args::CAUSE, cause)];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

/// One copy's clocks: tokio's, and what the test set them ahead.
struct Clocks {
    from: Instant,
    ahead: Mutex<(Duration, Duration)>,
}

impl Clocks {
    /// The wall clock set ahead by `wall`, the steady one by `steady`.
    fn jump(&self, wall: Duration, steady: Duration) {
        let mut ahead = self.ahead.lock().unwrap();
        *ahead = (ahead.0 + wall, ahead.1 + steady);
    }
}

impl crate::Time for Clocks {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> Timestamp {
        let since = self.from.elapsed() + self.ahead.lock().unwrap().0;
        Timestamp::UNIX_EPOCH
            + angzarr_ports::SignedDuration::from(angzarr_ports::TimeLimit::from(since))
    }

    fn steady(&self) -> Duration {
        self.from.elapsed() + self.ahead.lock().unwrap().1
    }
}

/// A program: its tasks, which end with it.
#[derive(Clone, Default)]
struct Program(Arc<Mutex<Vec<AbortHandle>>>);

impl angzarr_ports::Spawn for Program {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        let task = tokio::spawn(task);
        self.0.lock().unwrap().push(task.abort_handle());
    }
}

impl Program {
    fn ends(&self) {
        let tasks = std::mem::take(&mut *self.0.lock().unwrap());
        tasks.iter().for_each(AbortHandle::abort);
    }
}

type Faulty = FaultyStore<MemoryStore>;

/// One copy of the reactor.
struct One {
    store: Arc<Faulty>,
    clocks: Arc<Clocks>,
    program: Program,
    hub: Arc<Hub<EventHandler<Faulty>>>,
    bring: mpsc::UnboundedSender<u64>,
    answers: Arc<Mutex<Vec<(u64, Answer)>>>,
    told: Heard,
}

impl One {
    /// The broker brings it the event at `sequence`, and it does what it will.
    async fn brought(&self, sequence: u64) {
        self.bring.send(sequence).unwrap();
        settled().await;
    }

    /// The same, as a broker does until the event is done or `span` is over.
    async fn brought_for(&self, sequence: u64, span: Duration) {
        let from = Instant::now();
        while !self.is_done(sequence) && from.elapsed() < span {
            self.brought(sequence).await;
            tokio::time::sleep(secs(1)).await;
        }
    }

    fn is_done(&self, sequence: u64) -> bool {
        let answers = self.answers.lock().unwrap();
        answers.contains(&(sequence, Answer::Done))
    }

    /// An operator puts the dead letters back, and is told of the one at `sequence`.
    fn puts_back(&self, sequence: u64) -> impl Future<Output = Turned> + Send + 'static {
        let (hub, store) = (Arc::clone(&self.hub), Arc::clone(&self.store));
        async move {
            for letter in letters(store.inner()) {
                let given = store.inner().give_again(letter.id, Timestamp::UNIX_EPOCH);
                given.await.expect("written");
            }
            let told = hub.put_back(&key(), sequence).await;
            told.expect("answered").turned
        }
    }

    /// The outcomes that its host was told of.
    fn told(&self) -> Vec<Outcome> {
        self.told
            .lock()
            .unwrap()
            .iter()
            .map(|(_, one)| *one)
            .collect()
    }

    /// Its program ends in the middle of whatever it is at.
    fn dies(&self) {
        self.program.ends();
    }

    /// What ends it as its store is asked something, which nothing is answered to.
    fn ends(&self) -> impl FnOnce(&MemoryStore) + Send + 'static {
        let program = self.program.clone();
        move |_| {
            program.ends();
            panic!("the test's own: its program ended");
        }
    }
}

/// Everything that can go on without the clock has.
async fn settled() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

struct Broker {
    /// What was committed, each event of which its message carries.
    store: MemoryStore,
    messages: tokio::sync::Mutex<mpsc::UnboundedReceiver<u64>>,
    /// Beside each of them.
    trace: Option<Arc<TraceContext>>,
    answers: Arc<Mutex<Vec<(u64, Answer)>>>,
}

impl Feed for Broker {
    type Ticket = u64;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<u64>, StoreError> {
        let next = self.messages.lock().await.recv().await;
        let Some(sequence) = next else {
            return std::future::pending().await;
        };
        let mut events = pages(&self.store, &account());
        events.retain(|page| page.plain_sequence() == sequence);
        Ok(Brought::Notice(Notice {
            stream: key(),
            head: sequence + 1,
            pages: events,
            trace: self.trace.clone(),
            redelivered: false,
            ticket: Some(sequence),
        }))
    }

    async fn answer(&self, ticket: u64, answer: Answer) -> Result<(), StoreError> {
        self.answers.lock().unwrap().push((ticket, answer));
        Ok(())
    }
}

/// The account's store, and the carrier.
#[derive(Default)]
struct World {
    store: MemoryStore,
    outside: Outside,
    refused: bool,
    idempotent: bool,
    /// The pauses of its copies, where a test needs others than [`PAUSE`].
    pause: Option<Backoff>,
    /// The copy that cannot reach the ledger's logic, if one cannot.
    cut_off: Option<usize>,
    /// The trace that each event is brought in.
    trace: Option<Arc<TraceContext>>,
    /// Its copies' store says that they share it, and nobody tells one of them of what
    /// another saved.
    shared: bool,
}

impl World {
    /// The account's first `events`, committed.
    async fn with(events: u128) -> World {
        let world = World::default();
        for n in 1..=events {
            world.commits(n).await;
        }
        world
    }

    async fn commits(&self, n: u128) {
        let kernel = Kernel::new(Settings::new(registry()));
        let handled = kernel.handle::<Account, _>(&self.store, nth(n), at(n as i64));
        crate::toys::accepted(handled.await.expect("handled"));
    }

    /// The same, saved by a copy that is gone before the reactor in it had the event.
    async fn leaves(&self, n: u128) {
        let mut registry = registry();
        let booker = Booker {
            copy: 0,
            outside: self.outside.clone(),
            refused: false,
        };
        registry.reactor(descriptor(false), booker).unwrap();
        let kernel = Kernel::new(Settings::new(registry));
        let handled = kernel.handle::<Account, _>(&self.store, nth(n), at(n as i64));
        crate::toys::accepted(handled.await.expect("handled"));
    }

    async fn deletes(&self) {
        let kernel = Kernel::new(Settings::new(registry()));
        let stream = account();
        let head = pages(&self.store, &stream).len() as u64;
        crate::toys::deletes(&kernel, &self.store, &stream, head).await;
    }

    /// Its copy `copy`, fed by a broker.
    fn copy(&self, copy: usize, set: impl FnOnce(Settings) -> Settings) -> One {
        self.fed(copy, true, set)
    }

    fn fed(&self, copy: usize, brokered: bool, set: impl FnOnce(Settings) -> Settings) -> One {
        let mut registry = match self.cut_off == Some(copy) {
            true => crate::toys::failing_ledger(|| unanswered(NOT_RUNNING).into()),
            false => registry(),
        };
        let booker = Booker {
            copy,
            outside: self.outside.clone(),
            refused: self.refused,
        };
        let descriptor = descriptor(self.idempotent);
        let registered = match self.idempotent {
            true => registry.idempotent_reactor(descriptor, booker),
            false => registry.reactor(descriptor, booker),
        };
        registered.unwrap();
        let clocks = Arc::new(Clocks {
            from: Instant::now(),
            ahead: Mutex::default(),
        });
        let program = Program::default();
        let pause = self.pause.unwrap_or(PAUSE);
        let settings = Settings::new(registry)
            .on_retryable(OnRetryable {
                max_retries: 2,
                backoff: pause,
                ..OnRetryable::default()
            })
            .time_with(Arc::clone(&clocks) as Arc<dyn crate::Time>)
            .spawn_on(Arc::new(program.clone()))
            .traces(Arc::new(OpenTelemetry));
        let kernel = Kernel::new(set(settings));
        let store = FaultyStore::new(self.store.clone());
        let store = Arc::new(match self.shared {
            true => store.shared(),
            false => store,
        });
        let told = Heard::default();
        let heard = Arc::clone(&told);
        let handler = EventHandler::all(&kernel, &store).remove(0);
        let handler = handler.telling(Arc::new(move |report: &angzarr_bus::Report<'_>| {
            if let angzarr_bus::Report::Failed(failed) = report {
                let said = (failed.stream.clone(), failed.outcome);
                heard.lock().unwrap().push(said);
            }
        }));
        let parts = Parts {
            positions: handler.positions(),
            handler: Arc::new(handler),
            events: Arc::new(Events::new(Arc::clone(&store))),
            instances: NonZeroUsize::MIN,
            retry: pause,
        };
        let time = Arc::clone(&clocks) as Arc<dyn crate::Time>;
        let hub = start(BOOKER, parts, &program, time);
        // Another process's saves tell this copy of none.
        let hub = match brokered {
            _ if self.shared => Arc::new(hub),
            true => Arc::new(hub),
            false => told_by(hub, self.store.follow()),
        };
        let (bring, messages) = mpsc::unbounded_channel();
        let answers = Arc::default();
        if brokered {
            let feed = Broker {
                store: self.store.clone(),
                messages: tokio::sync::Mutex::new(messages),
                trace: self.trace.clone(),
                answers: Arc::clone(&answers),
            };
            let attached = hub.attach(feed);
            let attached = Box::pin(async move { drop(attached.await) });
            angzarr_ports::Spawn::spawn(&program, attached);
        }
        One {
            store,
            clocks,
            program,
            hub,
            bring,
            answers,
            told,
        }
    }

    fn two(&self) -> (One, One) {
        (self.copy(1, |set| set), self.copy(2, |set| set))
    }

    fn position(&self) -> u64 {
        crate::toys::position(&self.store, BOOKER, &account())
    }

    /// The sequences that the ledger holds a record of.
    fn recorded(&self) -> usize {
        let ledger = Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        };
        pages(&self.store, &ledger).len()
    }
}

/// A gate, and an act that waits at it.
fn gate(act: fn(Arc<Notify>) -> Act) -> (Arc<Notify>, Act) {
    let gate = Arc::new(Notify::new());
    (Arc::clone(&gate), act(gate))
}

/// Why (C-2420): both hear from their verdicts that nothing was booked yet, and book.
#[tokio::test(start_paused = true)]
async fn of_two_copies_at_one_event_one_asks_and_acts() {
    let world = World::with(1).await;
    // Whoever asks first hears that nothing is booked, and does not go on yet.
    let heard = Arc::new(Notify::new());
    world.outside.at().verdict = Some(Arc::clone(&heard));
    let (one, two) = world.two();
    one.bring.send(0).unwrap();
    two.bring.send(0).unwrap();
    settled().await;
    heard.notify_one();
    one.brought_for(0, RETURN).await;
    two.brought_for(0, RETURN).await;
    assert_eq!(world.outside.asked().len(), 1);
    assert_eq!(world.outside.bookings().len(), 1);
    assert_eq!((world.position(), world.recorded()), (1, 1));
    assert!(one.is_done(0) && two.is_done(0));
}

/// Why (C-2421): the event is in good hands, so the second copy says nothing of it to
/// its host; and the broker has to bring it again, for the first copy may die. The
/// stream's next event waits behind this one the same way.
#[tokio::test(start_paused = true)]
async fn a_copy_that_finds_another_at_work_leaves_the_stream_to_it() {
    for sequence in [0, 1] {
        let world = World::with(2).await;
        let (gate, waits) = gate(Act::Waits);
        world.outside.next_acts([waits]);
        let (one, two) = world.two();
        one.brought(0).await;
        two.brought_for(sequence, secs(20)).await;
        assert_eq!(world.outside.asked(), [1]);
        let answers = two.answers.lock().unwrap().clone();
        assert!(answers.len() > 5, "at once, each time: {answers:?}");
        for (_, answer) in answers {
            let Answer::Again(after) = answer else {
                panic!("not done: {answer:?}");
            };
            let longest = angzarr_ports::SignedDuration::from_secs(5);
            assert!(after <= longest, "the usual pause: {after:?}");
        }
        assert_eq!(two.told(), [], "no failure of anything");
        assert_eq!(letters(&world.store), []);

        gate.notify_one();
        two.brought_for(sequence, secs(20)).await;
        two.brought_for(1, secs(30)).await;
        assert_eq!(world.position(), 2);
        let mut booked = world.outside.bookings();
        booked.sort_by_key(|(_, sequence)| *sequence);
        assert_eq!(booked.first(), Some(&(1, 0)));
        assert_eq!(booked.len(), 2, "each once: {booked:?}");
    }
}

/// Why (C-2422): an answer says that the effect is over, so nobody has to wait 70
/// seconds for it: a carrier that is away for one copy's machine is there for another's.
/// The event of a dead letter waits for the stream's next, and not for the 70 seconds.
#[tokio::test(start_paused = true)]
async fn after_an_answer_that_the_act_failed_another_copy_asks_at_once() {
    for (failure, kept) in [(away(), 0), (bug(), 1)] {
        let world = World::with(1).await;
        world.outside.next_acts([Act::Fails(failure)]);
        let (one, two) = world.two();
        one.brought(0).await;
        assert_eq!(world.outside.asked(), [1]);
        assert_eq!(letters(&world.store).len(), kept);
        one.dies();
        if kept == 1 {
            world.commits(2).await;
        }
        two.brought(kept as u64).await;
        assert_eq!(world.outside.asked()[..2], [1, 2]);
        assert_eq!(world.outside.bookings()[0], (2, 0));
        assert_eq!(world.position(), kept as u64 + 1);
        assert_eq!(
            letters(&world.store),
            [],
            "handled, its dead letter is gone"
        );
    }
}

/// Why (HANDLER-ACT-002, BUS-FEED-005): what waits is the message, and the effect that
/// it reports is over. Were the start kept while the ledger is away, or for its 70
/// seconds, the copy that can reach the ledger would leave the event to the one that
/// cannot. Its verdict says that the booking stands.
#[tokio::test(start_paused = true)]
async fn a_message_that_waits_for_its_target_holds_no_start() {
    let mut world = World::with(1).await;
    world.cut_off = Some(1);
    let (one, two) = world.two();
    one.brought(0).await;
    tokio::time::sleep(secs(10)).await;
    let handed_back = one.answers.lock().unwrap().clone();
    assert!(
        matches!(handed_back[..], [(0, Answer::Again(_))]),
        "{handed_back:?}"
    );
    assert_eq!((world.position(), world.recorded()), (0, 0));

    // At once, and the first copy lives: it says itself that it is not at work.
    two.puts_back(0).await;
    two.brought(0).await;
    assert_eq!((world.position(), world.recorded()), (1, 1));
    assert!(two.is_done(0));
    assert_eq!(world.outside.bookings(), [(1, 0)], "booked once");
    assert_eq!(world.outside.at().asked.last(), Some(&(2, 0, true)));
    assert_eq!(letters(&world.store), []);

    one.brought_for(0, secs(20)).await;
    assert!(one.is_done(0), "it finds the event handled");
    assert_eq!((world.position(), world.recorded()), (1, 1));
}

/// Why (MANAGE-TRACE-001): an operator who looks for the booking has to find it in the
/// request's trace whichever copy made it. The copy that finds another at work does
/// nothing, so it adds no step, and no failure that he would look into.
#[tokio::test(start_paused = true)]
async fn an_event_that_another_copy_takes_over_stays_in_its_trace() {
    let traced = crate::traced::Traced::new();
    let _installed = tracing::dispatcher::set_default(&traced.dispatch());
    let mut world = World::with(1).await;
    world.trace = Some(Arc::new(TraceContext {
        traceparent: format!("00-{:032x}-{:016x}-01", 0xabc, 0xdef),
        tracestate: String::new(),
    }));
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    one.brought(0).await;
    two.brought(0).await;
    one.dies();
    two.brought_for(0, HOLDS + RETURN).await;
    drop(gate);
    assert_eq!(world.outside.bookings(), [(2, 0)]);
    for (name, outcomes) in [
        // The first copy's end with its program, and say nothing.
        ("event", ["", "handled"]),
        ("verdict", ["deliver", "deliver"]),
        ("act", ["", "done"]),
    ] {
        let steps = traced.named(name);
        let of: Vec<_> = steps.iter().map(|step| step.trace.to_string()).collect();
        assert_eq!(of, vec![format!("{:032x}", 0xabc); 2], "{name}");
        let ended: Vec<_> = steps.iter().map(|step| step.field(OUTCOME)).collect();
        assert_eq!(ended, outcomes, "{name}");
    }
}

/// Why (C-2437): a call that broke off, or was given up, says nothing of the booking,
/// which the carrier may still be making. Asked too early, the verdict says that there
/// is none, and there are two.
#[tokio::test(start_paused = true)]
async fn an_act_without_an_answer_is_tried_by_nobody_while_it_may_go_on() {
    for cause in [BROKEN_OFF, TIMEOUT] {
        for same in [true, false] {
            let world = World::with(1).await;
            let unheard = Act::BooksUnheard(unanswered(cause));
            world.outside.next_acts([unheard]);
            let (one, two) = world.two();
            one.brought(0).await;
            assert_eq!(world.outside.asked(), [1]);
            let next = if same { &one } else { &two };
            next.brought_for(0, HOLDS - secs(2)).await;
            assert_eq!(world.outside.asked(), [1], "{cause}, {same}");
            let tried = one
                .told()
                .iter()
                .filter(|one| **one == Outcome::Tried)
                .count();
            assert_eq!(tried, 1, "the one try that got no answer");
            assert_eq!(two.told(), []);
            assert_eq!(letters(&world.store), []);

            next.brought_for(0, secs(10)).await;
            assert_eq!(world.outside.asked().len(), 2, "{cause}, {same}");
            assert_eq!(world.outside.bookings().len(), 1, "the verdict says so");
            assert_eq!((world.position(), world.recorded()), (1, 1));
        }
    }
}

/// Why (HANDLER-ACT-002): the program ends, and drops the act while the handler still
/// runs. The carrier may have been told of the booking. Taken for logic that was given
/// nothing, the start would be closed, and another copy would ask at once and book again.
#[tokio::test(start_paused = true)]
async fn an_act_that_is_dropped_half_way_keeps_its_start() {
    let before: fn(Arc<Notify>) -> Act = Act::Waits;
    let after: fn(Arc<Notify>) -> Act = Act::BooksThenWaits;
    for act in [before, after] {
        let world = World::with(1).await;
        let (_never, waits) = gate(act);
        world.outside.next_acts([waits]);
        let logic = Program::default();
        let of_its_own = Arc::new(logic.clone());
        let one = world.copy(1, |set| set.spawn_on(of_its_own).logic_within(secs(30)));
        let two = world.copy(2, |set| set);
        one.brought(0).await;
        logic.ends();
        settled().await;
        let waits = Outcome::Held { alert: false };
        assert_eq!(one.told(), [Outcome::Tried, waits], "for its start");
        assert_eq!(letters(&world.store), []);
        one.dies();
        two.brought_for(0, HOLDS - secs(2)).await;
        assert_eq!(world.outside.asked(), [1], "the start stands");

        two.brought_for(0, secs(10)).await;
        assert_eq!(world.outside.asked(), [1, 2], "asked again");
        assert_eq!(world.outside.bookings().len(), 1);
        assert_eq!((world.position(), world.recorded()), (1, 1));
    }
}

/// Why: the tries of an event are counted though each is a step of its own: an effect
/// that never answers would be tried for good, 70 seconds apart. With the last its dead
/// letter is kept at once.
#[tokio::test(start_paused = true)]
async fn the_last_try_without_an_answer_leaves_the_dead_letter_at_once() {
    let world = World::with(1).await;
    let broken = || Act::Fails(unanswered(BROKEN_OFF));
    world.outside.next_acts([broken(), broken(), broken()]);
    let one = world.copy(1, |set| set);
    one.brought_for(0, HOLDS * 2 - secs(5)).await;
    assert_eq!(world.outside.asked().len(), 2);
    assert_eq!(letters(&world.store), []);
    one.brought_for(0, secs(15)).await;
    assert_eq!(world.outside.asked().len(), 3);
    let kept = Outcome::DeadLettered { behind: false };
    assert_eq!(one.told().last(), Some(&kept));
}

/// Why (C-2438): the dead letter came sooner than the effect can be known to be over.
/// Whoever has it tried again before that is not asked to wait and to try once more: its
/// event waits as any other does, off the queue, and is tried in its time.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_of_an_act_without_an_answer_is_tried_once_it_is_over() {
    for put_back in [true, false] {
        let world = World::with(1).await;
        let unheard = Act::BooksUnheard(unanswered(BROKEN_OFF));
        world.outside.next_acts([unheard]);
        let one = world.copy(1, |set| set.on_retryable(crate::toys::no_retries()));
        one.brought(0).await;
        assert_eq!(letters(&world.store).len(), 1);
        let told = one.told();
        let latest = match put_back {
            true => {
                let turned = one.puts_back(0).await;
                assert_eq!(told_at_work(&turned), Some(()), "{turned:?}");
                0
            }
            false => {
                world.commits(2).await;
                1
            }
        };
        one.brought_for(latest, HOLDS - secs(5)).await;
        assert_eq!(world.outside.asked(), [1], "nothing is asked");
        assert_eq!(letters(&world.store), [], "its event is given again");
        assert_eq!(one.told(), told, "and no try is counted");

        one.brought_for(latest, secs(15)).await;
        assert_eq!(world.outside.asked()[..2], [1, 1]);
        assert_eq!(world.position(), latest + 1);
        assert_eq!(letters(&world.store), []);
    }
}

/// `()` where `turned` says that another copy is at work.
fn told_at_work(turned: &Turned) -> Option<()> {
    match turned {
        Turned::NeedAway(error) if error.key == AnotherAtWork.code() => Some(()),
        _ => None,
    }
}

/// Why (C-2423): a program ends with nothing said. The verdict alone knows whether it
/// had booked; and it is asked though nobody tells of the event again but the broker.
#[tokio::test(start_paused = true)]
async fn a_copy_takes_over_from_one_that_died_once_its_start_is_over() {
    let before: fn(Arc<Notify>) -> Act = Act::Waits;
    let after: fn(Arc<Notify>) -> Act = Act::BooksThenWaits;
    for (act, done) in [(before, false), (after, true)] {
        let world = World::with(1).await;
        let (_never, waits) = gate(act);
        world.outside.next_acts([waits]);
        let (one, two) = world.two();
        one.brought(0).await;
        one.dies();
        two.brought_for(0, HOLDS - secs(2)).await;
        assert_eq!(world.outside.asked(), [1]);
        two.brought_for(0, secs(10)).await;
        assert_eq!(world.outside.at().asked.last(), Some(&(2, 0, done)));
        assert_eq!(world.outside.bookings().len(), 1);
        assert_eq!((world.position(), world.recorded()), (1, 1));
    }
}

/// Why (ruling 641): a reactor in another process has its calls given up by whoever
/// makes them, after a limit of their own. A copy that took over by the default one
/// would act while a call of 90 seconds still goes on.
#[tokio::test(start_paused = true)]
async fn a_start_holds_for_the_limit_that_its_handler_gives_its_calls_up_after() {
    let world = World::with(1).await;
    let (_never, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let elsewhere = |set: Settings| {
        set.component_without_limit(BOOKER)
            .reactor_gives_up_after(BOOKER, secs(90))
    };
    let (one, two) = (world.copy(1, elsewhere), world.copy(2, elsewhere));
    one.brought(0).await;
    one.dies();
    two.brought_for(0, secs(2 * 90 + 10 - 2)).await;
    assert_eq!(world.outside.asked(), [1]);
    two.brought_for(0, secs(10)).await;
    assert_eq!(world.outside.asked(), [1, 2]);
}

/// Why: a program can end before it has asked anything, right after it wrote that it
/// begins; and before that, which leaves nothing to wait for.
#[tokio::test(start_paused = true)]
async fn one_that_died_before_it_asked_is_waited_for_only_if_it_had_begun() {
    for begun in [true, false] {
        let world = World::with(1).await;
        world.outside.at().verdict = Some(Arc::new(Notify::new()));
        let (one, two) = world.two();
        if begun {
            one.brought(0).await;
        } else {
            one.store.before(At::Start, one.ends());
            one.brought(0).await;
            world.outside.at().verdict = None;
        }
        one.dies();
        let asked = world.outside.asked();
        two.brought_for(0, secs(5)).await;
        let took_over = world.outside.asked().len() > asked.len();
        assert_eq!(took_over, !begun);
        two.brought_for(0, HOLDS).await;
        assert_eq!(world.outside.bookings(), [(2, 0)]);
    }
}

/// Why (C-2424): both find the dead copy's start over, and both would take its place.
/// The third begins while the second is about to, having read the same.
#[tokio::test(start_paused = true)]
async fn of_two_that_would_take_over_one_does() {
    let world = World::with(1).await;
    let (_never, waits) = gate(Act::Waits);
    let (gate, works) = gate(Act::Waits);
    world.outside.next_acts([waits, works]);
    let (one, two) = world.two();
    let three = world.copy(3, |set| set);
    one.brought(0).await;
    one.dies();
    tokio::time::sleep(HOLDS).await;
    let bring = three.bring.clone();
    two.store.before(At::Start, move |_| bring.send(0).unwrap());
    two.brought(0).await;
    settled().await;
    assert!(two.store.ran(At::Start), "both came to it");
    assert_eq!(world.outside.asked().len(), 2, "one took over");
    gate.notify_one();
    two.brought_for(0, RETURN).await;
    three.brought_for(0, RETURN).await;
    assert_eq!(world.outside.asked().len(), 2);
    assert_eq!(world.outside.bookings().len(), 1);
}

/// Why (C-2425): it says itself that it may act twice at once, so nothing is written
/// for it and nobody waits.
#[tokio::test(start_paused = true)]
async fn copies_of_an_idempotent_reactor_do_not_wait_for_each_other() {
    let world = World {
        idempotent: true,
        ..World::with(1).await
    };
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    for copy in [&one, &two] {
        copy.store
            .before(At::Start, |_| panic!("the test's own: it has none"));
    }
    one.brought(0).await;
    two.brought(0).await;
    assert_eq!(world.outside.bookings(), [(2, 0)]);
    gate.notify_one();
    settled().await;
    assert!(!one.store.ran(At::Start) && !two.store.ran(At::Start));
}

/// Why (C-2426, and the cost): a store that no other copy uses, a file, has one copy at
/// work. It writes nothing before it asks, and after a crash its event waits for nothing.
#[tokio::test(start_paused = true)]
async fn a_reactor_that_no_broker_feeds_writes_no_start() {
    let world = World::with(0).await;
    let (_never, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let one = world.fed(1, false, |set| set);
    one.store
        .before(At::Start, |_| panic!("the test's own: it has none"));
    world.commits(1).await;
    settled().await;
    assert_eq!(world.outside.asked(), [1]);
    one.dies();
    let again = world.fed(2, false, |set| set);
    world.commits(2).await;
    settled().await;
    assert_eq!(world.outside.asked(), [1, 2, 2]);
    assert_eq!(world.position(), 2);
    drop(again);
}

/// Why (788): no broker feeds these two, and both find at their looks what a third left. A
/// reactor that is not idempotent acts for minutes, and the other must not act beside it: a
/// payment made twice is real harm. Where the first dies, its start is over by the clock,
/// and the other asks for the verdict and goes on.
#[tokio::test(start_paused = true)]
async fn of_two_copies_that_no_broker_feeds_one_acts_on_what_a_third_left() {
    for dies in [false, true] {
        let world = World {
            shared: true,
            ..World::default()
        };
        let (gate, waits) = gate(Act::Waits);
        world.outside.next_acts([waits]);
        let copies = [1, 2].map(|copy| world.fed(copy, false, |set| set.logic_without_limit()));
        settled().await;
        world.leaves(1).await;
        tokio::time::sleep(HOLDS * 5).await;
        let asked = world.outside.asked();
        let [first] = asked[..] else {
            panic!("one of them asks: {asked:?}");
        };
        let by = match dies {
            true => {
                copies[first - 1].dies();
                tokio::time::sleep(HOLDS * 2).await;
                3 - first
            }
            false => {
                gate.notify_one();
                settled().await;
                first
            }
        };
        assert_eq!(world.outside.bookings(), [(by, 0)], "dies: {dies}");
        assert_eq!((world.position(), world.recorded()), (1, 1));
        let told = copies.iter().flat_map(One::told).count();
        assert_eq!(told, 0, "no failure of anything");
    }
}

/// Why (the cost): what one event costs a copy behind a broker beside what it cost
/// before: the start, and nothing to end it, for the position's write does.
#[tokio::test(start_paused = true)]
async fn an_event_handled_costs_one_write_more() {
    let world = World::with(1).await;
    let one = world.copy(1, |set| set);
    one.store
        .before_nth(At::Start, 2, |_| panic!("the test's own: a second"));
    one.brought(0).await;
    assert_eq!(world.position(), 1);
    assert!(!one.store.ran(At::Start), "one of the two was asked for");
    let writes = one.store.writes().len();
    assert_eq!(writes, 2, "the ledger's record, and the position");
}

/// Why (C-2427): a start that ended while its copy is at work has another act beside
/// it. What takes long is after the booking (the ledger does not answer; what follows a
/// refusal), or the booking itself, where no limit is set.
#[tokio::test(start_paused = true)]
async fn a_copy_at_work_keeps_its_start_however_long_that_takes() {
    for what in ["message", "refusal", "act"] {
        let world = World {
            refused: what == "refusal",
            ..World::with(1).await
        };
        let hour = Arc::new(Notify::new());
        match what {
            "refusal" => world.outside.at().cancels = Some(Arc::clone(&hour)),
            "act" => world.outside.next_acts([Act::Waits(Arc::clone(&hour))]),
            _ => {}
        }
        let slow = OnRetryable {
            max_retries: 100,
            ..OnRetryable::default()
        };
        let one = world.copy(1, |set| set.on_retryable(slow).logic_without_limit());
        if what == "message" {
            let away = std::iter::repeat_with(|| Fault::Unavailable).take(60);
            one.store.fail(away);
        }
        let two = world.copy(2, |set| set);
        one.brought(0).await;
        two.brought_for(0, secs(200)).await;
        assert_eq!(world.outside.asked(), [1], "{what}");
        assert_eq!(two.told(), []);
        hour.notify_one();
        two.brought_for(0, secs(400)).await;
        assert_eq!(world.outside.bookings(), [(1, 0)], "{what}");
        assert_eq!(world.position(), 1, "{what}");
        assert_eq!(
            world.outside.at().cancelled.len(),
            usize::from(what == "refusal")
        );
    }
}

/// Why (C-2428): the first copy writes nothing for an event that is deleted, so no
/// position ends its start, and the delete would wait 70 seconds for nobody.
#[tokio::test(start_paused = true)]
async fn a_stream_deleted_meanwhile_does_not_hold_the_delete_up() {
    let world = World::with(1).await;
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    one.brought(0).await;
    world.deletes().await;
    let delete = pages(&world.store, &account())[0].plain_sequence();
    // It ends its start, and its program ends as it is to begin at the delete.
    one.store.before_nth(At::Start, 2, one.ends());
    one.bring.send(delete).unwrap();
    settled().await;
    gate.notify_one();
    settled().await;
    assert!(one.store.ran(At::Start));
    assert_eq!((world.outside.asked(), world.position()), (vec![1], 0));
    two.brought(delete).await;
    assert_eq!(world.outside.asked(), [1, 2], "at once");
    assert_eq!(world.position(), delete + 1);
}

/// Why (C-2429): nobody brings an operator's event again but himself, so he has to hear
/// that it is not lost and not failed. Asked before any message came, the copy knows
/// that others may be at work, for its feed is attached.
#[tokio::test(start_paused = true)]
async fn an_operator_is_told_that_another_copy_is_at_work() {
    let world = World::with(1).await;
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    one.brought(0).await;
    let turned = two.hub.backfill(&key(), 0).await.expect("answered").turned;
    assert_eq!(told_at_work(&turned), Some(()), "{turned:?}");
    assert_eq!(world.outside.asked(), [1]);
    gate.notify_one();
    settled().await;
    let turned = two.hub.backfill(&key(), 0).await.expect("answered").turned;
    assert_eq!(turned, Turned::To { next: 1 });
}

/// Event 1 is booked, and its report met the ledger deleted: it was left behind. The
/// carrier has lost the booking since.
async fn with_one_left_behind() -> (World, One, One) {
    let world = World::with(1).await;
    let (one, two) = world.two();
    one.brought(0).await;
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    let ledger = StreamRef::try_from(&ledger).expect("a stream");
    let meta = Default::default();
    let deleted = angzarr_ports::Delete::delete(&world.store, ledger, 1, &meta, &[]);
    deleted.await.expect("deleted");
    world.commits(2).await;
    one.brought(1).await;
    assert_eq!(world.position(), 2);
    assert!(matches!(&letters(&world.store)[..], [letter] if letter.behind));
    let mut outside = world.outside.at();
    (outside.booked, outside.asked) = Default::default();
    drop(outside);
    (world, one, two)
}

/// Why (HANDLER-ACT-002): two operators may put one dead letter back at once, each in
/// another pod. No position stands at an event left behind, and still only one copy is to
/// act for it: both would hear from the carrier that it is not booked.
#[tokio::test(start_paused = true)]
async fn an_event_left_behind_is_acted_for_by_one_copy_at_a_time() {
    let (world, one, two) = with_one_left_behind().await;
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let asked = tokio::spawn(one.puts_back(1));
    settled().await;
    let turned = two.puts_back(1).await;
    assert_eq!(told_at_work(&turned), Some(()), "{turned:?}");
    gate.notify_one();
    asked.await.unwrap();
    assert_eq!(world.outside.bookings(), [(1, 1)]);

    // Its start is over with it, and the next hears what the carrier has.
    two.puts_back(1).await;
    assert_eq!(world.outside.asked(), [1, 2]);
    assert_eq!(world.outside.bookings(), [(1, 1)]);
}

/// Why: the other copy may be done with it just before this one begins, and its dead
/// letter gone. Then nothing is left to act for.
#[tokio::test(start_paused = true)]
async fn an_event_left_behind_that_another_copy_has_handled_is_left_alone() {
    let (world, _, two) = with_one_left_behind().await;
    let id = letters(&world.store)[0].id;
    two.store.before(At::Start, move |store| {
        let taken = Box::pin(angzarr_ports::DeadLetterStore::discard(store, id, false));
        assert_eq!(futures_util::FutureExt::now_or_never(taken), Some(Ok(true)));
    });
    two.puts_back(1).await;
    assert!(two.store.ran(At::Start));
    assert_eq!(world.outside.asked(), [0; 0]);
}

/// Why: what an operator has caught up is acted on as any event is, and a broker may
/// give it to another copy at the same moment.
#[tokio::test(start_paused = true)]
async fn an_operators_catch_up_begins_as_any_step_does() {
    let world = World::with(1).await;
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    let asked = tokio::spawn(one.hub.backfill(&key(), 0));
    settled().await;
    two.brought_for(0, RETURN).await;
    assert_eq!(world.outside.asked(), [1]);
    gate.notify_one();
    let turned = asked.await.unwrap().expect("answered").turned;
    assert_eq!(turned, Turned::To { next: 1 });
}

/// Why: a clock set ahead has a start over too soon. The copy that is replaced must not
/// go on: its answer comes late, and what it would report is the other's to say.
#[tokio::test(start_paused = true)]
async fn a_copy_that_was_replaced_drops_its_work() {
    let world = World::with(1).await;
    let (first, waits) = gate(Act::Waits);
    let (second, works) = gate(Act::Waits);
    world.outside.next_acts([waits, works]);
    let one = world.copy(1, |set| set.logic_without_limit());
    let two = world.copy(2, |set| set.logic_without_limit());
    one.brought(0).await;
    two.clocks.jump(HOLDS * 2, Duration::ZERO);
    two.brought(0).await;
    assert_eq!(world.outside.asked(), [1, 2], "it took over");
    one.brought_for(0, HOLDS).await;
    first.notify_one();
    settled().await;
    assert_eq!(world.outside.bookings(), [], "the first was dropped");
    assert_eq!((world.position(), one.told()), (0, vec![]));
    second.notify_one();
    settled().await;
    assert_eq!(world.outside.bookings(), [(2, 0)]);
    assert_eq!((world.position(), world.recorded()), (1, 1));
}

/// Why: a machine that was held up between the verdict and the effect finds its start
/// over: another copy may have asked since, and be acting. One that was suspended knows
/// it by the wall clock alone, for its steady one stood still.
#[tokio::test(start_paused = true)]
async fn an_act_is_not_begun_once_its_start_is_over() {
    for steady in [HOLDS, Duration::ZERO] {
        let world = World::with(1).await;
        let verdict = Arc::new(Notify::new());
        world.outside.at().verdict = Some(Arc::clone(&verdict));
        let one = world.copy(1, |set| set);
        one.brought(0).await;
        one.clocks.jump(HOLDS, steady);
        verdict.notify_one();
        settled().await;
        assert_eq!(world.outside.bookings(), []);
        assert_eq!(one.told(), [], "no try failed");
        one.brought_for(0, RETURN).await;
        assert_eq!(world.outside.asked(), [1, 1]);
        assert_eq!(world.outside.bookings(), [(1, 0)]);
    }
}

/// Why: the copy at work cannot say that it still is while the database is away, and
/// the other asks as soon as it is back. Its start has to last over that: it was
/// renewed well before, and is renewed at once when that is possible again.
#[tokio::test(start_paused = true)]
async fn a_database_away_at_a_renewal_does_not_let_two_act() {
    for back in [62, 68, 75, 90] {
        let world = World::with(1).await;
        let (gate, waits) = gate(Act::Waits);
        world.outside.next_acts([waits]);
        let one = world.copy(1, |set| set.logic_without_limit());
        let two = world.copy(2, |set| set.logic_without_limit());
        one.brought(0).await;
        tokio::time::sleep(secs(55)).await;
        let away = || StoreError::unwritable(angzarr_ports::Cause::new("toy-away", []));
        for copy in [&one, &two] {
            copy.store.refuse_writes(Some(away()));
        }
        two.brought_for(0, secs(back - 55)).await;
        for copy in [&one, &two] {
            copy.store.refuse_writes(None);
        }
        two.brought_for(0, secs(200)).await;
        assert_eq!(world.outside.asked(), [1], "back at {back}");
        gate.notify_one();
        settled().await;
        assert_eq!(world.outside.bookings(), [(1, 0)]);
    }
}

/// Why: the pauses of a copy that waits grow to a minute, and the start of one that died
/// ends within one of them: the event would wait for that minute too. It is brought
/// once, so that nothing but the copy's own next try is what takes over.
#[tokio::test(start_paused = true)]
async fn a_copy_takes_over_as_soon_as_the_start_is_over() {
    let mut world = World::with(1).await;
    world.pause = Some(Backoff {
        max: angzarr_ports::SignedDuration::from_secs(60),
        ..PAUSE
    });
    let (_never, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let (one, two) = world.two();
    one.brought(0).await;
    two.brought(0).await;
    one.dies();
    tokio::time::sleep(HOLDS - secs(1)).await;
    assert_eq!(world.outside.asked(), [1]);
    tokio::time::sleep(secs(2)).await;
    assert_eq!(world.outside.asked(), [1, 2]);
    assert_eq!(world.outside.bookings(), [(2, 0)]);
}

/// Why: with its store away a copy cannot say that it begins, so it does not; nor does
/// one that is at work stop because its store does not answer for a while.
#[tokio::test(start_paused = true)]
async fn a_store_that_is_away_lets_nobody_begin_and_stops_nobody() {
    let world = World::with(1).await;
    let (gate, waits) = gate(Act::Waits);
    world.outside.next_acts([waits]);
    let one = world.copy(1, |set| set.logic_without_limit());
    let gone = || StoreError::unwritable(angzarr_ports::Cause::new("toy-away", []));
    one.store.refuse_writes(Some(gone()));
    one.brought(0).await;
    assert_eq!(world.outside.asked(), [0_usize; 0]);
    one.store.refuse_writes(None);
    one.brought_for(0, RETURN).await;
    assert_eq!(world.outside.asked(), [1]);

    let two = world.copy(2, |set| set);
    tokio::time::sleep(secs(50)).await;
    one.store.refuse_writes(Some(gone()));
    tokio::time::sleep(secs(15)).await;
    one.store.refuse_writes(None);
    two.brought_for(0, secs(100)).await;
    assert_eq!(world.outside.asked(), [1], "it went on with its start");
    gate.notify_one();
    settled().await;
    assert_eq!(world.position(), 1);
}

/// Why: the effect is done and its position could not be saved. The start ends with the
/// step, so the next copy hears from its verdict that it was, and saves it.
#[tokio::test(start_paused = true)]
async fn an_act_whose_position_was_not_saved_is_found_done() {
    let world = World::with(1).await;
    let (one, two) = world.two();
    let unsaved = std::iter::repeat_with(|| Fault::Unavailable).take(3);
    one.store.fail(std::iter::once(Fault::Sound).chain(unsaved));
    one.brought(0).await;
    tokio::time::sleep(secs(3)).await;
    one.dies();
    assert_eq!(world.position(), 0);
    two.brought_for(0, RETURN).await;
    assert_eq!(world.outside.at().asked, [(1, 0, false), (2, 0, true)]);
    assert_eq!(world.outside.bookings(), [(1, 0)]);
    assert_eq!((world.position(), world.recorded()), (1, 1));
}

/// Why: a stop waits for the step in hand, which ends as any does; one that is cut off
/// leaves its start, for its effect may go on: the next copy asks once it cannot.
#[tokio::test(start_paused = true)]
async fn a_stop_ends_the_work_and_one_cut_off_keeps_its_start() {
    for cut in [false, true] {
        let world = World::with(1).await;
        let (gate, waits) = gate(Act::BooksThenWaits);
        world.outside.next_acts([waits]);
        let (one, two) = world.two();
        one.brought(0).await;
        let cuts = one.hub.cut();
        let stopped = tokio::spawn(Arc::into_inner(one.hub).expect("nobody else has it").stop());
        settled().await;
        assert!(!stopped.is_finished(), "it waits for the step");
        match cut {
            true => cuts.fire(),
            false => gate.notify_one(),
        }
        stopped.await.unwrap();
        assert_eq!(world.position(), u64::from(!cut));
        two.brought_for(0, HOLDS - secs(5)).await;
        assert_eq!(world.outside.asked(), [1]);
        two.brought_for(0, secs(10)).await;
        let asked: &[usize] = if cut { &[1, 2] } else { &[1] };
        assert_eq!(world.outside.asked(), asked);
        assert_eq!(world.outside.bookings(), [(1, 0)]);
    }
}

/// A place that a handler is fed from which cannot be reached.
struct Down {
    a_broker: bool,
}

impl Feeds for Down {
    fn is_a_broker(&self) -> bool {
        self.a_broker
    }

    fn open<'a>(
        &'a self,
        _: &'a str,
        _: &'a angzarr_bus::Scope,
        _: Arc<dyn crate::Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, coded_diagnostic::Report>> {
        Box::pin(std::future::pending())
    }
}

/// Why: a program begins while its broker is away, and an operator has a stream caught
/// up. That it has a second copy is not first known once a connection stands: both would
/// act. Fed by the one process that has the events, it has none, and writes no start.
#[tokio::test(start_paused = true)]
async fn a_reactor_whose_broker_is_away_begins_as_one_behind_it() {
    for a_broker in [true, false] {
        let world = World::with(1).await;
        let mut registry = registry();
        let booker = Booker {
            copy: 1,
            outside: world.outside.clone(),
            refused: false,
        };
        registry.reactor(descriptor(false), booker).unwrap();
        let program = Program::default();
        let kernel = Kernel::new(
            Settings::new(registry)
                .time_with(Arc::new(Clocks {
                    from: Instant::now(),
                    ahead: Mutex::default(),
                }))
                .spawn_on(Arc::new(program.clone()))
                .fed_by(&["account"], Arc::new(Down { a_broker })),
        );
        let store = Arc::new(FaultyStore::new(world.store.clone()));
        store.before(At::Start, |_| {});
        let on = OnTasks {
            spawn: &program,
            retry: PAUSE,
            conditions: &angzarr_ports::runtime_readiness::RuntimeConditions::starting(),
            told: Arc::new(|_| {}),
        };
        let handlers = EventHandlers::start(&kernel, &store, &on);
        let (_, booker) = &handlers.running[0];
        let caught = booker.backfill(&key(), 0).expect("it runs").await;
        assert_eq!(caught.expect("answered").turned, Turned::To { next: 1 });
        assert_eq!(store.ran(At::Start), a_broker);
        program.ends();
    }
}
