//! Why: an event that a broker brings for the first time has nothing to be looked for
//! where its aggregate is, in another process; one whose command was refused and
//! compensated has, whatever crashed since (HANDLER-REFUSED-002). The one is told from
//! the other by a note in the handler's own store, which is written before the
//! compensation goes out.
//!
//! `there` has the bank and publishes. `here` has the policy of it, in a store of its own:
//! its events 10 command stock 7, whose refusal it compensates in the bank. Each copy of
//! the policy reaches the bank by a door of its own.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::Publish as _;
use angzarr_ports::faulty::{At, Fault};
use angzarr_ports::{
    BoxFuture, Cause, CommitNotify, DeadLetterStore, EventRead, PositionKey, Purge, Slice,
    StoreError, StreamRef,
};
use angzarr_proto_transport_distributed::v1 as wire;
use tokio::sync::Notify;

use super::direct_tests::{does, message, notes, unanswered, Does, Rule, World};
use super::feeds_tests::{there, Broker, POLICY};
use crate::angzarr_router::error::{Code, CodedError};
use crate::angzarr_router::Deadline;
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::cover;
use crate::v1::{AngzarrReason, CommandBook, Cover, ReferenceBook};
use crate::{Kernel, Registry, Remote, Settings};
use angzarr_proto::unreachable;

const BANK: u128 = 3;
/// What the event 10 commands, and where else it may send a note.
const STOCK: u128 = 7;
const NOTED: u128 = 9;
const COMPENSATION: u64 = 99;

/// How the coordinator of the bank answers one copy of the policy here.
#[derive(Clone)]
struct Door {
    bank: Arc<World>,
    says: Arc<Says>,
}

#[derive(Default)]
struct Says {
    /// How often it was asked to read the bank's events.
    reads: AtomicUsize,
    /// Nothing gets through.
    away: AtomicBool,
    /// A fact is brought to it, and goes no further.
    holds_facts: AtomicBool,
    /// It records a fact, and its answer does not come.
    keeps_answers: AtomicBool,
    /// How many facts were brought to it.
    facts: AtomicUsize,
}

impl Door {
    fn of(bank: &Arc<World>) -> Door {
        Door {
            bank: Arc::clone(bank),
            says: Arc::default(),
        }
    }

    fn reads(&self) -> usize {
        self.says.reads.load(SeqCst)
    }

    fn facts(&self) -> usize {
        self.says.facts.load(SeqCst)
    }

    /// It answers everything from now on, and is counted anew.
    fn opens(&self) {
        for shut in [
            &self.says.away,
            &self.says.holds_facts,
            &self.says.keeps_answers,
        ] {
            shut.store(false, SeqCst);
        }
        self.says.reads.store(0, SeqCst);
    }
}

impl wire::CommandHandlerCoordinatorService for Door {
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
            self.says.facts.fetch_add(1, SeqCst);
            if self.says.away.load(SeqCst) {
                return Err(unanswered("bank", unreachable::NOT_RUNNING));
            }
            if self.says.holds_facts.load(SeqCst) {
                std::future::pending::<()>().await;
            }
            let world = &self.bank;
            let recorded =
                (world.kernel).record_any(&*world.store, book.clone(), crate::toys::at(5000));
            let recorded = recorded.await.expect("recorded");
            if self.says.keeps_answers.load(SeqCst) {
                std::future::pending::<()>().await;
            }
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

impl EventRead for Door {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.says.reads.fetch_add(1, SeqCst);
        match self.says.away.load(SeqCst) {
            true => Err(StoreError::transient(Cause::new("test-away", []))),
            false => self.bank.store.read(stream, from, to).await,
        }
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.bank.store.covers(aggregate).await
    }
}

/// The policy, sending `more` for the event 10 beside its command, and how often it was
/// told of a refusal. The gate lets it go on with its first event.
fn rule(kind: Kind, more: bool, gate: Option<&Arc<Notify>>) -> (Rule, Arc<AtomicUsize>) {
    let told = Arc::new(AtomicUsize::new(0));
    let heard = Arc::clone(&told);
    let rule = Rule::new((POLICY, "bank"), move |value, _| match (value, more) {
        (10, true) => vec![does("stock", STOCK, value), notes("stock", NOTED, value)],
        (10, false) => vec![does("stock", STOCK, value)],
        _ => Vec::new(),
    });
    let rule = rule.sending("test.bank.v1.Note").refused(move |_| {
        heard.fetch_add(1, SeqCst);
        Some(message("bank", "Note", COMPENSATION))
    });
    let rule = match kind {
        Kind::Policy => rule,
        Kind::Reactor => rule.reactor(),
    };
    match gate {
        Some(gate) => (rule.working_until(gate), told),
        None => (rule, told),
    }
}

/// What the handler here is.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Policy,
    Reactor,
}

/// Tokio's clock, whose time of day passes too: a reactor's start is over by it.
struct Passing(tokio::time::Instant);

impl crate::Time for Passing {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::Timestamp {
        let since = angzarr_ports::TimeLimit::from(self.steady());
        crate::Timestamp::UNIX_EPOCH + angzarr_ports::SignedDuration::from(since)
    }

    fn steady(&self) -> Duration {
        self.0.elapsed()
    }
}

/// A process of the policy, fed by `broker` and reaching the bank by `door`.
fn here(door: &Door, broker: &Broker, rule: Rule) -> World {
    let mut registry = Registry::new();
    let remote = Remote::new(door.clone()).events(door.clone());
    registry.remote("bank", remote).expect("registered");
    let feeds = Arc::new(broker.clone());
    World::set(registry, 0, [rule], |settings: Settings| {
        let time = Arc::new(Passing(tokio::time::Instant::now()));
        settings.fed_by(&["bank"], feeds).time_with(time)
    })
}

// ----------------------------------------------------- the stores of the policy

/// A store that a handler's records can be in.
trait Kept: crate::Store + DeadLetterStore + Purge + CommitNotify + 'static {}
impl<S: crate::Store + DeadLetterStore + Purge + CommitNotify + 'static> Kept for S {}

fn at(bank: &Cover) -> PositionKey<'_> {
    PositionKey {
        handler: POLICY,
        stream: StreamRef::try_from(bank).expect("a stream"),
    }
}

async fn stands<S: Kept>(store: &FaultyStore<S>) -> u64 {
    store
        .inner()
        .position(at(&cover("bank", BANK)))
        .await
        .expect("read")
}

async fn is_noted<S: Kept>(store: &FaultyStore<S>) -> bool {
    let bank = cover("bank", BANK);
    let noted = store.inner().is_compensation_noted(at(&bank));
    noted.await.expect("read")
}

/// How many events the stock `n` has.
async fn recorded<S: Kept>(store: &FaultyStore<S>, n: u128) -> u64 {
    let stream = cover("stock", n);
    let head = (store.inner()).head(StreamRef::try_from(&stream).expect("a stream"));
    head.await.expect("read").next_sequence
}

/// Until `so`. The clock may be a real one: what a test waits for comes in
/// milliseconds, but for a try again, which comes after a second. A reactor's start whose
/// copy died is over after seventy, and there the clock is tokio's.
async fn until(what: &str, so: impl AsyncFn() -> bool) {
    let comes = async {
        while !so().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let comes = tokio::time::timeout(Duration::from_secs(200), comes).await;
    comes.unwrap_or_else(|_| panic!("it never came: {what}"));
}

// ------------------------------------------------------------- the crash points

/// Where the first copy of the policy dies at the event 10.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Dies {
    /// Its command is at the target, or on its way.
    BeforeTheAnswer,
    /// It knows of the refusal, and its store is away.
    BeforeTheNote,
    /// The note is there, and it was not told so.
    NoteUnsaid,
    BeforeTheCompensation,
    /// The compensation is recorded, and it was not told so.
    BeforeItsAnswer,
    BeforeThePosition,
}

impl Dies {
    const EVERY: [Dies; 6] = [
        Dies::BeforeTheAnswer,
        Dies::BeforeTheNote,
        Dies::NoteUnsaid,
        Dies::BeforeTheCompensation,
        Dies::BeforeItsAnswer,
        Dies::BeforeThePosition,
    ];

    fn is_compensated(self) -> bool {
        matches!(self, Dies::BeforeItsAnswer | Dies::BeforeThePosition)
    }

    fn is_noted(self) -> bool {
        !matches!(self, Dies::BeforeTheAnswer | Dies::BeforeTheNote)
    }

    /// Has the first copy come no further than here.
    fn stops<S: Kept>(self, here: &World, store: &FaultyStore<S>, door: &Door) {
        let answer = match self {
            Dies::BeforeTheAnswer => Does::Hangs,
            _ => Does::Refuses,
        };
        here.desk.answers(&cover("stock", STOCK), [answer; 99]);
        let away = |after: Option<Fault>| {
            let away = std::iter::repeat_n(Fault::Unavailable, 99);
            store.fail(after.into_iter().chain(away));
        };
        match self {
            Dies::BeforeTheAnswer => {}
            Dies::BeforeTheNote => away(None),
            Dies::NoteUnsaid => away(Some(Fault::LandsThenFails)),
            Dies::BeforeTheCompensation => door.says.holds_facts.store(true, SeqCst),
            Dies::BeforeItsAnswer => door.says.keeps_answers.store(true, SeqCst),
            Dies::BeforeThePosition => away(Some(Fault::Sound)),
        }
    }

    /// Whether the first copy is there: `told` of the refusal so often, its `noting`
    /// begun or not.
    async fn is_there(self, (here, there): (&World, &World), door: &Door, noted: bool) -> bool {
        let compensated = there.recorded("bank", BANK).contains(&COMPENSATION);
        match self {
            Dies::BeforeTheAnswer => !here.desk.reached(&cover("stock", STOCK)).is_empty(),
            Dies::BeforeTheNote | Dies::NoteUnsaid => noted,
            Dies::BeforeTheCompensation => door.facts() > 0,
            Dies::BeforeItsAnswer | Dies::BeforeThePosition => compensated,
        }
    }
}

/// Why (C-2252, C-2299, C-2381): the policy's process dies at each point of the way from
/// a command to the event counted as handled, and the target would take the command
/// afterwards. Where the compensation is recorded, the hold and its decline would both
/// stand; where it is not, nobody has declined, and a command that is not sent is lost.
/// And only an event that had come so far costs a read where the bank is.
async fn dies<S: Kept>(kind: Kind, dies: Dies, store: Arc<FaultyStore<S>>) {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let (rule, told) = rule(kind, false, None);
    let here = here(&door, &broker, rule);
    dies.stops(&here, &store, &door);
    let noting = Arc::new(AtomicBool::new(false));
    let begun = Arc::clone(&noting);
    store.before(At::Note, move |_| begun.store(true, SeqCst));
    let _banks = there.started().await;
    let live = here.started_over(&store).await;

    there.records("bank", BANK, 10).await;
    let is_there = async || {
        let noted = match dies {
            Dies::BeforeTheNote => noting.load(SeqCst),
            _ => is_noted(&store).await,
        };
        dies.is_there((&here, &there), &door, noted).await
    };
    until("where it dies", is_there).await;
    live.crash().await;
    broker.breaks();
    assert_eq!(stands(&store).await, 0, "{dies:?}: and nothing says so");
    assert_eq!(is_noted(&store).await, dies.is_noted(), "{dies:?}");
    let compensated = there.recorded("bank", BANK).contains(&COMPENSATION);
    assert_eq!(compensated, dies.is_compensated(), "{dies:?}");
    store.fail([]);
    door.opens();
    here.desk.answers(&cover("stock", STOCK), []);
    let sent = here.desk.reached(&cover("stock", STOCK));
    let before = told.load(SeqCst);

    let live = here.started_over(&store).await;
    let events = there.recorded("bank", BANK).len() as u64;
    until("the event handled", async || stands(&store).await == events).await;
    live.quiet().await;
    let again = here.desk.reached(&cover("stock", STOCK));
    let more = usize::from(!dies.is_compensated());
    assert_eq!(again.len(), sent.len() + more, "{dies:?}");
    assert!(again.iter().all(|one| one.id == sent[0].id), "one id");
    assert_eq!(recorded(&store, STOCK).await, more as u64, "{dies:?}");
    assert_eq!(told.load(SeqCst), before, "{dies:?}: refused no more");
    assert_eq!(there.recorded("bank", BANK).len() as u64, events);
    let looked = door.reads() > 0;
    assert_eq!(looked, dies.is_noted(), "{dies:?}: {} reads", door.reads());
    assert!(!is_noted(&store).await, "{dies:?}: handled");
}

/// Why a message of the event 10 fails that is not its command.
#[derive(Clone, Copy, Debug)]
enum Fails {
    /// The policy stays at the event.
    Late,
    /// The stream is over, and the policy goes on.
    Over,
}

impl Fails {
    /// What the other message's target does.
    fn target(self) -> Does {
        match self {
            Fails::Late => Does::Late,
            Fails::Over => {
                let over = AngzarrReason::StreamEnded.as_str_name();
                Does::Fails(Code::FailedPrecondition, over)
            }
        }
    }
}

/// The dead letters that `store` holds.
async fn letters<S: Kept>(store: &FaultyStore<S>) -> Vec<angzarr_ports::Letter> {
    let letters = store.inner().letters(None, None, None, usize::MAX);
    letters.await.expect("read")
}

/// Have an operator put back what the policy of `kernel` left, all of it.
async fn put_back<S: Kept>(kernel: &Kernel, store: &FaultyStore<S>) {
    let which = wire::replay_dead_letters_request::Which::Handler(POLICY.to_string());
    let mut back = (kernel.put_back(store, Some(which)).await).expect("put back");
    while let Some(one) = back.next().await {
        one.expect("told of");
    }
}

/// Why (C-2252, second row): the event of a command that was refused and compensated is
/// a dead letter for another of its messages. Put back, whether its policy waited at it or went
/// on, it must not bring the command again.
async fn is_put_back<S: Kept>(kind: Kind, fails: Fails, store: Arc<FaultyStore<S>>) {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let (rule, told) = rule(kind, true, None);
    let here = here(&door, &broker, rule);
    here.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    here.desk
        .answers(&cover("stock", NOTED), [fails.target(); 99]);
    let _banks = there.started().await;
    let live = here.started_over(&store).await;
    there.records("bank", BANK, 10).await;
    until("the dead letter", async || {
        !letters(&store).await.is_empty()
    })
    .await;
    live.quiet().await;
    let went_on = matches!(fails, Fails::Over);
    let stands_at = 2 * u64::from(went_on);
    until("where it waits", async || stands(&store).await == stands_at).await;
    assert_eq!(letters(&store).await[0].behind, went_on, "{fails:?}");
    assert_eq!(is_noted(&store).await, !went_on, "{fails:?}");
    door.opens();
    here.desk.answers(&cover("stock", NOTED), []);

    // It may be tried again for its compensation's event too, whenever that one comes.
    put_back(&here.kernel, &store).await;
    until("the event handled", async || stands(&store).await == 2).await;
    live.quiet().await;
    assert_eq!(letters(&store).await, [], "{fails:?}");
    assert_eq!(here.desk.reached(&cover("stock", STOCK)).len(), 1);
    assert_eq!(told.load(SeqCst), 1, "{fails:?}: told once");
    assert_eq!(recorded(&store, STOCK).await, 0);
    assert_eq!(recorded(&store, NOTED).await, 1, "{fails:?}: the other");
    assert!(door.reads() > 0, "{fails:?}: it was looked for");
}

/// Why: the sender of an event dies between the broker's taking it and its own record
/// of that, and it is sent once more, after all of it is done here. Its position says so.
async fn comes_again_once_it_is_handled<S: Kept>(kind: Kind, store: Arc<FaultyStore<S>>) {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let (rule, told) = rule(kind, false, None);
    let here = here(&door, &broker, rule);
    here.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    let _banks = there.started().await;
    let live = here.started_over(&store).await;
    there.records("bank", BANK, 10).await;
    until("both handled", async || stands(&store).await == 2).await;

    let bank = cover("bank", BANK);
    let stream = StreamRef::try_from(&bank).expect("a stream");
    let events = there.store.read(stream, 0, Some(1)).await.expect("read");
    let sent = broker.publish(&bank, &events.pages).await;
    sent.expect("the broker takes it");
    let answered = async || broker.owes_nothing(POLICY);
    until("the second message answered", answered).await;
    live.quiet().await;
    assert_eq!(here.desk.reached(&cover("stock", STOCK)).len(), 1);
    assert_eq!(told.load(SeqCst), 1);
    assert_eq!(there.recorded("bank", BANK), [10, COMPENSATION]);
    assert_eq!(door.reads(), 0, "the bank is not asked");
    assert!(!is_noted(&store).await);
}

/// Every row of the crash points, each on a store of its own that `fresh` makes.
async fn every_row<S: Kept>(kind: Kind, fresh: impl AsyncFn() -> S) {
    let store = async || Arc::new(FaultyStore::new(fresh().await));
    for at in Dies::EVERY {
        dies(kind, at, store().await).await;
    }
    for fails in [Fails::Late, Fails::Over] {
        is_put_back(kind, fails, store().await).await;
    }
    comes_again_once_it_is_handled(kind, store().await).await;
}

/// Why: see [`dies`], [`is_put_back`] and [`comes_again_once_it_is_handled`].
#[tokio::test(start_paused = true)]
async fn a_compensated_command_is_never_sent_again_whatever_crashes() {
    for kind in [Kind::Policy, Kind::Reactor] {
        every_row(kind, async || MemoryStore::new()).await;
    }
}

/// Why: the note is a column of the position's row, and what holds in memory is
/// nothing if a file's write takes it, or keeps it, another way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compensated_command_is_never_sent_again_over_sqlite() {
    let dir = test_dir::TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-first-time"));
    let nth = AtomicUsize::new(0);
    every_row(Kind::Policy, async || {
        let name = format!("{}.db", nth.fetch_add(1, SeqCst));
        let options = Default::default();
        let path = dir.path().join(name);
        let open = angzarr_store_sqlite::connect::to_write(&path, &options);
        angzarr_store_sqlite::SqliteStore::over(open.await.expect("open"))
    })
    .await;
}

/// Why: as over SQLite; this is the store that several copies of a policy share.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compensated_command_is_never_sent_again_over_postgres() {
    every_row(Kind::Policy, crate::server_tests::store).await;
}

// ------------------------------------------------------------ the first time

/// Why (ruling 776): a read over the network for each event delivered swamps the process
/// that has the events, and holds every handler up while it is away. Of many events,
/// each with its command, none costs one.
#[tokio::test(start_paused = true)]
async fn an_event_that_comes_for_the_first_time_asks_nothing_of_the_bank() {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let rule = Rule::new((POLICY, "bank"), |value, _| {
        vec![does("stock", STOCK, value)]
    });
    let here = here(&door, &broker, rule);
    let (banks, live) = (there.started().await, here.started().await);
    for value in 0..50 {
        there.records("bank", BANK, value).await;
        there.records("bank", BANK + 1, value).await;
    }
    banks.quiet().await;
    broker.is_empty_for(POLICY).await;
    live.quiet().await;
    assert_eq!(here.recorded("stock", STOCK).len(), 100);
    assert_eq!(door.reads(), 0);
}

/// Why: a new order must reach the stock while the process that took the order is
/// away: nothing that the policy needs is there. A refusal is met there too, and is
/// what has to wait.
#[tokio::test(start_paused = true)]
async fn a_new_events_command_goes_out_while_the_bank_is_away() {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let (rule, told) = rule(Kind::Policy, false, None);
    let here = here(&door, &broker, rule);
    let (_banks, live) = (there.started().await, here.started().await);
    door.says.away.store(true, SeqCst);
    there.records("bank", BANK, 10).await;
    until("handled", async || stands(&here.store).await == 1).await;
    assert_eq!(here.recorded("stock", STOCK), [10], "it went out");
    assert_eq!(door.reads(), 0);

    // Handled before in part, the next one waits for the bank, and is sent no more.
    here.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    there.records("bank", BANK, 10).await;
    until("looked for", async || door.reads() > 2).await;
    assert_eq!(here.desk.reached(&cover("stock", STOCK)).len(), 2);
    assert_eq!(stands(&here.store).await, 1, "it waits");
    here.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    door.opens();
    until("handled", async || stands(&here.store).await == 3).await;
    live.quiet().await;
    assert_eq!(there.recorded("bank", BANK), [10, 10, COMPENSATION]);
    assert_eq!(
        told.load(SeqCst),
        2,
        "nobody had declined, so it was decided"
    );
}

// ------------------------------------------- two copies at one event at once

/// Two copies of the policy over one store, both given the event 10 and at work on it.
struct Two {
    there: Arc<World>,
    doors: [Door; 2],
    copies: [World; 2],
    gates: [Arc<Notify>; 2],
    told: [Arc<AtomicUsize>; 2],
    lives: Vec<super::direct_tests::Live>,
}

async fn both_at_it() -> Two {
    let broker = Broker::default();
    broker.brings_each(2);
    let there = there(&broker);
    let gates = [(); 2].map(|()| Arc::new(Notify::new()));
    let doors = [(); 2].map(|()| Door::of(&there));
    let rules = [0, 1].map(|nth| rule(Kind::Policy, false, Some(&gates[nth])));
    let told = [0, 1].map(|nth| Arc::clone(&rules[nth].1));
    let mut rules = rules.into_iter().map(|(rule, _)| rule);
    let copies = [0, 1].map(|nth| here(&doors[nth], &broker, rules.next().expect("two")));
    let mut lives = vec![there.started().await];
    for copy in &copies {
        lives.push(copy.started_over(&copies[0].store).await);
    }
    there.records("bank", BANK, 10).await;
    let asked = async || copies.iter().all(|copy| copy.asked(POLICY) == [10]);
    until("both are asked", asked).await;
    Two {
        there,
        doors,
        copies,
        gates,
        told,
        lives,
    }
}

impl Two {
    fn stock(&self) -> Vec<u64> {
        self.copies[0].recorded("stock", STOCK)
    }

    async fn stands_at(&self, next: u64) {
        let store = &self.copies[0].store;
        until("handled", async || stands(store).await == next).await;
        for live in &self.lives {
            live.quiet().await;
        }
    }
}

/// Why (C-2381, "is slow"): one copy has compensated and hangs. The other was given the
/// event before that, and comes to its command afterwards: it finds the note.
#[tokio::test(start_paused = true)]
async fn a_slower_copy_does_not_send_what_the_other_compensated() {
    let two = both_at_it().await;
    let [one, other] = &two.copies;
    one.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    two.doors[0].says.keeps_answers.store(true, SeqCst);
    two.gates[0].notify_one();
    let compensated = async || two.there.recorded("bank", BANK) == [10, COMPENSATION];
    until("compensated", compensated).await;
    two.gates[1].notify_one();
    until("handled", async || stands(&one.store).await == 2).await;
    assert_eq!(other.desk.reached(&cover("stock", STOCK)), []);
    assert_eq!(two.stock(), [0; 0]);
    assert!(two.doors[1].reads() > 0);
}

/// Why: a copy whose command was refused, while another's was accepted and its event
/// counted as handled, must not decline what stands. It compensates with nothing, for
/// its note is refused.
#[tokio::test(start_paused = true)]
async fn a_copy_that_comes_second_compensates_nothing() {
    let two = both_at_it().await;
    let [one, other] = &two.copies;
    // The target refuses the one, and takes the other's before the one has noted that.
    let late = Arc::new(Notify::new());
    one.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    let held = Arc::clone(&late);
    one.store.hold_note(async move { held.notified().await });
    two.gates[0].notify_one();
    until("told", async || two.told[0].load(SeqCst) == 1).await;
    two.gates[1].notify_one();
    until("handled", async || stands(&one.store).await == 1).await;
    late.notify_one();
    two.stands_at(1).await;
    assert_eq!(two.stock(), [10], "the hold stands");
    assert_eq!(
        two.there.recorded("bank", BANK),
        [10],
        "and no decline of it"
    );
    for copy in [one, other] {
        assert_eq!(copy.letters(), []);
        assert_eq!(copy.alerts(), 0);
    }
}

/// Why: what no note closes (docs/intent/handlers, "What stays"). A copy that has looked,
/// and whose command is on its way as the other's is refused and compensated, has it
/// accepted: both stand. The day that this fails, the page is to say so no more.
#[tokio::test(start_paused = true)]
async fn a_command_on_its_way_as_the_other_copy_compensates_stands_beside_it() {
    let two = both_at_it().await;
    let [one, other] = &two.copies;
    let stock = cover("stock", STOCK);
    // It is at the target, which takes it once another stock is commanded.
    other.desk.answers(&stock, [Does::Meets]);
    two.gates[1].notify_one();
    until("on its way", async || {
        !other.desk.reached(&stock).is_empty()
    })
    .await;
    one.desk.answers(&stock, [Does::Refuses]);
    two.gates[0].notify_one();
    let compensated = async || two.there.recorded("bank", BANK) == [10, COMPENSATION];
    until("compensated", compensated).await;
    let elsewhere = cover("stock", 1);
    other.desk.answers(&elsewhere, [Does::Meets]);
    let meets = (
        Some(elsewhere),
        &message("stock", "Do", 1),
        Some(crate::toys::another_id()),
    );
    other.desk.decided(meets).await.expect("taken");
    two.stands_at(2).await;
    assert_eq!(two.stock(), [10]);
}
