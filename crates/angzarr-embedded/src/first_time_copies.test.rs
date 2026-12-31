//! Two copies of a policy at one event, over the store that they share, and what the
//! note of a compensation does not close.
//!
//! Why: a copy cannot see that another is at its event. What it goes by is their store,
//! and by then the other may be anywhere: before its note, past it, or done with the event.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::Publish as _;
use angzarr_ports::faulty::Fault;
use angzarr_ports::{BoxFuture, EventRead as _, Mark, StreamRef, Write};
use angzarr_proto::unreachable;
use angzarr_proto_transport_distributed::v1 as wire;
use tokio::sync::Notify;

use super::direct_tests::{does, message, notes, unanswered, Does, Live, Rule, World};
use super::feeds_tests::{deleted, there, Broker, POLICY};
use super::first_time_tests::{
    at, here, is_noted, letters, put_back, recorded, rule, stands, trying, until, Door, Files,
    Kept, Kind, Recording, BANK, COMPENSATION, NOTED, STOCK,
};
use crate::angzarr_router::error::CodedError;
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::cover;
use crate::v1::{Cover, ReferenceBook};

/// Two copies of the policy over one store, both given the event 10 and at work on it.
struct Two<S> {
    store: Arc<FaultyStore<S>>,
    there: Arc<World>,
    doors: [Door; 2],
    copies: [World; 2],
    gates: [Arc<Notify>; 2],
    told: [Arc<std::sync::atomic::AtomicUsize>; 2],
    lives: Vec<Live>,
}

/// [`Two`], the event of each commanding the stock, and sending `more`.
async fn both_at_it<S: Kept>(store: S, more: bool) -> Two<S> {
    let store = Arc::new(FaultyStore::new(store));
    let broker = Broker::default();
    broker.brings_each_to_another(2);
    let there = there(&broker);
    let gates = [(); 2].map(|()| Arc::new(Notify::new()));
    let doors = [(); 2].map(|()| Door::of(&there));
    let rules = [0, 1].map(|nth| rule(Kind::Policy, more, Some(&gates[nth])));
    let told = [0, 1].map(|nth| Arc::clone(&rules[nth].1));
    let mut rules = rules.into_iter().map(|(rule, _)| rule);
    let copies = [0, 1].map(|nth| trying(2, &doors[nth], &broker, rules.next().expect("two")));
    let mut lives = vec![there.started().await];
    for copy in &copies {
        lives.push(copy.started_over(&store).await);
    }
    until("both are fed", async || broker.opened(2)).await;
    there.records("bank", BANK, 10).await;
    let asked = async || copies.iter().all(|copy| copy.asked(POLICY) == [10]);
    until("both are asked", asked).await;
    Two {
        store,
        there,
        doors,
        copies,
        gates,
        told,
        lives,
    }
}

impl<S: Kept> Two<S> {
    /// The one's command is refused; the other's is met as `other` says.
    fn meets(&self, other: impl IntoIterator<Item = Does>) {
        let stock = cover("stock", STOCK);
        self.copies[0].desk.answers(&stock, [Does::Refuses]);
        self.copies[1].desk.answers(&stock, other);
    }

    async fn compensated(&self) {
        let compensated = async || self.there.recorded("bank", BANK) == [10, COMPENSATION];
        until("compensated", compensated).await;
    }

    /// How often the other copy's command was at the stock.
    fn sent_by_the_other(&self) -> usize {
        let desk = &self.copies[1].desk;
        desk.reached(&cover("stock", STOCK)).len()
    }

    async fn stands_at(&self, next: u64) {
        until("handled", async || stands(&self.store).await == next).await;
        for live in &self.lives {
            live.quiet().await;
        }
    }
}

// ------------------------------------------------------- the slower copy sends nothing

/// Why (C-2381, "is slow"): one copy has compensated and hangs. The other was given the
/// event before that, and comes to its command afterwards: it finds the note.
async fn after_the_note<S: Kept>(store: S) {
    let two = both_at_it(store, false).await;
    two.meets([]);
    two.doors[0].says.keeps_answers.store(true, SeqCst);
    two.gates[0].notify_one();
    two.compensated().await;
    two.gates[1].notify_one();
    until("handled", async || stands(&two.store).await == 2).await;
    assert_eq!(two.sent_by_the_other(), 0);
    assert_eq!(recorded(&two.store, STOCK).await, 0);
    assert!(two.doors[1].reads() > 0);
}

/// Why (C-2381): the one copy is done with the event, and the write that says so took its
/// note with it. The other's policy answers only then. That it finds no note says nothing:
/// its handler no longer stands at the event, so the rest of it is dropped.
async fn after_the_event<S: Kept>(store: S) {
    let two = both_at_it(store, false).await;
    two.meets([]);
    two.gates[0].notify_one();
    two.compensated().await;
    until("the one is done", async || stands(&two.store).await == 2).await;
    two.gates[1].notify_one();
    two.stands_at(2).await;
    assert_eq!(two.sent_by_the_other(), 0);
    assert_eq!(recorded(&two.store, STOCK).await, 0);
    assert_eq!(two.doors[1].reads(), 0, "its own store says so");
    let copies = &two.copies;
    assert_eq!(copies.iter().map(World::alerts).sum::<usize>(), 0);
    assert_eq!(letters(&two.store).await, []);
}

/// Why (C-2381): a copy looked, found nothing, and its target was away. Before it tries
/// again the other has compensated, and may be done (`and_is_done`) or not. What
/// was found before the first try holds for that one alone.
async fn between_two_tries<S: Kept>(store: S, and_is_done: bool) {
    let two = both_at_it(store, false).await;
    two.meets([Does::Away]);
    let hangs = &two.doors[0].says.keeps_answers;
    hangs.store(!and_is_done, SeqCst);
    two.gates[1].notify_one();
    until("one try", async || two.sent_by_the_other() == 1).await;
    two.gates[0].notify_one();
    two.compensated().await;
    until("handled", async || stands(&two.store).await == 2).await;
    if and_is_done {
        two.stands_at(2).await;
    }
    assert_eq!(two.sent_by_the_other(), 1, "done: {and_is_done}");
    assert_eq!(recorded(&two.store, STOCK).await, 0);
}

/// Why (C-2381): the one has compensated and hangs, and then the event's stream is deleted,
/// its compensation with it. Of the look there is left the delete's mark, which says that
/// the event is gone: a command sent for it now would stand with nothing to undo it.
async fn after_the_delete<S: Kept>(store: S) {
    let two = both_at_it(store, false).await;
    two.meets([]);
    two.doors[0].says.keeps_answers.store(true, SeqCst);
    two.gates[0].notify_one();
    two.compensated().await;
    deleted(&two.there, BANK).await;
    two.gates[1].notify_one();
    until("told of the delete", async || stands(&two.store).await == 3).await;
    assert_eq!(two.sent_by_the_other(), 0);
    assert_eq!(recorded(&two.store, STOCK).await, 0);
    assert_eq!(letters(&two.store).await, []);
    assert_eq!(two.copies.iter().map(World::alerts).sum::<usize>(), 0);
}

/// Each of them, on a store of its own that `fresh` makes.
async fn every_order<S: Kept>(fresh: impl AsyncFn() -> S) {
    after_the_note(fresh().await).await;
    after_the_delete(fresh().await).await;
    after_the_event(fresh().await).await;
    for and_is_done in [true, false] {
        between_two_tries(fresh().await, and_is_done).await;
    }
}

/// Why: see [`after_the_note`], [`after_the_delete`], [`after_the_event`] and
/// [`between_two_tries`].
#[tokio::test(start_paused = true)]
async fn a_slower_copy_does_not_send_what_the_other_compensated() {
    every_order(async || MemoryStore::new()).await;
}

/// Why: position and note are read as one there, by a statement of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slower_copy_does_not_send_what_the_other_compensated_over_sqlite() {
    let files = Files::new();
    every_order(async || files.another().await).await;
}

/// Why: as over SQLite; this is the store that several copies of a policy share.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slower_copy_does_not_send_what_the_other_compensated_over_postgres() {
    every_order(crate::server_tests::store).await;
}

/// Why: a copy whose command was refused, while another's was accepted and its event
/// counted as handled, must not decline what stands. It compensates with nothing, for
/// its note is refused.
#[tokio::test(start_paused = true)]
async fn a_copy_that_comes_second_compensates_nothing() {
    let two = both_at_it(MemoryStore::new(), false).await;
    // The target refuses the one, and takes the other's before the one has noted that.
    let late = Arc::new(Notify::new());
    two.meets([]);
    let held = Arc::clone(&late);
    two.store.hold_note(async move { held.notified().await });
    two.gates[0].notify_one();
    until("told", async || two.told[0].load(SeqCst) == 1).await;
    two.gates[1].notify_one();
    until("handled", async || stands(&two.store).await == 1).await;
    late.notify_one();
    two.stands_at(1).await;
    assert_eq!(recorded(&two.store, STOCK).await, 1, "the hold stands");
    let bank = two.there.recorded("bank", BANK);
    assert_eq!(bank, [10], "and no decline of it");
    assert_eq!(letters(&two.store).await, []);
    assert_eq!(two.copies.iter().map(World::alerts).sum::<usize>(), 0);
}

/// Why (C-2381): one copy alone. It compensated and died, and the event's stream was deleted
/// since. The event's own message comes before that of the delete.
#[tokio::test(start_paused = true)]
async fn an_event_that_was_deleted_after_its_compensation_sends_no_command_again() {
    for kind in [Kind::Policy, Kind::Reactor] {
        let (broker, there, _door, here) = dies_compensated(kind).await;
        let before = here.desk.reached(&cover("stock", STOCK)).len();
        deleted(&there, BANK).await;
        broker.breaks();
        let live = here.started().await;
        until("handled", async || stands(&here.store).await == 2).await;
        live.quiet().await;
        let reached = here.desk.reached(&cover("stock", STOCK)).len();
        assert_eq!(reached, before, "{kind:?}: no command again");
        assert_eq!(recorded(&here.store, STOCK).await, 0, "{kind:?}");
        assert_eq!(letters(&here.store).await, [], "{kind:?}");
    }
}

// ------------------------------------------------ what stays (docs/intent/handlers)
//
// Why: the page names each of these as a known limit. The day that one of them fails
// here, the page is to say so no more.

/// Why (known limit): a copy that has looked, and whose command is on its way as the
/// other's is refused and compensated, has it accepted: both stand.
#[tokio::test(start_paused = true)]
async fn a_command_on_its_way_as_the_other_copy_compensates_stands_beside_it() {
    let two = both_at_it(MemoryStore::new(), false).await;
    let [_, other] = &two.copies;
    // It is at the target, which takes it once another stock is commanded.
    two.meets([Does::Meets]);
    two.gates[1].notify_one();
    until("on its way", async || two.sent_by_the_other() == 1).await;
    two.gates[0].notify_one();
    two.compensated().await;
    let elsewhere = cover("stock", 1);
    other.desk.answers(&elsewhere, [Does::Meets]);
    let meets = (
        Some(elsewhere),
        &message("stock", "Do", 1),
        Some(crate::toys::another_id()),
    );
    other.desk.decided(meets).await.expect("taken");
    two.stands_at(2).await;
    assert_eq!(recorded(&two.store, STOCK).await, 1);
}

/// Why (known limit): the other order. The one is refused; the other's command is
/// accepted, and that copy is at its next message still, so nothing says that the event
/// is handled. The one notes that it compensates, and does: both stand.
#[tokio::test(start_paused = true)]
async fn a_command_taken_before_the_note_stands_beside_the_compensation() {
    let two = both_at_it(MemoryStore::new(), true).await;
    let late = Arc::new(Notify::new());
    let held = Arc::clone(&late);
    two.store.hold_note(async move { held.notified().await });
    two.meets([]);
    let next = cover("stock", NOTED);
    two.copies[1].desk.answers(&next, [Does::Hangs]);
    two.gates[0].notify_one();
    until("told", async || two.told[0].load(SeqCst) == 1).await;
    two.gates[1].notify_one();
    let taken = async || recorded(&two.store, STOCK).await == 1;
    until("taken", taken).await;
    assert_eq!(stands(&two.store).await, 0, "not handled yet");
    late.notify_one();
    two.compensated().await;
}

/// Why (known limit): one copy alone. Its compensation got no answer, and is still on its
/// way when the event is given again: the look finds none, the command is sent and
/// accepted, and then the compensation is recorded.
#[tokio::test(start_paused = true)]
async fn a_compensation_that_lands_late_stands_beside_the_command() {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let here = here(&door, &broker, rule(Kind::Policy, false, None).0);
    (here.desk).answers(&cover("stock", STOCK), [Does::Refuses]);
    let let_in = Arc::new(Notify::new());
    *door.says.late.lock().unwrap() = Some(Arc::clone(&let_in));
    let _bank = there.started().await;
    let live = here.started().await;
    there.records("bank", BANK, 10).await;
    until("given up", async || !here.letters().is_empty()).await;
    let which = crate::toys::Which::Handler(POLICY.to_string());
    let back = here.kernel.put_back(&*here.store, Some(which)).await;
    assert_eq!(back.expect("put back").put_back.len(), 1);
    let taken = async || recorded(&here.store, STOCK).await == 1;
    until("sent again, and taken", taken).await;
    assert!(door.reads() > 0, "it was looked for");
    let_in.notify_one();
    until("handled", async || stands(&here.store).await == 2).await;
    live.quiet().await;
    assert_eq!(there.recorded("bank", BANK), [10, COMPENSATION]);
}

/// A handler of `kind` that compensated its event and died before it had saved that.
async fn dies_compensated(kind: Kind) -> (Broker, Arc<World>, Door, World) {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let here = here(&door, &broker, rule(kind, false, None).0);
    (here.desk).answers(&cover("stock", STOCK), [Does::Refuses]);
    let away = std::iter::repeat_n(Fault::Unavailable, 99);
    here.store.fail([Fault::Sound].into_iter().chain(away));
    let bank = there.started().await;
    let live = here.started().await;
    there.records("bank", BANK, 10).await;
    let compensated = async || there.recorded("bank", BANK) == [10, COMPENSATION];
    until("compensated", compensated).await;
    live.crash().await;
    bank.quiet().await;
    here.store.fail([]);
    assert!(is_noted(&here.store).await);
    (broker, there, door, here)
}

/// Why (known limit): a store that lost the note of a compensation that is out has the
/// command sent again. So it is after a backup is put back, after an export and import,
/// and after an upgrade from a release that notes nothing, where a copy of that release
/// compensated last.
#[tokio::test(start_paused = true)]
async fn a_store_that_lost_the_note_has_the_command_sent_again() {
    let (broker, _there, _door, here) = dies_compensated(Kind::Policy).await;
    let bank = cover("bank", BANK);
    for (expected, next) in [(0, 1), (1, 0)] {
        let moves = [Mark {
            stream: at(&bank).stream,
            expected,
            next,
        }];
        let lost = here.store.inner();
        let put = angzarr_ports::EventStore::write(lost, Write::marks(POLICY, &moves));
        put.await.expect("put");
    }
    assert!(!is_noted(&here.store).await);
    broker.breaks();
    let live = here.started().await;
    until("handled", async || stands(&here.store).await == 2).await;
    live.quiet().await;
    assert_eq!(recorded(&here.store, STOCK).await, 1, "both stand");
}

// -------------------------------------------------------------------- at random

/// The two that the event 10 commands, each of which may be refused.
const STOCKS: [u128; 2] = [7, 8];
const UNIT: Duration = Duration::from_millis(100);

/// What targets, the bank and copies do in one run, and in which order that came.
struct Run {
    draws: Mutex<u64>,
    /// True for a compensation recorded, false for a command at its target; of which.
    log: Mutex<Vec<(bool, u128)>>,
    calm: std::sync::atomic::AtomicBool,
}

impl Run {
    /// The next number below `below` (xorshift).
    fn draw(&self, below: u64) -> u64 {
        let mut state = self.draws.lock().unwrap();
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state % below
    }

    fn is_calm(&self) -> bool {
        self.calm.load(SeqCst)
    }

    fn logs(&self, compensated: bool, of: u128) {
        self.log.lock().unwrap().push((compensated, of));
    }

    async fn rests(&self) {
        let units = self.draw(40).saturating_sub(15);
        tokio::time::sleep(UNIT * units as u32).await;
    }

    /// What the stock makes of a message, after some time.
    async fn meets(&self, stream: Cover) -> Does {
        let of = of_root(&stream);
        self.logs(false, of);
        if self.is_calm() {
            return Does::Takes;
        }
        self.rests().await;
        match self.draw(20) {
            0..=8 if STOCKS.contains(&of) => Does::Refuses,
            9..=11 => Does::Late,
            12..=13 => Does::Away,
            _ => Does::Takes,
        }
    }

    /// What becomes of a compensation: it may be lost, or its answer may.
    async fn records(
        &self,
        fact: ReferenceBook,
        recording: Recording,
    ) -> Result<wire::Accepted, CodedError> {
        let shaky = !self.is_calm();
        if shaky {
            self.rests().await;
        }
        if shaky && self.draw(5) == 0 {
            return Err(unanswered("bank", unreachable::NOT_RUNNING));
        }
        let accepted = recording.await;
        let compensation = fact.page.expect("a page").payload.expect("a payload");
        let value = u64::from_be_bytes(compensation.value[..].try_into().expect("a value"));
        self.logs(true, u128::from(value - COMPENSATIONS));
        if shaky {
            self.rests().await;
        }
        match shaky && self.draw(4) == 0 {
            true => Err(unanswered("bank", unreachable::TIMEOUT)),
            false => Ok(accepted),
        }
    }
}

/// A compensation's value is this and the root of the command's stream.
const COMPENSATIONS: u64 = 1000;

fn of_root(stream: &Cover) -> u128 {
    let root = stream.root.as_ref().expect("a root");
    u128::from(*root.value.last().expect("bytes"))
}

/// A copy of the policy of the random runs.
fn at_random(run: &Arc<Run>, there: &Arc<World>, broker: &Broker) -> World {
    let door = Door::of(there);
    let of = Arc::clone(run);
    let chance = move |fact, recording| -> BoxFuture<'static, _> {
        let run = Arc::clone(&of);
        Box::pin(async move { run.records(fact, recording).await })
    };
    assert!(door.says.chance.set(Box::new(chance)).is_ok());
    let rule = Rule::new((POLICY, "bank"), |value, _| match value {
        10 => {
            let mut all = STOCKS.map(|stock| does("stock", stock, 10)).to_vec();
            all.push(notes("stock", NOTED, 10));
            all
        }
        _ => Vec::new(),
    });
    let rule = rule.sending("test.bank.v1.Note").refused(|refused| {
        let command = refused.command.as_ref().expect("a command");
        let of = of_root(command.cover.as_ref().expect("a cover"));
        Some(message("bank", "Note", COMPENSATIONS + of as u64))
    });
    let copy = trying(2, &door, broker, rule);
    let of = Arc::clone(run);
    let chance = move |stream| -> BoxFuture<'static, Does> {
        let run = Arc::clone(&of);
        Box::pin(async move { run.meets(stream).await })
    };
    assert!(copy.desk.chance.set(Box::new(chance)).is_ok());
    copy
}

/// One thing that befalls the `copies`, `drawn`.
async fn befalls(
    (run, there, broker): (&Run, &World, &Broker),
    (copies, lives): (&[World], &mut [Live]),
    store: &Arc<FaultyStore<MemoryStore>>,
) {
    match run.draw(10) {
        0..=2 => {
            let nth = run.draw(copies.len() as u64) as usize;
            let live = copies[nth].started_over(store).await;
            std::mem::replace(&mut lives[nth], live).crash().await;
            broker.breaks();
        }
        3 => broker.breaks(),
        4 => {
            let bank = cover("bank", BANK);
            let stream = StreamRef::try_from(&bank).expect("a stream");
            let events = there.store.read(stream, 0, Some(1)).await.expect("read");
            let sent = broker.publish(&bank, &events.pages).await;
            sent.expect("the broker takes it");
        }
        5 | 6 => {
            let faults = [Fault::Unavailable, Fault::LandsThenFails, Fault::Sound];
            store.fail((0..run.draw(4)).map(|_| faults[run.draw(3) as usize].clone()));
        }
        7 => put_back(&copies[0].kernel, store).await,
        _ => {}
    }
}

/// `copies` of the policy at one event, whatever befalls them; then all is calm, and the
/// event is handled. No command may reach its target once its compensation is recorded.
async fn runs(seed: u64, copies: usize) {
    let broker = Broker::default();
    broker.brings_each_to_another(1 + (seed % 3) as usize);
    let there = there(&broker);
    let run = Arc::new(Run {
        draws: Mutex::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
        log: Mutex::default(),
        calm: false.into(),
    });
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let _bank = there.started().await;
    let copies: Vec<World> = (0..copies)
        .map(|_| at_random(&run, &there, &broker))
        .collect();
    let mut lives = Vec::new();
    for copy in &copies {
        lives.push(copy.started_over(&store).await);
    }
    there.records("bank", BANK, 10).await;
    for _ in 0..12 {
        tokio::time::sleep(UNIT * run.draw(60) as u32).await;
        befalls((&run, &there, &broker), (&copies, &mut lives), &store).await;
    }
    run.calm.store(true, SeqCst);
    store.fail([]);
    until("all handled", async || {
        put_back(&copies[0].kernel, &store).await;
        let end = there.recorded("bank", BANK).len() as u64;
        stands(&store).await == end && letters(&store).await.is_empty()
    })
    .await;
    let log = run.log.lock().unwrap().clone();
    for of in STOCKS {
        let compensated = log.iter().position(|one| *one == (true, of));
        let after = compensated.map_or(&[][..], |at| &log[at..]);
        let sent = after.contains(&(false, of));
        assert!(!sent, "seed {seed}, {} copies: {log:?}", copies.len());
        let taken = recorded(&store, of).await > 0;
        assert!(taken || compensated.is_some(), "seed {seed}: answered");
    }
}

/// Why: the orders above are the ones that somebody thought of. These are drawn: crashes,
/// lost answers, writes that fail or land unsaid, an event sent twice, a dead letter put
/// back, with one copy to three. The seeds are fixed.
#[tokio::test(start_paused = true)]
async fn no_command_is_sent_after_its_compensation_whatever_befalls_the_copies() {
    for copies in 1..=3 {
        for seed in 1..=20 {
            runs(seed, copies).await;
        }
    }
}
