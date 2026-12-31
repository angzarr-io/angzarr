//! What a start brings of itself from the store's outbox: the events that a
//! crash, a stop or a suspension kept from their handlers, with no further event
//! of their streams (BUS-RUN-005), however many wait (BUS-RUN-006), and what it
//! leaves alone. What each kind of handler is given is bound to its scenarios in
//! angzarr-embedded-conformance.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::Report;
use angzarr_ports::contract::heard;
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::{BoxFuture, EventStore as _, Hearer, Spawn, StreamRef, Write};
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, CatchUpOutcome};
use futures_util::FutureExt as _;
use tokio::sync::{oneshot, Semaphore};

use super::tests::busy;
use super::{EventHandlers, OnTasks};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{
    account, away, Books, Scripted, Tasks, View, World, POLICY, PROJECTOR, RETRY,
};
use crate::testing::Logged;
use crate::toys::prelude::*;
use crate::toys::{accepted, another_id, at, command, cover, registry, Account, AccountCmd, Named};
use crate::v1::{Cover, EventPage, Sequence};
use crate::{CommandBookExt as _, OnRetryable, Payload as _};

/// Time enough for whatever is not held up.
const HOUR: Duration = Duration::from_secs(3600);

/// How long a call of a [`Summary`] may take.
const LIMIT: Duration = Duration::from_secs(60);

/// How many of the streams that waited a new event waits behind at most.
const AHEAD: usize = 256;

/// A projector that keeps what it was handed, each of it as it began, and works on
/// it until it is let on.
#[derive(Clone)]
struct Summary(Arc<Kept>);

struct Kept {
    name: String,
    handed: Mutex<Vec<(Cover, u64)>>,
    lets_on: Semaphore,
    /// It never answers its first call.
    hangs_first: bool,
}

impl Summary {
    fn named(name: &str, lets_on: usize, hangs_first: bool) -> Summary {
        Summary(Arc::new(Kept {
            name: name.to_string(),
            handed: Mutex::default(),
            lets_on: Semaphore::new(lets_on),
            hangs_first,
        }))
    }

    /// One that is held at whatever it is handed.
    fn held() -> Summary {
        Summary::named(PROJECTOR, 0, false)
    }

    /// One that nothing holds.
    fn free(name: &str) -> Summary {
        Summary::named(name, Semaphore::MAX_PERMITS, false)
    }

    fn goes_on(&self) {
        self.0.lets_on.add_permits(Semaphore::MAX_PERMITS / 2);
    }

    fn handed(&self) -> Vec<(Cover, u64)> {
        self.0.handed.lock().unwrap().clone()
    }

    /// The sequences it was handed of `stream`, in order.
    fn of(&self, stream: &Cover) -> Vec<u64> {
        let handed = self.handed().into_iter().filter(|(of, _)| of == stream);
        handed.map(|(_, sequence)| sequence).collect()
    }
}

impl cpb::ProjectorService for Summary {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        let book = crate::toys::handed(request);
        let stream = book.cover.unwrap_or_default();
        let hangs = {
            let mut handed = self.0.handed.lock().unwrap();
            let first = handed.is_empty();
            let each = book.pages.iter().map(EventPage::plain_sequence);
            handed.extend(each.map(|sequence| (stream.clone(), sequence)));
            first && self.0.hangs_first
        };
        Box::pin(async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            self.0.lets_on.acquire().await.expect("open").forget();
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl Named for Summary {
    fn name(&self) -> &str {
        &self.0.name
    }
}

/// An application with these projectors of the account, each call of them held to
/// [`LIMIT`].
fn summed_by(projectors: &[&Summary]) -> World {
    let mut registry = registry();
    for projector in projectors {
        let added = registry.handler_projector(&["account"], (*projector).clone());
        added.unwrap();
    }
    let spawn = Arc::new(crate::event_handler::tests::Tasks);
    World::new(registry, |settings| {
        settings.logic_within(LIMIT).spawn_on(spawn)
    })
}

fn hearer(name: &str) -> Hearer<'_> {
    Hearer {
        name,
        aggregate: "account",
    }
}

/// An event of the account, as its aggregate records one.
async fn an_event() -> EventPage {
    let world = World::projecting(&Scripted::default());
    world.commit(1).await;
    pages(&*world.store, &account()).remove(0)
}

/// `count` further events on `stream`, saved by a program that ended before it told
/// `hearers` of them.
pub(super) async fn left(world: &World, stream: &Cover, count: u64, hearers: &[&str]) {
    let at = StreamRef::try_from(stream).expect("a stream");
    let head = world.store.head(at).await.expect("read").next_sequence;
    let event = an_event().await;
    let pages: Vec<EventPage> = (head..head + count)
        .map(|sequence| EventPage {
            sequence: Some(Sequence::at(sequence)),
            ..event.clone()
        })
        .collect();
    let hearers: Vec<_> = hearers.iter().map(|name| hearer(name)).collect();
    let write = Write::append("account", at, head, &pages);
    world
        .store
        .write(heard(write, &hearers))
        .await
        .expect("saved");
}

/// One further event on `stream`, by a client's command.
async fn one_more(world: &World, stream: &Cover) {
    let deposit = AccountCmd::Deposit(1).into_any();
    let book = command(stream.clone(), deposit).with_id(another_id());
    let handled = (world.kernel).handle::<Account, _>(&*world.store, book, at(1));
    accepted(handled.await.expect("handled"));
}

/// What waits for `name` on `stream`.
pub(super) async fn waits_for(world: &World, name: &str, stream: &Cover) -> Vec<u64> {
    let at = StreamRef::try_from(stream).expect("a stream");
    let left = world.store.waiting(at, name, 0, 1_000).await;
    left.expect("read")
}

/// The accounts that wait, none of which is the one that the world's commands are
/// for.
fn waiting(count: usize) -> Vec<Cover> {
    (0..count)
        .map(|n| cover("account", n as u128 + 2))
        .collect()
}

// ------------------------------------------------- what comes while it starts

/// B2 (BUS-RUN-005). Why: a client's command often comes as the program starts. The
/// event it leads to must neither overtake the one that the crash left nor have
/// that one given twice.
#[tokio::test(start_paused = true)]
async fn an_event_recorded_while_the_start_gives_the_one_before_it_follows_that() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    left(&world, &account(), 1, &[PROJECTOR]).await;
    let gate = busy(&view);
    let handlers = world.running().await;
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert_eq!(view.handed(), [0], "given with no further event");
    assert!(waited.is_err(), "it is at the first");

    world.commit(2).await;
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1]);
}

/// B3 and B18 (BUS-RUN-005; the outbox, "at rest"). Why: the event that comes
/// before the start has read what is left brings the one before it too, and the
/// start then must not give them again. And whoever asks whether all is done must
/// not hear so while nobody knows yet what waits.
#[tokio::test(start_paused = true)]
async fn an_event_that_comes_before_the_outbox_is_read_is_given_once_and_nobody_rests_until_then() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let other = cover("account", 2);
    for stream in [&account(), &other] {
        left(&world, stream, 1, &[PROJECTOR]).await;
    }
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let (read, until) = oneshot::channel::<()>();
    store.hold_outbox_read(async move {
        let _told = until.await;
    });
    let handlers = world.running_over(&store).await;
    world.commit(2).await;
    let waited = tokio::time::timeout(HOUR, handlers.quiet()).await;
    assert!(waited.is_err(), "what waits is not known yet");
    assert_eq!(view.handed(), [0, 1]);

    read.send(()).expect("the read waits for it");
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 0], "the other account's, and no more");
}

/// B18 (the outbox, "at rest"). Why: an application that says that it is quiet while
/// an event of before its start is in a handler's hands is stopped, or read, too
/// early.
#[tokio::test(start_paused = true)]
async fn an_application_is_not_quiet_while_what_waited_at_its_start_is_in_hand() {
    let summary = Summary::held();
    let world = summed_by(&[&summary]);
    for stream in &waiting(3) {
        left(&world, stream, 1, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    // Short of the limit that a projector is held to.
    let waited = tokio::time::timeout(Duration::from_millis(1), handlers.quiet()).await;
    assert!(waited.is_err(), "nothing of it is handled yet");
    summary.goes_on();
    handlers.quiet().await;
    assert_eq!(summary.handed().len(), 3);
}

// ------------------------------------------------------ who is given what

/// B5 (BUS-RUN-001, C-1478). Why: a handler that is new would otherwise be given
/// every old stream, a million of them, at whatever moment its release starts; and
/// a listing of all of them would keep the program from starting.
#[tokio::test(start_paused = true)]
async fn a_handler_that_is_new_is_given_no_old_stream_and_none_is_listed() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    for stream in &waiting(3) {
        left(&world, stream, 2, &[]).await;
    }
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    store.before(At::Outbox, |_| {});
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    assert!(store.ran(At::Outbox), "it asks what the crash left");
    assert_eq!(view.handed(), [0_u64; 0]);
    assert_eq!(store.listings(), 0);
}

/// B7a (BUS-RUN-001, C-1478). Why: an entry is one handler's. One that waits for a
/// suspended handler says nothing of another that is new, and must not have it begin an
/// old stream at whatever moment it starts. The stream's next event does, from its first
/// event on: given the later one alone, it would have half a history for good.
#[tokio::test(start_paused = true)]
async fn an_event_that_waits_for_a_suspended_handler_is_given_to_no_new_one() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let mut registry = registry();
    (registry.handler_projector(&["account"], View(view.clone()))).unwrap();
    registry.component_policy(Books(policy.clone())).unwrap();
    let world = World::new(registry, |settings| settings);
    world.commit(1).await;
    world.was_without(PROJECTOR).await;
    crate::testing::mark(&*world.store, POLICY, key_of(&account()), 1)
        .await
        .unwrap();
    left(&world, &account(), 1, &[POLICY]).await;
    let suspended = angzarr_ports::Suspended {
        suspension: angzarr_ports::Suspension::of_handler(POLICY),
        since: crate::toys::instant(1),
    };
    angzarr_ports::RuntimeStore::suspend(&*world.store, &suspended)
        .await
        .unwrap();
    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0_u64; 0], "nothing waits for it");
    assert_eq!(policy.handed(), [0_u64; 0], "it stays suspended");
    assert_eq!(waits_for(&world, POLICY, &account()).await, [1]);

    world.commit(3).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2]);
    assert_eq!(policy.handed(), [0_u64; 0]);
    assert_eq!(waits_for(&world, POLICY, &account()).await, [1, 2]);
}

/// B23 (BUS-RUN-005). Why: two handlers that end one event at one moment each take their
/// own entry. Had they one entry between them, each could see the other's still there and
/// both leave it, for every start to read.
#[tokio::test(start_paused = true)]
async fn two_handlers_that_finish_one_event_at_once_leave_no_entry() {
    let names = [PROJECTOR, "other-summary"];
    let both = names.map(|name| Summary::named(name, 0, false));
    let world = summed_by(&[&both[0], &both[1]]);
    let handlers = world.running().await;
    world.commit(1).await;
    // Short of the limit that a projector is held to.
    let waited = tokio::time::timeout(Duration::from_millis(1), handlers.quiet()).await;
    assert!(waited.is_err());
    for (name, one) in names.iter().zip(&both) {
        assert_eq!(one.of(&account()), [0], "both have it in hand");
        assert_eq!(waits_for(&world, name, &account()).await, [0]);
    }
    both.iter().for_each(Summary::goes_on);
    handlers.quiet().await;
    for name in names {
        assert_eq!(world.position(name), 1);
        assert_eq!(waits_for(&world, name, &account()).await, [0_u64; 0]);
    }
}

/// B24 (BUS-RUN-005). Why: an operator who moves a policy's start time past what waits for
/// it has said that it is not to act on that. It saves no position there, so the entries
/// would stay, and every start would read them.
#[tokio::test(start_paused = true)]
async fn a_start_takes_the_entries_that_a_later_start_time_leaves_behind() {
    let policy = Scripted::default();
    let world = World::reacting_so(&policy, |settings| {
        settings.component_handles_from(POLICY, crate::toys::at(100))
    });
    left(&world, &account(), 2, &[POLICY]).await;
    assert_eq!(waits_for(&world, POLICY, &account()).await, [0, 1]);
    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(policy.handed(), [0_u64; 0]);
    assert_eq!(waits_for(&world, POLICY, &account()).await, [0_u64; 0]);
    assert_eq!(world.position(POLICY), 0, "it has handled nothing");
}

/// Why (BUS-RUN-005): a start time may be a date to come. Whatever is recorded before it is
/// nothing that the policy has to hear of, on a stream that it has passed over already too:
/// an entry that stayed would look like an event that waits, until the next start.
#[tokio::test(start_paused = true)]
async fn no_event_older_than_a_start_time_goes_on_waiting() {
    let policy = Scripted::default();
    let world = World::reacting_so(&policy, |settings| {
        settings.component_handles_from(POLICY, crate::toys::at(100))
    });
    let handlers = world.running().await;
    for n in 1..=3 {
        world.commit(n).await;
        handlers.quiet().await;
        assert_eq!(waits_for(&world, POLICY, &account()).await, [0_u64; 0]);
    }
    assert_eq!(policy.handed(), [0_u64; 0]);
}

/// B25 (BUS-RUN-005). Why: a release may leave a handler out and the next one bring it
/// back. What waited for it is the only trace of what it missed: a start in between that
/// took it away would lose that for good, and nobody would know.
#[tokio::test(start_paused = true)]
async fn a_handler_that_was_out_of_the_program_goes_on_where_it_was() {
    let (stays, returns) = (Summary::free(PROJECTOR), Summary::free("other-summary"));
    let without = summed_by(&[&stays]);
    left(&without, &account(), 1, &["other-summary"]).await;
    let handlers = without.running().await;
    handlers.quiet().await;
    handlers.shutdown(Duration::ZERO).await;
    assert!(stays.handed().is_empty());
    assert_eq!(waits_for(&without, "other-summary", &account()).await, [0]);

    let mut again = summed_by(&[&stays, &returns]);
    again.store = Arc::clone(&without.store);
    let handlers = again.running().await;
    handlers.quiet().await;
    assert_eq!(returns.handed(), [(account(), 0)]);
    assert!(stays.handed().is_empty());
}

/// B26 (ruling 442). Why: a handler that has everything needs the event just saved and
/// nothing else, and the program has that in memory. Were it read back, or what waits
/// asked for, each event would cost each handler a read.
#[tokio::test(start_paused = true)]
async fn an_event_for_a_handler_that_has_all_before_it_is_not_read_from_the_store() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&store).await;
    world.commit(1).await;
    handlers.quiet().await;
    store.before(At::Read, |_| {});
    store.before(At::Outbox, |_| {});
    world.commit(2).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1]);
    assert!(!store.ran(At::Read) && !store.ran(At::Outbox));
}

/// B9 (C-2468, BUS-STUCK-003). Why: a failure that may pass is tried as often at a
/// start as at any other time, so that its dead letter counts each of these tries;
/// what waits behind it stays there, and a person is told once.
#[tokio::test(start_paused = true)]
async fn a_failed_event_that_fails_again_at_a_start_has_its_tries_and_holds_the_rest_back() {
    let view = Scripted::failing(std::iter::repeat_n(away(), 6));
    let world = World::projecting_so(&view, |settings| {
        settings.on_retryable(OnRetryable::default())
    });
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    handlers.shutdown(Duration::ZERO).await;
    assert_eq!(world.letters()[0].failures, 3);
    left(&world, &account(), 2, &[PROJECTOR]).await;

    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0; 6]);
    let failures: Vec<u32> = world.letters().iter().map(|one| one.failures).collect();
    assert_eq!(failures, [6], "one dead letter, three tries more");
}

fn key_of(stream: &Cover) -> StreamRef<'_> {
    StreamRef::try_from(stream).expect("a stream")
}

/// B22 (BUS-RUN-005). Why: a backfill may be of a million streams, and an operator
/// who stopped the program to end it must not have it go on by itself.
#[tokio::test(start_paused = true)]
async fn a_backfill_that_a_stop_cut_off_is_not_taken_up_by_the_next_start() {
    let summary = Summary::held();
    let world = summed_by(&[&summary]);
    let old = waiting(3);
    for stream in &old {
        left(&world, stream, 1, &[]).await;
    }
    let handlers = world.running().await;
    {
        let scope = crate::toys::Scope::Behind(CatchUpBehind { aggregate: None });
        let asked = (world.kernel).catch_up(&*world.store, PROJECTOR, scope);
        let mut streams = asked.await.expect("asked");
        summary.0.lets_on.add_permits(1);
        let first = streams.next().await.expect("one").expect("caught up");
        assert_eq!(first.outcome(), CatchUpOutcome::CaughtUp);
        // Short of the limit that a projector is held to.
        let second = tokio::time::timeout(Duration::from_millis(1), streams.next()).await;
        assert!(second.is_err(), "it is held at the second");
        handlers.shutdown(Duration::ZERO).await;
    }
    left(&world, &account(), 1, &[PROJECTOR]).await;
    summary.0.handed.lock().unwrap().clear();
    summary.goes_on();
    let handlers = world.running().await;
    handlers.quiet().await;
    let owed = [(account(), 0)];
    assert_eq!(summary.handed(), owed, "the outbox's own, and no more");
}

// ------------------------------------------------- however many of them wait

/// B13 (BUS-RUN-006, C-2470). Why: after a long outage of one projector ten thousand
/// streams wait for it, and the event that a client has just caused must not wait
/// for all of these; nor for the later events of a stream that has more than one.
#[tokio::test(start_paused = true)]
async fn a_new_event_waits_behind_no_more_than_256_of_those_that_wait_at_a_start() {
    for each in [1, 3] {
        let summary = Summary::held();
        let world = summed_by(&[&summary]);
        let waits = waiting(10_000);
        for stream in &waits {
            left(&world, stream, each, &[PROJECTOR]).await;
        }
        let handlers = world.running().await;
        world.commit(1).await;
        summary.goes_on();
        handlers.quiet().await;

        let handed = summary.handed();
        let new = handed.iter().position(|(stream, _)| *stream == account());
        assert!(new.expect("it is handed") <= AHEAD, "after {new:?}");
        let later = handed.iter().position(|(_, sequence)| *sequence > 0);
        assert!(later.is_none_or(|later| Some(later) > new), "{later:?}");
        assert_eq!(handed.len() as u64, waits.len() as u64 * each + 1);
        let mut by_stream = std::collections::BTreeMap::<String, Vec<u64>>::new();
        for (stream, sequence) in handed {
            let root = stream.root.expect("a root").to_string();
            by_stream.entry(root).or_default().push(sequence);
        }
        assert_eq!(by_stream.len(), waits.len() + 1);
        let new = account().root.expect("a root").to_string();
        assert_eq!(by_stream.remove(&new), Some(vec![0]));
        let all: Vec<u64> = (0..each).collect();
        assert!(by_stream.values().all(|of_it| *of_it == all));
    }
}

/// F2 of the race review (BUS-RUN-006). Why: a client who acts on an order that itself
/// waited since the outage must see a reaction as soon as one who acts on another. The
/// stream may be one that the start has told of, with no turn yet, or one that it has not
/// come to.
#[tokio::test(start_paused = true)]
async fn a_new_event_on_a_stream_that_waited_itself_waits_no_longer() {
    for of_the_first in [true, false] {
        let summary = Summary::held();
        let world = summed_by(&[&summary]);
        let waits = waiting(1_000);
        for stream in &waits {
            left(&world, stream, 1, &[PROJECTOR]).await;
        }
        let handlers = world.running().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        let begun = summary.handed();
        let of_it = match of_the_first {
            true => &waits[..AHEAD],
            false => &waits[AHEAD..],
        };
        let has_begun = |one: &Cover| begun.iter().any(|(stream, _)| stream == one);
        let one = of_it.iter().rev().find(|one| !has_begun(one));
        let one = one.expect("one with no turn yet");
        one_more(&world, one).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        summary.goes_on();
        handlers.quiet().await;

        let handed = summary.handed();
        let place = |sequence| {
            let place = handed
                .iter()
                .position(|one_of| *one_of == (one.clone(), sequence));
            place.expect("handed")
        };
        let (old, new) = (place(0), place(1));
        assert!(old <= AHEAD, "of the first: {of_the_first}: after {old}");
        let others = new - old - 1;
        assert!(others <= AHEAD, "of the first: {of_the_first}: {others}");
        assert_eq!(handed.len(), waits.len() + 1);
    }
}

/// G1 of the race review (BUS-RUN-006). Why: the stream of a client's new event may have
/// several events waiting, which come first. Each of them has at most 256 of the others
/// before it, and so has the new one: a stream that lost its place at each turn would wait
/// for the whole outage.
#[tokio::test(start_paused = true)]
async fn each_event_before_a_new_one_on_its_stream_waits_behind_no_more_than_256() {
    let summary = Summary::held();
    let world = summed_by(&[&summary]);
    let waits = waiting(5_000);
    let one = &waits[200];
    for stream in &waits {
        let count = if stream == one { 4 } else { 1 };
        left(&world, stream, count, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    one_more(&world, one).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    summary.goes_on();
    handlers.quiet().await;

    assert_eq!(summary.of(one), [0, 1, 2, 3, 4]);
    let handed = summary.handed();
    let others: Vec<usize> = handed
        .split(|(stream, _)| stream == one)
        .map(<[_]>::len)
        .collect();
    let (_, before_each) = others.split_last().expect("some");
    assert!(before_each.iter().all(|n| *n <= AHEAD), "{others:?}");
}

/// G2 of the race review (BUS-RUN-006). Why: a call on one of the start's streams may hang
/// for as long as its limit, or for ever if the host set none. A client's new event on
/// another of them must no more wait for that than one on a stream that nothing waits on.
#[tokio::test(start_paused = true)]
async fn a_new_event_waits_for_no_hanging_call_of_another_stream() {
    let hangs = Summary::named(PROJECTOR, 0, true);
    let world = summed_by(&[&hangs]);
    let waits = waiting(300);
    for stream in &waits {
        left(&world, stream, 1, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let (first, begun) = (&waits[..AHEAD], hangs.handed());
    let one = first.iter().rev().find(|one| hangs.of(one).is_empty());
    let one = one.expect("one with no turn yet");
    assert!(!begun.is_empty(), "a call hangs");
    one_more(&world, one).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    hangs.goes_on();
    // Far short of the limit that a projector is held to.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(hangs.of(one), [0, 1]);
    handlers.quiet().await;
}

/// G3 of the race review (BUS-RUN-005). Why: a handler may be at its limit with 256 streams
/// that get an event for each that it handles. Were these the start's for as long, what
/// waits on the others would never be handed on, and nobody would be told.
#[tokio::test(start_paused = true)]
async fn streams_that_stay_busy_give_up_their_place_in_the_start() {
    let summary = Summary::held();
    let world = summed_by(&[&summary]);
    let waits = waiting(300);
    for stream in &waits {
        left(&world, stream, 2, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    let mut done = 0;
    for _ in 0..4 * AHEAD {
        summary.0.lets_on.add_permits(1);
        tokio::time::sleep(Duration::from_millis(1)).await;
        let handed = summary.handed();
        for (stream, _) in &handed[done..] {
            one_more(&world, stream).await;
        }
        done = handed.len();
    }
    let never = waits.iter().filter(|one| summary.of(one).is_empty());
    assert_eq!(never.count(), 0, "of {} after {done}", waits.len());
    handlers.shutdown(Duration::ZERO).await;
}

/// Why: after a long outage every stream may have more waiting than one turn takes. A start
/// that kept each of them in memory for its next turn would keep as many as the store holds.
#[tokio::test(start_paused = true)]
async fn a_start_has_no_more_than_256_streams_in_hand() {
    let summary = Summary::free(PROJECTOR);
    let world = summed_by(&[&summary]);
    let waits = waiting(1_000);
    for stream in &waits {
        left(&world, stream, 3, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    handlers.quiet().await;

    let mut in_hand = std::collections::BTreeSet::new();
    let mut most = 0;
    for (stream, sequence) in summary.handed() {
        let root = stream.root.expect("a root").to_string();
        match sequence {
            2 => in_hand.remove(&root),
            _ => in_hand.insert(root),
        };
        most = most.max(in_hand.len());
    }
    assert!(in_hand.is_empty(), "each was handed its last");
    assert!(most <= AHEAD, "{most} begun and not ended");
}

/// B15 (BUS-RUN-006, C-2471). Why: a handler that never answers has one of its own
/// streams wait, not the other handlers; and once its time has run out it goes on
/// with its next streams, or all but its first 256 would wait for the next start.
#[tokio::test(start_paused = true)]
async fn a_handler_that_never_answers_its_first_call_holds_up_no_other_and_goes_on() {
    let hangs = Summary::named(PROJECTOR, Semaphore::MAX_PERMITS, true);
    let other = Summary::free("other-summary");
    let world = summed_by(&[&hangs, &other]);
    let waits = waiting(1_000);
    for stream in &waits {
        left(&world, stream, 1, &[PROJECTOR, "other-summary"]).await;
    }
    let handlers = world.running().await;
    // No limit has passed by then, and whatever is not held up is done.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(other.handed().len(), waits.len());
    assert_eq!(hangs.handed().len(), AHEAD, "each of these had its turn");

    handlers.quiet().await;
    assert!(waits.iter().all(|stream| other.of(stream) == [0]));
    let given = waits.iter().filter(|stream| !hangs.of(stream).is_empty());
    assert_eq!(given.count(), waits.len());
    let letters: Vec<Cover> = world.letters().into_iter().map(|one| one.stream).collect();
    assert_eq!(letters, [hangs.handed()[0].0.clone()]);
}

/// B14 (BUS-RUN-006, C-2471). Why: what a handler needs may be away as it starts, for
/// each of the first streams. These must not keep it from its later ones.
#[tokio::test(start_paused = true)]
async fn streams_that_fail_make_room_for_those_behind_them() {
    let view = Scripted::failing(std::iter::repeat_n(away(), AHEAD));
    let world = World::projecting(&view);
    for stream in &waiting(AHEAD + 10) {
        left(&world, stream, 1, &[PROJECTOR]).await;
    }
    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(view.handed().len(), AHEAD + 10);
    assert_eq!(world.letters().len(), AHEAD);
}

// ----------------------------------------------------- what a save answers

/// Ruling 737. Why: what goes to a handler is what a save answers, and nothing beside it.
/// The event comes with the answer, so a store that every handler asked for every event
/// would be swamped for nothing.
#[tokio::test(start_paused = true)]
async fn a_save_wakes_the_handler_and_brings_its_event() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    let handled = (world.kernel).handle::<Account, _>(&*store, crate::toys::nth(1), at(1));
    accepted(handled.await.expect("handled"));
    store.before(At::Read, |_| {});
    handlers.quiet().await;
    assert_eq!(view.handed(), [0]);
    assert!(!store.ran(At::Read), "the event was at hand");
}

/// Why: a save, or a delete, may have landed though its answer was lost, and its retry
/// saves nothing. A handler that nobody woke would stand still in a program that runs,
/// until that stream's next event. It looks for itself, once the store answers again,
/// at that stream alone.
#[tokio::test(start_paused = true)]
async fn a_save_or_delete_that_nobody_knows_the_outcome_of_has_its_handlers_look() {
    for (lands, deletes) in [(true, false), (false, false), (true, true)] {
        let view = Scripted::default();
        let world = World::projecting(&view);
        let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
        let handlers = world.running_over(&store).await;
        handlers.quiet().await;
        // Nobody told of this one, which came after the start.
        left(&world, &cover("account", 2), 1, &[PROJECTOR]).await;
        if deletes {
            world.commit(1).await;
        }
        handlers.quiet().await;
        let before = view.handed().len();

        // The store is still away as they look for the first time.
        let (away, meets) = (
            Arc::clone(&store),
            if deletes { At::Delete } else { At::Write },
        );
        store.before(meets, move |_| {
            away.fail([match lands {
                true => Fault::LandsThenFails,
                false => Fault::Unavailable,
            }]);
            away.fail_read(1);
        });
        if deletes {
            let request = crate::v1::DeleteStreamRequest {
                stream: Some(account()),
                request_id: Some(another_id()),
                ..Default::default()
            };
            let deleted = (world.kernel).delete_stream(&*store, &request);
            deleted.await.expect_err("nobody knows");
        } else {
            let first = crate::toys::nth(1);
            let handled = (world.kernel).handle::<Account, _>(&*store, first, at(1));
            handled.await.expect_err("nobody knows");
        }
        handlers.quiet().await;
        assert_eq!(view.handed().len() - before, usize::from(lands));
        let left = waits_for(&world, PROJECTOR, &account()).await;
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(
            waits_for(&world, PROJECTOR, &cover("account", 2)).await,
            [0]
        );
    }
}

/// Why: a save can still be under way in the database when its caller was told that nobody
/// knows. A handler that looks before it has ended finds nothing, and nobody wakes it
/// again. Here the database is still at it for the handler's first two tries.
#[tokio::test(start_paused = true)]
async fn a_save_that_lands_after_its_caller_gave_it_up_reaches_its_handler() {
    let view = Scripted::default();
    let world = Arc::new(World::projecting(&view));
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    // The save's own, and two that wait for it for too long.
    store.fail([Fault::Unavailable, Fault::Unavailable, Fault::Unavailable]);
    let event = an_event().await;
    store.before_nth(At::Write, 4, move |inner| {
        let (stream, pages, hearers) = (account(), [event], [hearer(PROJECTOR)]);
        let at = crate::toys::sref(&stream);
        let write = Write::append("account", at, 0, &pages);
        let landed = inner.write(heard(write, &hearers));
        crate::testing::block_on_ready(landed).expect("it lands");
    });
    let first = crate::toys::nth(1);
    let handled = (world.kernel).handle::<Account, _>(&*store, first, at(1));
    handled.await.expect_err("nobody knows");
    handlers.quiet().await;
    assert_eq!(view.handed(), [0]);
    assert_eq!(store.attempts(), 5, "none more, but its position's");
}

/// Runs a handler's last task, the one that asks the store what waits for it, at once,
/// and has a client's event saved right after that.
struct Quick<'w> {
    world: &'w World,
    given: AtomicUsize,
}

impl Spawn for Quick<'_> {
    fn spawn(&self, mut task: BoxFuture<'static, ()>) {
        // The instances and the dispatcher come before it.
        if self.given.fetch_add(1, Ordering::SeqCst) != crate::DEFAULT_STREAMS_AT_ONCE.get() + 1 {
            return Tasks.spawn(task);
        }
        assert!(task.as_mut().now_or_never().is_some(), "nothing waits");
        let saved = self.world.commit(1);
        saved.now_or_never().expect("a store in memory");
    }
}

/// Why: other threads save while a handler starts. An event that is saved after the
/// handler has asked what waits for it, and before a save can find it, would wake nobody.
#[tokio::test(start_paused = true)]
async fn an_event_saved_while_its_handler_starts_is_handed_to_it() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = {
        let quick = Quick {
            world: &world,
            given: AtomicUsize::new(0),
        };
        let on = OnTasks {
            spawn: &quick,
            retry: RETRY,
            conditions: &world.unwritable,
            told: Arc::new(|_: &Report<'_>| {}),
        };
        EventHandlers::start(&world.kernel, &world.store, &on)
    };
    handlers.quiet().await;
    assert_eq!(view.handed(), [0]);
}

/// Ruling 737. Why: an event may be saved here by nobody who runs these handlers, another
/// program or an import. Nobody then wakes them, and the event must still reach them,
/// once and before the next: with that one, or at the next start.
#[tokio::test(start_paused = true)]
async fn an_event_saved_beside_the_kernel_comes_with_the_next_or_at_a_start() {
    for starts_again in [false, true] {
        let view = Scripted::default();
        let world = World::projecting(&view);
        let handlers = world.running().await;
        handlers.quiet().await;
        left(&world, &account(), 1, &[PROJECTOR]).await;
        handlers.quiet().await;
        assert!(view.handed().is_empty(), "nobody is woken");

        if starts_again {
            handlers.shutdown(Duration::ZERO).await;
            let handlers = world.running().await;
            handlers.quiet().await;
            assert_eq!(view.handed(), [0]);
            continue;
        }
        one_more(&world, &account()).await;
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1]);
    }
}

// ----------------------------------------------------- a store that is away

/// B20 (BUS-AWAY-001). Why: the database is often the last to come back after an
/// outage of everything. A start that looked once and gave up would leave the
/// events of the crash waiting for a further one, and nobody would know.
#[tokio::test(start_paused = true)]
async fn a_store_that_cannot_be_asked_what_waits_is_asked_again_and_somebody_is_told() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    left(&world, &account(), 1, &[PROJECTOR]).await;
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    store.fail_outbox_reads(2);
    let logged = Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0]);
    let errors = logged.of(crate::log::STORE).into_iter();
    let errors = errors.filter(|line| line.level == tracing::Level::ERROR);
    assert_eq!(errors.count(), 1, "one outage, one alert");
}
