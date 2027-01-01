//! What counts as a crash of an event (BUS-STUCK-002), several being open when their program
//! ends (BUS-STUCK-007): a handler whose
//! logic is elsewhere, in a process that all its open calls end with, over a hub
//! that gives it many streams at once.
//!
//! The clock is tokio's, stopped: it moves only when every task waits, so a call
//! that looks around after a moment sees every other that was to be open beside it.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{start, Events, Hub, Parts};
use angzarr_bus::Outcome;
use angzarr_ports::{Backoff, BoxFuture, CommitNotify, Time, Timestamp};
use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING};
use tokio::sync::watch;

use super::tests::{told_by, Clock, Heard, Tasks, World, PROJECTOR, RETRY};
use super::EventHandler;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::Deadline;
use crate::failures::{EventAt, RuntimeMemory};
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, letters, position, registry, Account, AccountCmd, Edit as _, Named,
};
use crate::v1::{reason_args as args, AngzarrReason, Cover};
use crate::{Payload as _, Settings};

/// What the projector's caller is told where it gives no answer.
fn unanswered(cause: &str) -> CodedError {
    let args = [(args::COMPONENT, PROJECTOR), (args::CAUSE, cause)];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

/// The process that the projector's logic runs in.
#[derive(Clone)]
struct Process(Arc<Runs>);

struct Runs {
    state: Mutex<State>,
    /// How many processes there were; every call to one ends with it.
    ended: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    down: bool,
    /// The accounts whose events end it.
    poison: Vec<u128>,
    /// It works on nothing before this many calls are open.
    together: usize,
    open: Vec<u128>,
    /// The accounts whose events were open at each end.
    ends: Vec<Vec<u128>>,
    /// Of each call that it finished, the account and how many were open.
    done: Vec<(u128, usize)>,
}

impl Process {
    fn new(poison: &[u128], together: usize) -> Process {
        let state = State {
            poison: poison.to_vec(),
            together,
            ..State::default()
        };
        Process(Arc::new(Runs {
            state: Mutex::new(state),
            ended: watch::Sender::new(0),
        }))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.state.lock().unwrap()
    }

    /// It ends, and is there again at once unless it is `down`.
    fn end(&self) {
        let mut state = self.state();
        let mut open = std::mem::take(&mut state.open);
        open.sort_unstable();
        state.ends.push(open);
        state.together = 1;
        drop(state);
        self.0.ended.send_modify(|ended| *ended += 1);
    }

    /// Whether the work on `account`'s event is done; not yet, while others are to be
    /// open beside it, and never, where the process ends of it.
    fn is_done(&self, account: u128) -> bool {
        let mut state = self.state();
        if state.open.len() < state.together {
            return false;
        }
        state.together = 1;
        if state.open.iter().any(|open| state.poison.contains(open)) {
            drop(state);
            self.end();
            return false;
        }
        let open = state.open.len();
        state.done.push((account, open));
        state.open.retain(|other| *other != account);
        true
    }

    async fn works(&self, account: u128) {
        while !self.is_done(account) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn begins(&self, account: u128) -> bool {
        let mut state = self.state();
        if !state.down {
            state.open.push(account);
        }
        !state.down
    }

    async fn called(&self, account: u128) -> Result<cpb::ProjectResponse, CodedError> {
        let mut ended = self.0.ended.subscribe();
        if !self.begins(account) {
            return Err(unanswered(NOT_RUNNING));
        }
        // The others that are to be open beside it are by then.
        tokio::time::sleep(Duration::from_millis(1)).await;
        tokio::select! {
            biased;
            _ = ended.changed() => Err(unanswered(BROKEN_OFF)),
            () = self.works(account) => Ok(cpb::ProjectResponse::default()),
        }
    }
}

impl cpb::ProjectorService for Process {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(self.called(number(&request.cover)))
    }
}

impl Named for Process {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

/// Which account `stream` is.
fn number(stream: &Cover) -> u128 {
    let is = |n: &u128| cover("account", *n).root == stream.root;
    (1..100).find(is).expect("one of the test's")
}

/// The tests' application: an event may crash `crashes` times, a handler stop on `suspended`
/// streams.
fn world(process: &Process, (crashes, suspended): (u32, u32)) -> World {
    let mut registry = registry();
    let projector = process.clone();
    registry.handler_projector(&["account"], projector).unwrap();
    World::new(registry, |settings: Settings| {
        settings
            .dead_letter_after_crashes(crashes)
            .suspend_after(NonZeroU32::new(suspended).unwrap())
    })
}

/// Tokio's clock, whose chance is another each time, in the same order in each run.
#[derive(Default)]
struct Chance(AtomicU32);

impl Time for Chance {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Clock.sleep(span)
    }

    fn draw(&self) -> f64 {
        f64::from(self.0.fetch_add(1, Ordering::Relaxed) * 7 % 11) / 11.0
    }

    fn now(&self) -> Timestamp {
        Clock.now()
    }

    fn steady(&self) -> Duration {
        Clock.steady()
    }
}

/// What the handler tells its host of, and its hub, which has ten streams at once.
fn started(world: &World) -> (Heard, Arc<Hub<EventHandler<MemoryStore>>>) {
    let told = Heard::default();
    let heard = Arc::clone(&told);
    let handler = EventHandler::all(&world.kernel, &world.store).remove(0);
    let handler = handler
        .paused_by(world.unwritable.clone())
        .telling(Arc::new(move |report: &angzarr_bus::Report<'_>| {
            if let angzarr_bus::Report::Failed(failed) = report {
                let said = (failed.stream.clone(), failed.outcome);
                heard.lock().unwrap().push(said);
            }
        }));
    let parts = Parts {
        positions: handler.positions(),
        handler: Arc::new(handler),
        events: Arc::new(Events::new(Arc::clone(&world.store))),
        instances: NonZeroUsize::new(10).unwrap(),
        retry: Backoff {
            jitter: 0.2,
            ..RETRY
        },
    };
    let hub = start(PROJECTOR, parts, &Tasks, Arc::new(Chance::default()));
    (told, told_by(hub, world.store.follow()))
}

/// The next event of account `n`.
async fn commit(world: &World, n: u128) {
    let stream = cover("account", n);
    let head = crate::toys::pages(&*world.store, &stream).len() as u128;
    let payload = match head {
        0 => AccountCmd::Open,
        _ => AccountCmd::Deposit(1),
    };
    let book = command(stream, payload.into_any()).id(1000 * n + head);
    let handled = (world.kernel).handle::<Account, _>(&*world.store, book, at(1));
    crate::toys::accepted(handled.await.expect("handled"));
}

async fn commits(world: &World, accounts: impl IntoIterator<Item = u128>) {
    for n in accounts {
        commit(world, n).await;
    }
}

/// How far the projector is on each of `accounts`.
fn positions(world: &World, accounts: impl IntoIterator<Item = u128>) -> Vec<u64> {
    let at = |n| position(&*world.store, PROJECTOR, &cover("account", n));
    accounts.into_iter().map(at).collect()
}

/// Of each dead letter, its account.
fn given_up(world: &World) -> Vec<u128> {
    let letters = letters(&*world.store).into_iter();
    letters.map(|letter| number(&letter.stream)).collect()
}

/// The accounts that the host was told of a failed try of.
fn failed(told: &Heard) -> Vec<u128> {
    let told = told.lock().unwrap();
    let failed = told
        .iter()
        .filter(|(_, outcome)| *outcome == Outcome::Tried);
    failed.map(|(stream, _)| number(stream)).collect()
}

/// Why (BUS-STUCK-007, C-2439): nobody sees which of the ten ended the process. Were
/// each counted, nine that did nothing would stand on the DLQ beside the one
/// that did, its process having ended three times with all of them open.
#[tokio::test(start_paused = true)]
async fn ten_orders_open_when_the_process_ends_lose_nothing_beside_the_one_that_ended_it() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let process = Process::new(&[1], 10);
    let world = world(&process, (3, 5));
    let (told, hub) = started(&world);
    commits(&world, 1..=10).await;
    hub.quiet().await;
    let ends = process.state().ends.clone();
    let all: Vec<u128> = (1..=10).collect();
    assert_eq!(ends, [all.clone(), vec![1], vec![1], vec![1]]);
    assert_eq!(
        positions(&world, 1..=10),
        [[0].as_slice(), &[1; 9]].concat()
    );
    assert_eq!(given_up(&world), [1]);
    assert_eq!(failed(&told), [1, 1, 1], "an innocent one never failed");
    let alerts = logged.of(crate::log::HANDLER);
    assert_eq!(alerts.len(), 1, "one for all of them");
    let streams = alerts[0].field("stream").unwrap_or_default().to_string();
    for n in all {
        let named = crate::error::cover_text(&cover("account", n));
        assert!(streams.contains(&named), "{named} in {streams}");
    }
}

/// Why (C-2440): an application that is always busy would stand still for as long as the
/// one that ends its process goes on, were the others held up while it is looked for.
#[tokio::test(start_paused = true)]
async fn events_that_were_open_together_hold_up_no_other() {
    let process = Process::new(&[1], 5);
    let world = world(&process, (3, 5));
    let (_told, _hub) = started(&world);
    commits(&world, 1..=5).await;
    // The process has ended, and the shortest pause is not over.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(process.state().ends.len(), 1);
    commit(&world, 9).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let done: Vec<u128> = process.state().done.iter().map(|(n, _)| *n).collect();
    assert_eq!(done, [9], "none of the five yet");
    assert_eq!(positions(&world, [9]), [1]);
}

/// Why (C-2441): a process that was killed from outside, or by two events that it
/// cannot do at once, is none of its events' fault, each of which it can handle.
#[tokio::test(start_paused = true)]
async fn events_that_none_of_them_ended_it_are_all_handled_with_no_failure_told() {
    let process = Process::new(&[], 100);
    let world = world(&process, (1, 5));
    let (told, hub) = started(&world);
    commits(&world, 1..=5).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(process.state().open.len(), 5);
    process.end();
    hub.quiet().await;
    assert_eq!(positions(&world, 1..=5), [1; 5]);
    assert_eq!((failed(&told), given_up(&world)), (vec![], vec![]));
}

/// Why (C-2444): five streams stopped at one crash would suspend a handler that can
/// handle four of them. Where all five do end it, it is suspended at the third, and
/// the two that are left are not given to it any more.
#[tokio::test(start_paused = true)]
async fn only_what_ended_the_process_alone_counts_towards_the_suspension() {
    for (poison, stopped, handled) in [(vec![1], 1, 4), ((1..=5).collect(), 3, 0)] {
        let process = Process::new(&poison, 5);
        let world = world(&process, (1, 3));
        let (_told, hub) = started(&world);
        commits(&world, 1..=5).await;
        hub.quiet().await;
        assert_eq!(given_up(&world).len(), stopped);
        let done = positions(&world, 1..=5).into_iter().sum::<u64>();
        assert_eq!(done, handled);
        assert_eq!(process.state().ends.len(), 1 + stopped);
    }
}

/// Why (C-2362, C-2611): a process that is away for a day is asked again hundreds of times.
/// Were that counted, each event of the day would be a dead letter.
#[tokio::test(start_paused = true)]
async fn a_process_that_is_away_is_no_crash() {
    let process = Process::new(&[1], 1);
    let world = world(&process, (3, 5));
    let (_told, hub) = started(&world);
    commit(&world, 1).await;
    while process.state().ends.len() < 2 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    process.state().down = true;
    tokio::time::sleep(Duration::from_secs(86_400)).await;
    assert_eq!(given_up(&world), []);
    process.state().down = false;
    hub.quiet().await;
    assert_eq!(process.state().ends.len(), 3, "and the two still count");
    assert_eq!(given_up(&world), [1]);
}

/// Why (C-2626): a handler that goes on past an event and stands at a later one of the same
/// stream may crash on both. Each count would begin anew at the other's crash, and neither
/// event would ever be given up. What is counted of an event goes once the handler is at
/// the next.
#[test]
fn the_crashes_of_an_event_left_behind_are_counted_apart_from_those_of_the_next() {
    let memory = RuntimeMemory::new();
    let stream = cover("account", 1);
    let event = |sequence, behind| EventAt {
        handler: PROJECTOR,
        stream: &stream,
        sequence,
        behind,
    };
    for crashes in 1..=3 {
        for (sequence, behind) in [(1, true), (2, true), (7, false)] {
            assert_eq!(memory.crashed(event(sequence, behind)), crashes);
        }
    }
    memory.forget(event(1, true));
    assert_eq!(memory.crashed(event(8, false)), 1, "another event");
    assert_eq!(memory.crashed(event(7, false)), 1);
    assert_eq!(memory.crashed(event(2, true)), 4);
    assert_eq!(memory.crashed(event(1, true)), 1);
}
