//! Several events open when their program ends (BUS-STUCK-007): a handler whose
//! logic is elsewhere, in a process that all its open calls end with, over a hub
//! that gives it many streams at once.
//!
//! The clock is tokio's, stopped: it moves only when every task waits, so a call
//! that looks around after a moment sees every other that was to be open beside it.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{start, Answer, Brought, Events, Feed, Hub, Notice, Parts, StreamKey};
use angzarr_bus::Outcome;
use angzarr_ports::{tombstone, BoxFuture, CommitNotify, StoreError};
use angzarr_proto::unreachable::{BROKEN_OFF, NOT_RUNNING};
use tokio::sync::{mpsc, watch};

use super::tests::{told_by, Clock, Heard, Tasks, World, PROJECTOR, RETRY};
use super::EventHandler;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::Deadline;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, letters, position, registry, Account, AccountCmd, Edit as _, Named,
};
use crate::v1::{reason_args as args, AngzarrReason, Cover};
use crate::{OnRetryable, Payload as _, Settings};

/// What the projector's caller is told where it gives no answer.
fn unanswered(cause: &str) -> CodedError {
    let args = [(args::AGGREGATE, PROJECTOR), (args::CAUSE, cause)];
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
        request: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        let book = request.events.as_ref().expect("events");
        Box::pin(self.called(number(book.cover.as_ref().expect("of a stream"))))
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

/// The tests' application: three tries of an event, `suspended` after so many.
fn world(process: &Process, suspended: u32) -> World {
    let mut registry = registry();
    let projector = process.clone();
    registry.handler_projector(&["account"], projector).unwrap();
    World::new(registry, |settings: Settings| {
        settings
            .on_retryable(OnRetryable {
                max_retries: 2,
                backoff: RETRY,
                ..OnRetryable::default()
            })
            .suspend_after(NonZeroU32::new(suspended).unwrap())
    })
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
        retry: RETRY,
    };
    let hub = start(PROJECTOR, parts, &Tasks, Arc::new(Clock));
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

/// Of each dead letter, its account and how many tries failed.
fn given_up(world: &World) -> Vec<(u128, u32)> {
    let letters = letters(&*world.store).into_iter();
    letters
        .map(|letter| (number(&letter.stream), letter.failures))
        .collect()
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
/// each to lose a try, nine that did nothing would stand on the DLQ beside the one
/// that did, its process having ended three times with all of them open.
#[tokio::test(start_paused = true)]
async fn ten_orders_open_when_the_process_ends_lose_nothing_beside_the_one_that_ended_it() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let process = Process::new(&[1], 10);
    let world = world(&process, 5);
    let (told, hub) = started(&world);
    commits(&world, 1..=10).await;
    hub.quiet().await;
    let ends = process.state().ends.clone();
    let all: Vec<u128> = (1..=10).collect();
    assert_eq!(ends, [all.clone(), vec![1], vec![1], vec![1]]);
    let alone = process.state().done.iter().all(|(_, open)| *open == 1);
    assert!(alone, "each was given while nothing else was open");
    assert_eq!(
        positions(&world, 1..=10),
        [[0].as_slice(), &[1; 9]].concat()
    );
    assert_eq!(given_up(&world), [(1, 3)]);
    assert_eq!(failed(&told), [1, 1, 1], "no try of an innocent one");
    let alerts = logged.of(crate::log::HANDLER);
    assert_eq!(alerts.len(), 1, "one for all of them");
    let streams = alerts[0].field("stream").unwrap_or_default().to_string();
    for n in all {
        let named = crate::error::cover_text(&cover("account", n));
        assert!(streams.contains(&named), "{named} in {streams}");
    }
}

/// Why (C-2440): an event of another order that was given meanwhile would be open
/// beside the culprit, and the search would begin anew with each. And a handler that
/// went on one by one for good would be slow for one crash.
#[tokio::test(start_paused = true)]
async fn others_wait_until_the_last_of_them_and_then_several_are_given_at_once() {
    let process = Process::new(&[1], 5);
    let world = world(&process, 5);
    let (_told, _hub) = started(&world);
    commits(&world, 1..=5).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    process.state().down = true;
    // The process ends, and stays away for a day.
    tokio::time::sleep(Duration::from_secs(86_400)).await;
    assert_eq!(process.state().ends.len(), 1);
    commit(&world, 9).await;
    tokio::time::sleep(Duration::from_secs(86_400)).await;
    assert_eq!(given_up(&world), [], "nothing counts while it is away");

    process.state().down = false;
    while position(&*world.store, PROJECTOR, &cover("account", 9)) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let done: Vec<u128> = process.state().done.iter().map(|(n, _)| *n).collect();
    assert_eq!(done.last(), Some(&9), "{done:?}");
    assert_eq!(
        done.len(),
        5,
        "after every innocent one of the five: {done:?}"
    );
    assert_eq!(given_up(&world), [(1, 3)], "and after the culprit");

    // Nothing is handled before four are open at once.
    process.state().together = 4;
    commits(&world, 11..=14).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(positions(&world, 11..=14), [1; 4]);
}

/// Why (C-2441): a process that was killed from outside, or by two events that it
/// cannot do at once, is none of its events' fault, each of which it can handle.
#[tokio::test(start_paused = true)]
async fn events_that_none_of_them_ended_it_are_all_handled_with_no_failure_told() {
    let process = Process::new(&[], 100);
    let world = world(&process, 5);
    let (told, hub) = started(&world);
    commits(&world, 1..=5).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(process.state().open.len(), 5);
    process.end();
    hub.quiet().await;
    assert_eq!(positions(&world, 1..=5), [1; 5]);
    assert_eq!((failed(&told), given_up(&world)), (vec![], vec![]));
}

/// Why (C-2443): its dead letter says what it does. Given beside others when its
/// stream goes on, it would pull them along each time.
#[tokio::test(start_paused = true)]
async fn an_event_on_the_dlq_for_ending_the_process_comes_back_alone() {
    let process = Process::new(&[1], 1);
    let world = world(&process, 5);
    let (told, hub) = started(&world);
    commit(&world, 1).await;
    hub.quiet().await;
    assert_eq!(given_up(&world), [(1, 3)]);
    process.state().ends.clear();
    commits(&world, [2, 1, 3, 4]).await;
    hub.quiet().await;
    assert_eq!(process.state().ends, [[1], [1], [1]]);
    assert_eq!(positions(&world, 1..=4), [0, 1, 1, 1]);
    assert_eq!(failed(&told), [1; 6]);
}

/// Why (BUS-STUCK-007, BUS-STUCK-008): a handler can have two dead letters on a stream,
/// one that it went on past and one that it stands at. Only what the second says is of
/// the event that is given now: a sound one would be given alone for what the other did,
/// and every stream of the handler wait for it.
#[tokio::test(start_paused = true)]
async fn what_an_event_left_behind_did_is_not_held_against_the_one_after_it() {
    // Nothing is handled before two are open at once.
    let process = Process::new(&[], 2);
    let world = world(&process, 5);
    commits(&world, [1, 1]).await;
    let stream = cover("account", 1);
    let pages = crate::toys::pages(&*world.store, &stream);
    let mark = angzarr_ports::Mark {
        stream: crate::toys::sref(&stream),
        expected: 0,
        next: 1,
    };
    let internal = crate::angzarr_router::error::Code::Internal;
    let bug = CodedError::new(internal, "toy-view-bug", []);
    let failures = [(&pages[0], unanswered(BROKEN_OFF)), (&pages[1], bug)];
    for (event, why) in failures {
        let behind = event.plain_sequence() == 0;
        let why = crate::v1::DiagnosticList {
            items: vec![why.diagnostic()],
        };
        let failed = angzarr_ports::LetterFailure {
            at: at(1),
            why: angzarr_ports::Why::Reasons(why),
        };
        let write = angzarr_ports::Write {
            marks: if behind { &[mark] } else { &[] },
            failure: Some(angzarr_ports::FailedEvent {
                stream: mark.stream,
                position: event.plain_sequence(),
                behind,
                handler_kind: crate::v1::ComponentKind::Projector,
                event,
                tries: NonZeroU32::MIN,
                first: &failed,
                latest: &failed,
                counts: None,
                passes: false,
            }),
            ..angzarr_ports::Write::by(PROJECTOR)
        };
        world.store.write(write).await.expect("a dead letter");
    }

    let (_told, hub) = started(&world);
    commits(&world, [1, 2]).await;
    let quiet = tokio::time::timeout(Duration::from_secs(9), hub.quiet());
    quiet.await.expect("both are given at once");
    assert_eq!(positions(&world, [1, 2]), [3, 1]);
    assert_eq!(given_up(&world), [(1, 1)], "the one left behind");
}

/// Why (C-2444): five streams stopped at one crash would suspend a handler that can
/// handle four of them. Where all five do end it, it is suspended at the third, and
/// the two that are left are not given to it any more.
#[tokio::test(start_paused = true)]
async fn only_what_ended_the_process_alone_counts_towards_the_suspension() {
    for (poison, stopped, handled) in [(vec![1], 1, 4), ((1..=5).collect(), 3, 0)] {
        let process = Process::new(&poison, 5);
        let world = world(&process, 3);
        let (_told, hub) = started(&world);
        commits(&world, 1..=5).await;
        hub.quiet().await;
        assert_eq!(given_up(&world).len(), stopped);
        let done = positions(&world, 1..=5).into_iter().sum::<u64>();
        assert_eq!(done, handled);
        assert_eq!(process.state().ends.len(), 1 + 3 * stopped);
    }
}

/// Why: a stream that is deleted meanwhile has nothing left to be given, and what was
/// given from memory would bring back what a person was promised is gone.
#[tokio::test(start_paused = true)]
async fn one_whose_stream_is_deleted_meanwhile_is_not_given_again() {
    let process = Process::new(&[], 100);
    let world = world(&process, 5);
    let (_told, hub) = started(&world);
    commits(&world, 1..=3).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    process.state().down = true;
    process.end();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let stream = cover("account", 2);
    crate::toys::deletes(&world.kernel, &*world.store, &stream, 1).await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    process.state().down = false;
    hub.quiet().await;
    assert_eq!(positions(&world, [1, 3]), [1, 1]);
    let pages = crate::toys::pages(&*world.store, &stream);
    assert!(tombstone::is(&pages[0]), "its delete is all that is left");
    let given = process.state().done.iter().filter(|(n, _)| *n == 2).count();
    assert_eq!(given, 1, "its delete");
}

/// Why: a stop waits for the steps that run, and one that waited here for logic that
/// never comes back would keep the runtime from ending.
#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_logic_that_is_away() {
    let process = Process::new(&[], 100);
    let world = world(&process, 5);
    let (_told, hub) = started(&world);
    commits(&world, 1..=3).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    process.state().down = true;
    process.end();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let stopping = crate::v1::RuntimeCondition::Stopping;
    world.unwritable.set(stopping, "", None);
    // The few quick tries of the one whose turn it is take three seconds, and the
    // delay after them half a minute.
    let stopped = {
        let hub = Arc::into_inner(hub).expect("nobody else has it");
        tokio::time::timeout(Duration::from_secs(4), hub.stop())
    };
    stopped.await.expect("it ends");
}

/// A broker's connection: what the test sends it, and what each message was
/// answered.
struct Broker {
    messages: tokio::sync::Mutex<mpsc::UnboundedReceiver<u128>>,
    answers: Arc<Mutex<Vec<(u128, Answer)>>>,
}

impl Feed for Broker {
    type Ticket = u128;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<u128>, StoreError> {
        let next = self.messages.lock().await.recv().await;
        let Some(n) = next else {
            return std::future::pending().await;
        };
        Ok(Brought::Notice(Notice {
            stream: StreamKey::try_from(&cover("account", n)).expect("a stream"),
            head: 1,
            pages: Vec::new(),
            trace: None,
            ticket: Some(n),
        }))
    }

    async fn answer(&self, ticket: u128, answer: Answer) -> Result<(), StoreError> {
        self.answers.lock().unwrap().push((ticket, answer));
        Ok(())
    }
}

/// Why (C-2445): told that the five failed, the broker would give them to the next
/// copy, whose process the culprit ends with others open, and so on: it would never be
/// alone. And one that waited here for the five could be handled by another copy.
#[tokio::test(start_paused = true)]
async fn a_copy_behind_a_broker_keeps_what_was_open_and_gives_the_others_back_at_once() {
    let process = Process::new(&[1], 5);
    let world = world(&process, 5);
    commits(&world, 1..=6).await;
    // Another program's events, as its broker brings them.
    world.was_without(PROJECTOR).await;
    let (_told, hub) = started(&world);
    let (send, messages) = mpsc::unbounded_channel();
    let answers = Arc::default();
    let feed = Broker {
        messages: tokio::sync::Mutex::new(messages),
        answers: Arc::clone(&answers),
    };
    let _attached = tokio::spawn(hub.attach(feed));
    (1..=5).for_each(|n| send.send(n).unwrap());
    tokio::time::sleep(Duration::from_millis(1)).await;
    process.state().down = true;
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert_eq!(process.state().ends.len(), 1);
    assert_eq!(*answers.lock().unwrap(), [], "it keeps all five");

    send.send(6).unwrap();
    tokio::time::sleep(Duration::from_millis(1)).await;
    let given_back = answers.lock().unwrap().pop();
    assert!(
        matches!(given_back, Some((6, Answer::Again(_)))),
        "{given_back:?}"
    );

    process.state().down = false;
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let mut answers = answers.lock().unwrap().clone();
    answers.retain(|(n, _)| *n != 6);
    answers.sort_by_key(|(n, _)| *n);
    assert!(matches!(answers[0], (1, Answer::Again(_))), "{answers:?}");
    let innocent = answers[1..].iter().map(|(n, answer)| (*n, *answer));
    let done: Vec<_> = (2..=5).map(|n| (n, Answer::Done)).collect();
    assert_eq!(innocent.collect::<Vec<_>>(), done);
    assert_eq!(given_up(&world), [(1, 3)]);
}
