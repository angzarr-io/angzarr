//! The registry's event handlers on tasks of their own, over a store in
//! memory: what a step of each makes of its failures, and what the store says
//! of a handler that is not moving. What the hub does with any handler
//! (order, holds, marks, stops) is angzarr-bus's tests'.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{start, Events, Hub, Parts, Saved, StreamKey, Turned};
use angzarr_bus::Outcome;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{Backoff, BoxFuture, CommitNotify, Opaque, Position, PositionKey, Waiting};

use super::EventHandler;
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError, PayloadKind, RetryableStatus};
use crate::angzarr_router::policy::{caused_by, command};
use crate::angzarr_router::Deadline;
use crate::kept::tests::{nth, viewing, Viewed, VIEW};
use crate::toys::prelude::*;
use crate::toys::{at, cover, ledger, ledger_root, no_retries, registry, Account, Named};
use crate::v1::{Cover, EventBook, EventPage, RuntimeCondition};
use crate::{Kernel, OnHandlerFailure, OnRetryable, Registry, Settings};

pub(crate) const POLICY: &str = "scripted-policy";
pub(crate) const PROJECTOR: &str = "scripted-view";

/// Business code that fails as its script says, then works.
#[derive(Clone, Default)]
pub(crate) struct Scripted(pub(crate) Arc<Mutex<Script>>);

#[derive(Default)]
pub(crate) struct Script {
    pub(crate) failures: VecDeque<CodedError>,
    handed: Vec<u64>,
    /// How long each attempt was given.
    given: Vec<Option<Duration>>,
    /// It works on what it is handed until this is let go.
    pub(crate) busy: Option<Arc<tokio::sync::Notify>>,
}

impl Scripted {
    pub(crate) fn failing(failures: impl IntoIterator<Item = CodedError>) -> Scripted {
        let scripted = Scripted::default();
        scripted.0.lock().unwrap().failures.extend(failures);
        scripted
    }

    /// The sequence of each event it was handed, each attempt.
    pub(crate) fn handed(&self) -> Vec<u64> {
        self.0.lock().unwrap().handed.clone()
    }

    fn ran(&self, events: Option<&EventBook>) -> Result<EventPage, CodedError> {
        let page = events.and_then(|book| book.pages.first()).cloned();
        let page = page.unwrap_or_default();
        let mut script = self.0.lock().unwrap();
        script.handed.push(page.plain_sequence());
        script.failures.pop_front().map_or(Ok(page), Err)
    }
}

/// [`Scripted`] as a projector of the account.
pub(crate) struct View(pub(crate) Scripted);

impl cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.0 .0.lock().unwrap().given.push(deadline.span());
        let ran = self.0.ran(request.events.as_ref());
        let answered = ran.map(|page| cpb::ProjectResponse {
            projection: Some(crate::pack(&ledger::Record {
                source_sequence: page.plain_sequence(),
                cents: 0,
            })),
            ..cpb::ProjectResponse::default()
        });
        let busy = self.0 .0.lock().unwrap().busy.clone();
        Box::pin(async move {
            if let Some(busy) = busy {
                busy.notified().await;
            }
            answered
        })
    }
}

impl Named for View {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

/// [`Scripted`] as a policy that books each account event in the ledger.
pub(crate) struct Books(pub(crate) Scripted);

impl cpb::PolicyService for Books {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        let answered = self.0.ran(request.events.as_ref()).map(|page| {
            let record = crate::pack(&ledger::Record {
                source_sequence: page.plain_sequence(),
                cents: 1,
            });
            let outputs = vec![command(Some(ledger_root()), record)];
            cpb::ReactResponse {
                outputs: caused_by(outputs, page.sequence.unwrap_or_default()),
            }
        });
        Box::pin(std::future::ready(answered))
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::HandleRefusalResponse::default()),
        ))
    }
}

impl Named for Books {
    fn name(&self) -> &str {
        POLICY
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!["account"]
    }

    fn sends(&self) -> &[String] {
        crate::toys::sends![ledger::Record]
    }
}

/// A failure that may pass.
pub(crate) fn away() -> CodedError {
    CodedError::retryable_bug(RetryableStatus::Unavailable, "toy-away", [])
}

/// One that will not.
pub(crate) fn bug() -> CodedError {
    CodedError::bug("toy-bug", [])
}

/// The host's executor: tokio's, the test's own.
pub(crate) struct Tasks;

impl angzarr_ports::Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(tokio::spawn(task));
    }
}

/// Tokio's clock.
pub(crate) struct Clock;

impl crate::Time for Clock {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(span))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
    }
}

/// A second, then doubling to a minute.
pub(crate) const RETRY: Backoff = Backoff {
    initial: Duration::from_secs(1),
    multiplier: 2.0,
    max: Duration::from_secs(60),
    jitter: 0.0,
};

/// What a handler told its host of: each failure's stream, and what became of
/// it.
type Heard = Arc<Mutex<Vec<(Cover, Outcome)>>>;

/// An application over a store: its kernel, and its handlers' hubs.
pub(crate) struct World {
    pub(crate) store: Arc<MemoryStore>,
    pub(crate) kernel: Kernel,
    pub(crate) unwritable: RuntimeConditions,
}

impl World {
    pub(crate) fn new(registry: Registry, set: impl FnOnce(Settings) -> Settings) -> World {
        let settings = Settings::new(registry)
            .log_with(Arc::new(crate::MemoryDeadLetters::new()))
            .on_retryable(no_retries())
            .time_with(Arc::new(Clock));
        World {
            store: Arc::new(MemoryStore::new()),
            kernel: Kernel::new(set(settings)),
            unwritable: RuntimeConditions::new(),
        }
    }

    pub(crate) fn projecting(view: &Scripted) -> World {
        World::projecting_so(view, |settings| settings)
    }

    pub(crate) fn projecting_so(view: &Scripted, set: impl FnOnce(Settings) -> Settings) -> World {
        let mut registry = registry();
        let view = View(view.clone());
        registry.handler_projector(&["account"], view).unwrap();
        World::new(registry, set)
    }

    pub(crate) fn reacting(policy: &Scripted) -> World {
        World::reacting_so(policy, |settings| settings)
    }

    pub(crate) fn reacting_so(policy: &Scripted, set: impl FnOnce(Settings) -> Settings) -> World {
        let mut registry = registry();
        registry.component_policy(Books(policy.clone())).unwrap();
        World::new(registry, set)
    }

    /// `name` started on its hub.
    fn hub(&self, name: &str) -> Hub<EventHandler<MemoryStore>> {
        self.telling_hub(name, &Heard::default())
    }

    /// [`World::hub`], what it tells of each failure kept in `told`.
    fn telling_hub(&self, name: &str, told: &Heard) -> Hub<EventHandler<MemoryStore>> {
        let handlers = EventHandler::all(&self.kernel, &self.store);
        let mut handlers = handlers.into_iter();
        let handler = handlers.find(|one| one.name() == name).expect("registered");
        let told = Arc::clone(told);
        let telling: super::Telling = Arc::new(move |report: &angzarr_bus::Report<'_>| {
            if let angzarr_bus::Report::Failed(failed) = report {
                let said = (failed.stream.clone(), failed.outcome);
                told.lock().unwrap().push(said);
            }
        });
        let handler = handler.paused_by(self.unwritable.clone()).telling(telling);
        let parts = Parts {
            positions: handler.positions(),
            handler: Arc::new(handler),
            events: Arc::new(Events::new(Arc::clone(&self.store), Arc::new(Opaque))),
            commits: self.store.follow(),
            instances: NonZeroUsize::MIN,
            retry: RETRY,
        };
        start(name, parts, &Tasks, Arc::new(Clock))
    }

    /// The account's `n`th command, accepted: its event `n - 1`.
    pub(crate) async fn commit(&self, n: u128) {
        let when = at(n as i64);
        let handled = (self.kernel).handle::<Account, _>(&*self.store, nth(n), &when);
        crate::toys::accepted(handled.await.expect("handled"));
    }

    /// Where `handler`'s row says it stands on the account.
    pub(crate) fn row(&self, handler: &str) -> Position {
        let stream = account();
        let stream = sref(&stream);
        let key = PositionKey { handler, stream };
        self.store.position(key).ready().expect("read")
    }

    pub(crate) fn letters(&self) -> Vec<angzarr_ports::KeptLetter> {
        use angzarr_ports::DeadLetterStore as _;
        self.store.kept_letters(None, 100).ready().expect("read")
    }

    /// `letter` deleted: what it parked is released.
    async fn delete(&self, letter: &angzarr_ports::KeptLetter) {
        let removed = [letter.id];
        let write = Write {
            removed_letters: &removed,
            ..Write::by(&letter.letter.letter.source_component)
        };
        self.store.write(write).await.expect("deleted");
    }
}

pub(crate) fn account() -> Cover {
    cover("account", 1)
}

pub(crate) fn key() -> StreamKey {
    StreamKey::try_from(&account()).expect("a stream")
}

pub(crate) fn at_rest(next: u64) -> Position {
    Position {
        next,
        waiting: None,
    }
}

/// Held or parked by a failure of the handler's own code.
pub(crate) fn failed(next: u64) -> Position {
    let code = AngzarrReason::UnhandledHandlerError.as_str_name();
    Position {
        next,
        waiting: Some(Waiting::Failed(code.to_string())),
    }
}

// -------------------------------------------------- a failure that may pass

/// Why: a database that is away for an hour is no bad event. A handler that
/// gave up after a few tries would leave a person a letter for each event of
/// the hour. It waits instead, with no letter, whoever asks or not, and the
/// store says what for.
#[tokio::test(start_paused = true)]
async fn a_projectors_failure_that_may_pass_is_waited_out_with_no_letter() {
    let view = Scripted::failing(std::iter::repeat_n(away(), 9));
    let world = World::projecting(&view);
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    let held = hub.tell(&key(), 1).await;
    assert!(matches!(held, Turned::Held(error) if error.args["cause"] == "toy-away"));
    assert_eq!(world.row(PROJECTOR), failed(0));

    hub.quiet().await;
    assert_eq!(world.row(PROJECTOR), at_rest(1));
    assert_eq!(view.handed(), [0; 10]);
    assert!(world.letters().is_empty(), "nothing for a person to do");
}

/// Why: the same, for a handler that decides: its trigger is not given up
/// either, and once it can decide its output is sent once.
#[tokio::test(start_paused = true)]
async fn a_policys_failure_that_may_pass_is_waited_out_with_no_letter() {
    let policy = Scripted::failing(std::iter::repeat_n(away(), 9));
    let world = World::reacting(&policy);
    let hub = world.hub(POLICY);
    world.commit(1).await;
    let held = hub.tell(&key(), 1).await;
    assert!(matches!(held, Turned::Held(error) if error.args["cause"] == "toy-away"));
    assert_eq!(world.row(POLICY), failed(0));

    hub.quiet().await;
    assert_eq!(world.row(POLICY), at_rest(1));
    assert_eq!(policy.handed(), [0; 10]);
    assert!(world.letters().is_empty(), "nothing for a person to do");
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert_eq!(pages(&*world.store, &ledger).len(), 1);
}

/// Why: a blip of a moment is over before the stream need be held at all, so
/// the settings' short burst comes first: no mark is written for it.
#[tokio::test(start_paused = true)]
async fn a_blip_shorter_than_the_burst_of_retries_holds_nothing() {
    let view = Scripted::failing([away(), away()]);
    let burst = OnRetryable {
        max_retries: 2,
        ..OnRetryable::default()
    };
    let world = World::projecting_so(&view, |settings| settings.on_retryable(burst));
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    assert_eq!(hub.tell(&key(), 1).await, Turned::To { next: 1 });
    assert_eq!(view.handed(), [0, 0, 0]);
}

// ----------------------------------------------- a failure that will not

/// Why: a bug fails the same each time, so a person is told, by a letter, and
/// the stream waits for them. The letter, the park and the reason beside the
/// position are one write: a crash between them would leave a stream stopped
/// with nobody told, or a letter whose stream goes on past it. Released, the
/// stream goes on with the event it stopped at, and what came since.
#[tokio::test(start_paused = true)]
async fn a_bug_parks_the_stream_with_its_letter_until_it_is_released() {
    // ABORTED is the framework's alone to say: from business code it is a
    // bug, never a race to run again.
    let aborted = || CodedError {
        code: Code::Aborted,
        ..bug()
    };
    for (name, world) in [
        (PROJECTOR, World::projecting(&Scripted::failing([bug()]))),
        (
            PROJECTOR,
            World::projecting(&Scripted::failing([aborted()])),
        ),
        (POLICY, World::reacting(&Scripted::failing([bug()]))),
        (POLICY, World::reacting(&Scripted::failing([aborted()]))),
    ] {
        let hub = world.hub(name);
        world.commit(1).await;
        assert_eq!(hub.tell(&key(), 1).await, Turned::Paused, "{name}");
        assert_eq!(world.row(name), failed(0));
        world.commit(2).await;
        assert_eq!(hub.tell(&key(), 2).await, Turned::Paused);
        let letters = world.letters();
        assert_eq!(letters.len(), 1, "one letter, at the event");
        assert_eq!(letters[0].parks.as_ref(), Some(&account()));

        world.delete(&letters[0]).await;
        hub.take_up().await.expect("the marks are read");
        hub.quiet().await;
        assert_eq!(world.row(name), at_rest(2), "{name}");
    }
}

/// Why (the owner's ruling 44): an event this build cannot read may be one a
/// newer build can. Passing it would lose it for this handler with nothing
/// but a letter to say so, so it stops the stream as any bug does.
#[tokio::test(start_paused = true)]
async fn an_undecodable_event_pauses_its_stream() {
    let unread = || CodedError::undecodable(PayloadKind::Event, "t", "m", "bad varint");
    let projecting = World::projecting(&Scripted::failing([unread()]));
    let reacting = World::reacting(&Scripted::failing([unread()]));
    for (name, world) in [(PROJECTOR, projecting), (POLICY, reacting)] {
        let hub = world.hub(name);
        world.commit(1).await;
        assert_eq!(hub.tell(&key(), 1).await, Turned::Paused, "{name}");
        assert_eq!(world.letters().len(), 1);
    }
}

/// Why: a handler halted by its parked streams stops on every stream, and an
/// event that comes meanwhile must be found by the release.
#[tokio::test(start_paused = true)]
async fn a_halted_handler_goes_on_everywhere_once_it_is_released() {
    let view = Scripted::failing([bug()]);
    let world = World::projecting_so(&view, |settings| {
        settings.on_handler_failure(OnHandlerFailure::Halt)
    });
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    assert_eq!(hub.tell(&key(), 1).await, Turned::Paused);
    let other = crate::toys::cover("account", 2);
    let opens = crate::toys::command(other.clone(), crate::Payload::to_any(&open()));
    let when = at(9);
    let opened = (world.kernel).handle::<Account, _>(&*world.store, opens, &when);
    crate::toys::accepted(opened.await.expect("handled"));
    let stream = StreamKey::try_from(&other).expect("a stream");
    assert_eq!(hub.tell(&stream, 1).await, Turned::Paused);

    world.delete(&world.letters()[0]).await;
    hub.take_up().await.expect("the marks are read");
    hub.quiet().await;
    for stream in [&account(), &other] {
        assert_eq!(position(&*world.store, PROJECTOR, stream), 1);
    }
}

fn open() -> crate::toys::AccountCmd {
    crate::toys::AccountCmd::Open
}

/// Why: a disk that takes no writes would fail every step at its end, after
/// the business code ran. Nothing is begun until it takes them again, and
/// then with no further call.
#[tokio::test(start_paused = true)]
async fn no_step_begins_while_the_store_takes_no_writes() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.unwritable.set(RuntimeCondition::Unwritable, None);
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    let mut told = std::pin::pin!(hub.tell(&key(), 1));
    let early = tokio::time::timeout(Duration::from_secs(3600), told.as_mut());
    assert!(early.await.is_err(), "it waits");
    assert!(view.handed().is_empty());

    world.unwritable.clear(RuntimeCondition::Unwritable);
    assert_eq!(told.await, Turned::To { next: 1 });
}

// ------------------------------------------ one that keeps its own position

/// Why: its position is its own database's. A copy in the store would
/// disagree with it after a crash between the two commits, and a write for
/// each event would be paid for nothing.
#[tokio::test(start_paused = true)]
async fn one_that_keeps_its_position_has_nothing_written_for_it_in_normal_running() {
    let viewed = Viewed::default();
    let world = World::new(viewing(&viewed), |settings| settings);
    let hub = world.hub(VIEW);
    world.commit(1).await;
    world.commit(2).await;
    assert_eq!(hub.tell(&key(), 2).await, Turned::To { next: 2 });
    assert_eq!(viewed.view(&account()), [0, 1]);
    let kept = angzarr_ports::Processed::processed(&*world.store, VIEW);
    assert!(kept.ready().expect("read").is_empty(), "no row at all");
}

/// Why: what it waits on is not its to remember. The store keeps that, at no
/// position, so that a start asks the projector where it is and goes on.
#[tokio::test(start_paused = true)]
async fn one_that_keeps_its_position_is_marked_while_it_is_held() {
    let viewed = Viewed::default();
    viewed.db().crash_before_commit = Some(1);
    let world = World::new(viewing(&viewed), |settings| settings);
    let hub = world.hub(VIEW);
    world.commit(1).await;
    assert_eq!(hub.tell(&key(), 1).await, Turned::To { next: 1 });
    world.commit(2).await;
    assert!(matches!(hub.tell(&key(), 2).await, Turned::Held(_)));
    assert_eq!(world.row(VIEW), failed(0));

    // The process dies; the next one is told of nothing.
    drop(hub);
    let hub = world.hub(VIEW);
    hub.take_up().await.expect("the marks are read");
    hub.quiet().await;
    assert_eq!(viewed.view(&account()), [0, 1]);
    assert_eq!(world.row(VIEW), at_rest(0), "it waits on nothing");
}

/// Why: a bug of such a projector stops its stream as any other's, though its
/// position is not the store's to hold back.
#[tokio::test(start_paused = true)]
async fn one_that_keeps_its_position_is_parked_with_its_letter() {
    let viewed = Viewed::default();
    viewed.db().fails_on = Some(0);
    let world = World::new(viewing(&viewed), |settings| settings);
    let hub = world.hub(VIEW);
    world.commit(1).await;
    assert_eq!(hub.tell(&key(), 1).await, Turned::Paused);
    assert_eq!(world.row(VIEW), failed(0));
    assert_eq!(world.letters().len(), 1);

    viewed.db().fails_on = None;
    world.delete(&world.letters()[0]).await;
    hub.take_up().await.expect("the marks are read");
    hub.quiet().await;
    assert_eq!(viewed.view(&account()), [0]);
}

/// Why: a person may delete the letter of a stream the projector has gone past
/// by itself since, its view rebuilt. The release still says that the stream
/// waits, and with nothing to hand nothing else would ever clear it: it would
/// be reported as waiting for good.
#[tokio::test(start_paused = true)]
async fn a_release_that_owes_a_self_positioned_projector_nothing_leaves_no_mark() {
    let viewed = Viewed::default();
    viewed.db().fails_on = Some(0);
    let world = World::new(viewing(&viewed), |settings| settings);
    let hub = world.hub(VIEW);
    world.commit(1).await;
    assert_eq!(hub.tell(&key(), 1).await, Turned::Paused);

    let _rebuilt = viewed.clone().applied(&account(), &[0]);
    world.delete(&world.letters()[0]).await;
    hub.take_up().await.expect("the marks are read");
    hub.quiet().await;
    assert_eq!(world.row(VIEW), at_rest(0));
    assert_eq!(viewed.view(&account()), [0], "handed nothing again");
}

/// Why: a projector said to keep its position that has no call for it will not
/// have one in a minute. Reported as an outage, it sends a person to look at
/// a database that is well; as a bug naming the call, to the code.
#[tokio::test(start_paused = true)]
async fn one_without_the_call_about_its_position_is_a_bug_naming_the_call() {
    let call = cpb::projector_service_calls::POSITIONS;
    let viewed = Viewed::default();
    viewed.db().fault = Some(CodedError::missing(call));
    let world = World::new(viewing(&viewed), |settings| settings);
    let hub = world.hub(VIEW);
    world.commit(1).await;
    let Turned::Held(error) = hub.tell(&key(), 1).await else {
        panic!("it is held");
    };
    assert_eq!(error.code, Code::Internal);
    assert_eq!(error.missing_call(), Some(call));
    assert!(viewed.handed().is_empty());
}

// --------------------------------------------------------------- a caller

/// Why: a projector in another process works on for a caller that has gone,
/// unless it is told how long the caller waits. The store's own notice has
/// nobody waiting, and must not be cut short.
#[tokio::test(start_paused = true)]
async fn a_projector_is_given_the_time_its_caller_waits() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    // Started after the commit, the hub is told of it by the caller alone.
    let hub = world.hub(PROJECTOR);
    let within = Deadline::within(Duration::from_secs(5));
    let called = hub.call(&key(), 1, within).await.expect("answered");
    assert_eq!(called.turned, Turned::To { next: 1 });
    world.commit(2).await;
    hub.quiet().await;
    let given = view.0.lock().unwrap().given.clone();
    assert_eq!(given, [Some(Duration::from_secs(5)), None]);
}

/// Why: a caller that waits for its read model is given what the projector
/// answered the events, through the one entry of the stream.
#[tokio::test(start_paused = true)]
async fn a_caller_is_given_the_projectors_answer() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let hub = world.hub(PROJECTOR);
    world.commit(1).await;
    let called = hub.call(&key(), 1, Deadline::NONE).await.expect("answered");
    assert_eq!(called.turned, Turned::To { next: 1 });
    hub.quiet().await;
    assert_eq!(view.handed(), [0], "once, by the call or by the commit");

    world.unwritable.set(RuntimeCondition::Unwritable, None);
    world.commit(2).await;
    let within = Deadline::within(Duration::from_secs(1));
    let late = hub.call(&key(), 2, within).await.expect_err("too late");
    assert_eq!(late.code, Code::DeadlineExceeded);
}

// -------------------------------------------- what the host is told

/// Why: a stream is held by more than its handler's own code: here, by a
/// position nobody can answer. Held in silence it is found by nobody, and
/// with no mark the next start does not know of it: the event is lost to the
/// projector until its stream's next one. The mark is the store's to keep,
/// which is well.
#[tokio::test(start_paused = true)]
async fn one_whose_position_cannot_be_read_is_marked_and_told_of() {
    let viewed = Viewed::default();
    viewed.db().closed = true;
    let world = World::new(viewing(&viewed), |settings| settings);
    let told = Arc::new(Mutex::new(Vec::new()));
    let hub = world.telling_hub(VIEW, &told);
    world.commit(1).await;
    assert!(matches!(hub.tell(&key(), 1).await, Turned::Held(_)));
    let marked = world.row(VIEW).waiting;
    assert!(matches!(marked, Some(Waiting::Failed(_))), "{marked:?}");
    assert_eq!(*told.lock().unwrap(), [(account(), Outcome::Held)]);

    let stopping = hub.stop().await;
    let left = stopping.mark().await;
    assert_eq!(left.len(), 1);
    assert_ne!(left[0].saved, Saved::Not, "the next start knows of it");

    viewed.db().closed = false;
    let hub = world.hub(VIEW);
    hub.take_up().await.expect("the marks are read");
    hub.quiet().await;
    assert_eq!(viewed.view(&account()), [0]);
    assert_eq!(world.row(VIEW), at_rest(0));
}

/// Why: the host is told of what holds a stream by the hub, whoever failed: a
/// handler that told of its own failure as well would have each counted twice.
#[tokio::test(start_paused = true)]
async fn each_failed_attempt_is_told_of_once() {
    for (name, world) in [
        (PROJECTOR, World::projecting(&Scripted::failing([away()]))),
        (POLICY, World::reacting(&Scripted::failing([away()]))),
    ] {
        let told = Heard::default();
        let hub = world.telling_hub(name, &told);
        world.commit(1).await;
        assert!(matches!(hub.tell(&key(), 1).await, Turned::Held(_)));
        hub.quiet().await;
        assert_eq!(
            *told.lock().unwrap(),
            [(account(), Outcome::Held)],
            "{name}"
        );
    }
}
