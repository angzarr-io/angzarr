//! SIMPLE: a command answered once the handlers it names have handled
//! its events, with what each made of them; a resend is a DUPLICATE that hands
//! them only what they are behind on, never an event again; a call that
//! names none, or one not run for its aggregate, is refused before
//! anything runs; a command that is recorded is accepted, whatever its named
//! projectors did, and each says for itself what became of the events.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::{AnyFeed, Called, StreamKey, Turned};
use angzarr_ports::memory::MemoryStore;

use super::{reason, Answered, Hearers, Listening, Told, Waited};
use crate::event_handlers::{Asked, Runs};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, opened, registry, slice, AccountCmd, Edit};
use crate::v1::handler_result::Outcome;
use crate::v1::{
    AlreadyHandled, CommandBook, DeliveryOutcome, EventBook, HandlerAnswer, HandlerResult,
};
use crate::{Failure, Kernel, KernelError, Payload, Recovery, Registry, DEFAULT_SYNC_DEADLINE};
use coded_diagnostic::Diagnostic;

fn deposit(n: u128, cents: i64) -> CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(cents).into_any()).id(n)
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// Poll `future` once, with a waker that does nothing.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// What a projector's apply waits on, until the test opens it.
#[derive(Clone, Default)]
struct Barrier(Arc<Mutex<BarrierState>>);

#[derive(Default)]
struct BarrierState {
    open: bool,
    /// How many applies have reached it.
    reached: usize,
}

impl Barrier {
    fn open(&self) {
        self.0.lock().unwrap().open = true;
    }

    fn reached(&self) -> usize {
        self.0.lock().unwrap().reached
    }

    /// Pending until the barrier is open.
    async fn pass(&self) {
        let mut counted = false;
        std::future::poll_fn(|_| {
            let mut state = self.0.lock().unwrap();
            if !counted {
                state.reached += 1;
                counted = true;
            }
            match state.open {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// A projector the test controls: it records the sequences it is handed,
/// may hold each apply on a barrier, may fail, and answers how many events
/// it was handed.
#[derive(Clone)]
struct View {
    name: &'static str,
    seen: Arc<Mutex<Vec<u64>>>,
    barrier: Option<Barrier>,
    fails: Arc<Mutex<Option<CodedError>>>,
}

impl View {
    fn named(name: &'static str) -> View {
        View {
            name,
            seen: Arc::default(),
            barrier: None,
            fails: Arc::default(),
        }
    }

    fn held(name: &'static str, barrier: &Barrier) -> View {
        View {
            barrier: Some(barrier.clone()),
            ..View::named(name)
        }
    }

    fn seen(&self) -> Vec<u64> {
        self.seen.lock().unwrap().clone()
    }

    fn fail_with(&self, error: Option<CodedError>) {
        *self.fails.lock().unwrap() = error;
    }
}

impl angzarr_router::cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            if let Some(barrier) = &self.barrier {
                barrier.pass().await;
            }
            let failure = self.fails.lock().unwrap().clone();
            if let Some(error) = failure {
                return Err(error);
            }
            let pages = std::iter::once(&request.event);
            let sequences: Vec<u64> = pages.map(|page| page.plain_sequence()).collect();
            self.seen.lock().unwrap().extend(sequences);
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for View {
    fn name(&self) -> &str {
        self.name
    }
}

/// The result of the projector `name`, done with the account's deposit.
fn deposit_projection(name: &str) -> HandlerResult {
    result(name, Outcome::Answered(HandlerAnswer::default()))
}

/// The projector `name`'s result `outcome`.
fn result(name: &str, outcome: Outcome) -> HandlerResult {
    HandlerResult {
        handler: name.to_string(),
        outcome: Some(outcome),
    }
}

/// The toy registry with `views` registered on the account's events.
fn with_views(views: &[&View]) -> Registry {
    let mut registry = registry();
    for view in views {
        registry
            .handler_projector(&["account"], (*view).clone())
            .unwrap();
    }
    registry
}

/// A store holding account 1, opened (sequences 0 and 1).
fn store() -> MemoryStore {
    let store = MemoryStore::new();
    opened(&store, &Arc::new(registry()), 1, 0);
    store
}

/// The account's events in `store`, by sequence.
fn account_sequences(store: &MemoryStore) -> Vec<u64> {
    slice(store, &cover("account", 1))
        .pages
        .iter()
        .map(|page| page.plain_sequence())
        .collect()
}

/// A timer the test controls: each wait asked of it recorded, and complete
/// at once (`fires`) or never.
struct Timer {
    fires: bool,
    asked: Mutex<Vec<Duration>>,
}

impl Timer {
    fn firing() -> Timer {
        Timer {
            fires: true,
            asked: Mutex::default(),
        }
    }

    fn never() -> Timer {
        Timer {
            fires: false,
            asked: Mutex::default(),
        }
    }

    fn asked(&self) -> Vec<Duration> {
        self.asked.lock().unwrap().clone()
    }
}

impl crate::Time for Timer {
    fn sleep(&self, backoff: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.asked.lock().unwrap().push(backoff);
        match self.fires {
            true => Box::pin(std::future::ready(())),
            false => Box::pin(std::future::pending()),
        }
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

#[test]
fn handle_sync_answers_only_once_the_named_projector_has_applied_the_events() {
    let barrier = Barrier::default();
    let view = View::held("balances", &barrier);
    let registry = Arc::new(with_views(&[&view]));
    let timer = Arc::new(Timer::never());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).time_with(timer.clone()),
    ));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let names = names(&["balances"]);

    let sampled = at(30);
    let mut call = pin!(kernel.handle_sync(&store, deposit(3, 25), &names, sampled));
    assert!(poll_once(call.as_mut()).is_pending(), "held at the barrier");
    assert_eq!(barrier.reached(), 1, "the projector's apply is under way");
    assert_eq!(
        account_sequences(&store),
        [0, 1, 2],
        "the decision committed before its projector ran"
    );
    assert_eq!(view.seen(), [] as [u64; 0], "nothing applied yet");
    assert!(
        poll_once(call.as_mut()).is_pending(),
        "still waiting while the barrier holds"
    );

    barrier.open();
    let Poll::Ready(answered) = poll_once(call.as_mut()) else {
        panic!("answered once the projector applied");
    };
    let synced = answered.unwrap().accepted().expect("accepted");
    assert_eq!(view.seen(), [2], "the deposit, applied");
    assert_eq!(synced.handled.delivery(), DeliveryOutcome::Applied);
    let books = synced.handled.books();
    assert_eq!(books.len(), 1);
    assert_eq!(books[0].cover, Some(cover("account", 1)));
    assert_eq!(books[0].pages.len(), 1);
    assert_eq!(synced.results, [deposit_projection("balances")]);
    assert_eq!(
        timer.asked(),
        [Duration::from(TimeLimit::from(DEFAULT_SYNC_DEADLINE))],
        "the deadline is timed once the projector did not answer at once"
    );
}

#[test]
fn each_named_projector_answers_one_projection_a_name_listed_twice_waited_for_once() {
    let (balances, audit) = (View::named("balances"), View::named("audit"));
    let registry = Arc::new(with_views(&[&audit, &balances]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let names = names(&["balances", "audit", "balances"]);

    let synced = kernel
        .handle_sync(&store, deposit(3, 25), &names, at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(
        synced.results,
        [deposit_projection("balances"), deposit_projection("audit")],
        "in the order first named, not registered"
    );
    assert_eq!(balances.seen(), [2], "projected once");
    assert_eq!(audit.seen(), [2]);
}

#[test]
fn a_projector_not_named_runs_as_handle_runs_it_and_answers_nothing() {
    let (balances, other) = (View::named("balances"), View::named("other"));
    let registry = Arc::new(with_views(&[&balances, &other]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let synced = kernel
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(synced.results, [deposit_projection("balances")]);
    assert_eq!(other.seen(), [2], "run, as every registered one is");
}

/// A resend of a SIMPLE call its named projector answered is a DUPLICATE
/// that hands the projector nothing: it is past the command's events, and
/// a projector past an event is never handed it again (the Captain's
/// ruling). Its projection covers the events by its position alone; the
/// answer it gave the first call is kept nowhere to repeat. Guards a
/// resend projecting an event twice.
#[test]
fn a_duplicate_redelivery_answers_the_same_events_and_a_projection_covering_them_by_position() {
    let view = View::named("balances");
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let names = names(&["balances"]);

    let first = kernel
        .handle_sync(&store, deposit(3, 25), &names, at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let again = kernel
        .handle_sync(&store, deposit(3, 25), &names, at(31))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(again.handled.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(
        again.handled.books(),
        first.handled.books(),
        "the same events"
    );
    assert_eq!(first.results, [deposit_projection("balances")]);
    assert_eq!(
        again.results,
        [result(
            "balances",
            Outcome::AlreadyHandled(AlreadyHandled {})
        )],
        "past the events by position, with no answer"
    );
    assert_eq!(view.seen(), [2], "never handed the command's events again");
    assert_eq!(
        account_sequences(&store),
        [0, 1, 2],
        "nothing written again"
    );
}

#[test]
fn a_handle_duplicate_still_runs_no_projector() {
    let view = View::named("balances");
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    kernel
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let handled = kernel
        .handle_any(&store, deposit(3, 25), at(31))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(handled.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(view.seen(), [2], "a plain call runs no named projector");
}

/// `failure` is the kernel's `error`, answered under its spec key `key`,
/// INVALID_ARGUMENT, with `extras`.
fn refused(
    failure: Failure<std::convert::Infallible>,
    error: KernelError,
    extras: &[(&str, &str)],
) {
    assert_eq!(failure, Failure::Kernel(error.clone()));
    assert_eq!(failure.recovery(), Recovery::Invalid);
    let coded = error.as_coded().unwrap();
    assert_eq!(coded.code, Code::InvalidArgument);
    let extras: Vec<(String, String)> = extras
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    assert_eq!(coded.args.into_iter().collect::<Vec<_>>(), extras);
}

#[test]
fn naming_no_projector_is_refused_before_anything_runs() {
    let view = View::named("balances");
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();

    let failure = kernel
        .handle_sync(&store, deposit(3, 25), &[], at(30))
        .ready()
        .err()
        .unwrap();
    refused(failure, KernelError::SyncNoProjectors, &[]);
    assert_eq!(
        KernelError::SyncNoProjectors.code(),
        "ANGZARR_REASON_SYNC_NO_HANDLERS"
    );
    assert_eq!(account_sequences(&store), [0, 1], "nothing persisted");
    assert_eq!(view.seen(), [] as [u64; 0]);
}

#[test]
fn naming_a_projector_not_subscribed_to_the_aggregate_is_refused_before_anything_runs() {
    let view = View::named("balances");
    let mut registry = with_views(&[&view]);
    let ledger_view = View::named("ledger-totals");
    registry
        .handler_projector(&["ledger"], ledger_view.clone())
        .unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();

    for name in ["ledger-totals", "nobody"] {
        let failure = kernel
            .handle_sync(&store, deposit(3, 25), &names(&["balances", name]), at(30))
            .ready()
            .err()
            .unwrap();
        let error = KernelError::SyncProjectorNotSubscribed {
            aggregate: "account".to_string(),
            projector: name.to_string(),
        };
        assert_eq!(error.code(), "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED");
        refused(
            failure,
            error,
            &[("aggregate", "account"), ("handler", name)],
        );
    }
    assert_eq!(account_sequences(&store), [0, 1], "nothing persisted");
    assert_eq!(view.seen(), [] as [u64; 0]);
    assert_eq!(ledger_view.seen(), [] as [u64; 0]);
}

#[test]
fn a_malformed_book_is_refused_as_handle_refuses_it() {
    let registry = Arc::new(with_views(&[&View::named("balances")]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    let failure = kernel
        .handle_sync(
            &store,
            CommandBook::default(),
            &names(&["balances"]),
            at(30),
        )
        .ready()
        .err()
        .unwrap();
    assert_eq!(
        failure,
        Failure::Kernel(KernelError::Malformed(crate::Malformed::NoCover))
    );
}

/// What the projector answers when its view store is down.
fn view_store_down() -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR".to_string(),
        args: [("cause".to_string(), "VIEW_STORE_UNAVAILABLE".to_string())]
            .into_iter()
            .collect(),
        code: Code::Unavailable,
    }
}

/// Why (C-0677, C-0811): the caller of a recorded command that is told of a
/// failed call decides that nothing happened. It is told what is recorded, and
/// of the projector why it has not heard; sending the command again waits for it
/// again.
#[test]
fn a_recorded_command_is_accepted_though_a_named_projector_fails_and_the_next_has_both_projected() {
    let view = View::named("balances");
    view.fail_with(Some(view_store_down()));
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let names = names(&["balances"]);

    let answered = kernel
        .handle_sync(&store, deposit(3, 25), &names, at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(answered.handled.delivery(), DeliveryOutcome::Applied);
    assert_eq!(answered.handled.books().len(), 1, "what it recorded");
    let stream = crate::error::cover_text(&cover("account", 1));
    assert_eq!(
        (crate::toys::why_failed(&answered.results[0]).into_iter()).collect::<Vec<_>>(),
        [
            (
                "cause".to_string(),
                "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR".to_string()
            ),
            (
                "cause.cause".to_string(),
                "VIEW_STORE_UNAVAILABLE".to_string()
            ),
            ("handler".to_string(), "balances".to_string()),
            ("stream".to_string(), stream),
        ],
        "the args by name"
    );
    assert_eq!(account_sequences(&store), [0, 1, 2], "the decision stays");
    let rests = crate::toys::one_letter(&store);
    assert_eq!((&rests.handler[..], view.seen()), ("balances", vec![]));

    view.fail_with(None);
    let again = kernel
        .handle_sync(&store, deposit(3, 25), &names, at(31))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(again.handled.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(again.results, answered.results, "it rests");
    assert_eq!(
        (view.seen(), account_sequences(&store)),
        (vec![], vec![0, 1, 2])
    );
    assert_eq!(crate::toys::letters(&store), [rests]);

    let next = kernel
        .handle_sync(&store, deposit(4, 5), &names, at(32))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(next.results, [deposit_projection("balances")]);
    assert_eq!(view.seen(), [2, 3]);
    assert_eq!(crate::toys::letters(&store), [], "handled");
}

/// Why (C-0677): what one projector made of the events is no other's business:
/// each says its own, and one that fails keeps no other from them.
#[test]
fn each_named_projector_answers_for_itself_whatever_the_others_did() {
    let first = View::named("balances");
    first.fail_with(Some(view_store_down()));
    let second = View::named("statements");
    second.fail_with(Some(CodedError::bug("toy-statements-down", [])));
    let third = View::named("audit");
    let registry = Arc::new(with_views(&[&first, &second, &third]));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let named = names(&["balances", "statements", "audit"]);
    let answered = crate::testing::Attended::new(Kernel::new(Settings::new(registry)))
        .handle_sync(&store, deposit(3, 25), &named, at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let [balances, statements, audit] = &answered.results[..] else {
        panic!("one of each: {:?}", answered.results);
    };
    let causes =
        [balances, statements].map(|one| crate::toys::why_failed(one)["cause.cause"].clone());
    assert_eq!(causes, ["VIEW_STORE_UNAVAILABLE", "toy-statements-down"]);
    assert_eq!(*audit, deposit_projection("audit"));
}

#[test]
fn without_a_deadline_the_call_waits_as_long_as_the_projector_takes() {
    let barrier = Barrier::default();
    let view = View::held("balances", &barrier);
    let registry = Arc::new(with_views(&[&view]));
    let timer = Arc::new(Timer::firing());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .time_with(timer.clone())
            .sync_without_limit(),
    ));
    let store = store();

    let (names, sampled) = (names(&["balances"]), at(30));
    let mut call = pin!(kernel.handle_sync(&store, deposit(3, 25), &names, sampled));
    assert!(poll_once(call.as_mut()).is_pending());
    assert!(poll_once(call.as_mut()).is_pending());
    barrier.open();
    let Poll::Ready(answered) = poll_once(call.as_mut()) else {
        panic!("answered once the projector applied");
    };
    assert_eq!(
        answered.unwrap().accepted().expect("accepted").results,
        [deposit_projection("balances")]
    );
    assert_eq!(timer.asked(), [] as [Duration; 0], "no timer at all");
}

/// Why: a SIMPLE call is bounded by thirty seconds once the host gives
/// the time that can time it, never on a kernel whose sleeps end at once,
/// and a deadline set is the one set, whichever is given first.
#[test]
fn the_deadline_is_thirty_seconds_by_default_where_the_kernel_times_it() {
    let registry = Arc::new(registry());
    let timer = Arc::new(Timer::never());
    assert_eq!(DEFAULT_SYNC_DEADLINE, SignedDuration::from_secs(30));
    assert_eq!(
        Kernel::new(Settings::new(registry.clone()).time_with(timer.clone())).sync_deadline(),
        Some(DEFAULT_SYNC_DEADLINE)
    );
    assert_eq!(
        Kernel::new(Settings::new(registry.clone())).sync_deadline(),
        None,
        "without the host's time the kernel times nothing"
    );
    let set = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).sync_within(Duration::from_secs(2)),
    ));
    assert_eq!(set.sync_deadline(), Some(SignedDuration::from_secs(2)));
    let set_first = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry)
            .sync_without_limit()
            .time_with(timer),
    ));
    assert_eq!(set_first.sync_deadline(), None);
}

#[test]
fn a_decision_that_records_nothing_answers_an_empty_projection_for_each_name() {
    let view = View::named("balances");
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    let nothing = command(cover("account", 1), AccountCmd::Sweep.into_any()).id(3);

    let synced = kernel
        .handle_sync(&store, nothing, &names(&["balances"]), at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(synced.handled.delivery(), DeliveryOutcome::Applied);
    assert_eq!(synced.handled.books(), []);
    assert_eq!(
        synced.results,
        [result(
            "balances",
            Outcome::Answered(HandlerAnswer::default())
        )]
    );
    assert_eq!(view.seen(), [] as [u64; 0], "handed nothing");
}

#[test]
fn handle_sync_is_a_send_future_over_a_send_store() {
    fn send<T: Send>(t: T) -> T {
        t
    }
    let registry = Arc::new(with_views(&[&View::named("balances")]));
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();
    let names = names(&["balances"]);
    let synced = send(kernel.handle_sync(&store, deposit(3, 25), &names, at(30)))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(synced.results.len(), 1);
}

/// A projector the call does not name is the bus's, as under `Handle`
/// (decision 14.171): its failure is reported and dead-lettered, never
/// the caller's, and the named one's projection answers the call.
#[test]
fn a_projector_not_named_that_fails_is_the_buses_as_under_handle() {
    let (balances, other) = (View::named("balances"), View::named("other"));
    other.fail_with(Some(CodedError {
        code: Code::Internal,
        ..view_store_down()
    }));
    let registry = Arc::new(with_views(&[&balances, &other]));
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .told(reports.told());
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));

    let handled = kernel
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), at(30))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let failed = reports.failed();
    let names: Vec<_> = failed.iter().map(|f| f.subscription.as_str()).collect();
    assert_eq!(names, ["other"]);
    crate::toys::one_letter(&store);
    assert_eq!(balances.seen(), [2], "the named one applied");
}

/// A projector that panics.
struct Panicking;

impl angzarr_router::cpb::ProjectorService for Panicking {
    fn project<'a>(
        &'a self,
        _: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { panic!("the view is corrupt") })
    }
}

impl crate::toys::Named for Panicking {
    fn name(&self) -> &str {
        "boom"
    }
}

/// A named projector that panics has failed, its command accepted; the
/// panic never unwinds into the caller. A crash may pass, so it is asked three
/// times before the call is answered the panic and the event's letter is kept.
#[test]
fn a_named_projector_that_panics_has_failed_and_the_command_is_accepted() {
    let mut registry = registry();
    registry.handler_projector(&["account"], Panicking).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();

    let answered = kernel
        .handle_sync(&store, deposit(3, 25), &names(&["boom"]), at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let why = crate::toys::why_failed(&answered.results[0]);
    let panicked = "ANGZARR_REASON_HANDLER_PANICKED".to_string();
    assert!(why.values().any(|value| *value == panicked), "{why:?}");
    crate::toys::one_letter(&store);
    assert_eq!(account_sequences(&store), [0, 1, 2], "the decision stays");
}

/// A projector that is past `next` already, whoever asks: it handed the call
/// nothing.
struct Past {
    next: u64,
    /// How long each who asked said that he waits.
    waits: Mutex<Vec<Deadline>>,
}

impl Past {
    fn new(next: u64) -> Past {
        let waits = Mutex::default();
        Past { next, waits }
    }
}

impl Runs for Past {
    fn told(&self, _: angzarr_ports::Touched) {}

    fn call(&self, _: &StreamKey, _: u64, deadline: Deadline) -> Asked {
        self.waits.lock().unwrap().push(deadline);
        let turned = Turned::To { next: self.next };
        Some(Box::pin(std::future::ready(Ok(Called {
            turned,
            answer: None,
        }))))
    }

    fn backfill(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn put_back(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        unreachable!("it is asked alone")
    }

    fn attach(&self, _: AnyFeed) -> BoxFuture<'static, Result<(), coded_diagnostic::Report>> {
        unreachable!("nothing feeds it")
    }

    fn leave(&self) {}

    fn cut(&self) {}

    fn stop(&self) -> BoxFuture<'static, usize> {
        Box::pin(std::future::ready(0))
    }
}

/// What a call of deposit 3 that names `named` listens for.
fn listening(named: &[&str]) -> Arc<Listening> {
    let checked = crate::check::check(deposit(3, 25), registry().catalog()).expect("sound");
    let input = checked.identify();
    Listening::to(&names(named), (input.cover(), input.command_id()))
}

/// The event that deposit 3 recorded on account 1, its first.
fn deposited() -> EventBook {
    let store = MemoryStore::new();
    let handled = crate::testing::Attended::new(Kernel::new(Settings::new(Arc::new(registry()))));
    opened(&store, &Arc::new(registry()), 1, 0);
    let handled = handled.handle_any(&store, deposit(3, 25), at(30)).ready();
    let handled = handled.unwrap().accepted().expect("accepted");
    handled.books()[0].clone()
}

/// Why (C-1550, ruling 431c): the commit's own notice may have the projector
/// told of the delete before the caller asks for it. It is past the call's
/// events then and nobody saw what it was handed, so the store says whether they
/// were deleted; a stream that only went on is not read for it.
#[test]
fn a_projector_past_a_deleted_streams_events_has_not_handled_them() {
    let stream = cover("account", 1);
    let book = EventBook {
        cover: Some(stream.clone()),
        pages: vec![angzarr_ports::contract::page(0, 1)],
    };
    let handled = Outcome::AlreadyHandled(AlreadyHandled {});
    let deleted = Outcome::Failed(reason(&crate::coordinator::deleted(&stream)));
    for (next, gone, told) in [
        (2, Some(true), deleted),
        (2, Some(false), handled.clone()),
        (1, None, handled),
    ] {
        let wait = crate::Inert;
        let mut waited = Waited::new(listening(&["view"]), None, &wait);
        let runs: Arc<dyn Runs> = Arc::new(Past::new(next));
        let asked = || async { Ok(gone.expect("the store is not asked")) };
        waited.on(&book, |_| Some(Arc::clone(&runs)), asked).ready();
        let results = waited.finish();
        assert_eq!(results, [result("view", told)], "past {next}, {gone:?}");
    }
}

/// Why: a store that cannot say whether the stream was deleted leaves what the
/// projector has handled unknown, which is not that it has.
#[test]
fn what_the_store_cannot_say_of_a_projector_is_its_failure() {
    let wait = crate::Inert;
    let mut waited = Waited::new(listening(&["view"]), None, &wait);
    let runs: Arc<dyn Runs> = Arc::new(Past::new(9));
    let down = || async {
        let cause = angzarr_ports::Cause::new("toy-down", []);
        Err(crate::StoreError::transient(cause))
    };
    let book = deposited();
    waited.on(&book, |_| Some(Arc::clone(&runs)), down).ready();
    let why = crate::toys::why_failed(&waited.finish()[0]);
    assert_eq!(why["cause"], "ANGZARR_REASON_STORE_UNAVAILABLE");
}

/// Why (C-1531): the commit's own notice may have the projector done with the
/// call's event before the call asks for it, and past it by then. What it
/// answered that event is the call's result, and no other: not an earlier event
/// of the command's, nor another input's on the stream.
#[test]
fn an_answer_that_came_before_the_wait_is_the_calls() {
    let book = deposited();
    let ours = book.pages[0].clone();
    let stream = book.cover.clone().unwrap();
    let mut earlier = ours.clone();
    earlier.sequence = angzarr_ports::contract::page(0, 1).sequence;
    let others = crate::v1::EventPage {
        meta: angzarr_ports::contract::page(2, 9).meta,
        ..ours.clone()
    };
    let already = || result("view", Outcome::AlreadyHandled(AlreadyHandled {}));
    for (handler, stream, page, told) in [
        ("view", &stream, &ours, deposit_projection("view")),
        ("view", &stream, &earlier, already()),
        ("view", &stream, &others, already()),
        ("view", &cover("account", 2), &ours, already()),
        ("audit", &stream, &ours, already()),
    ] {
        let wait = crate::Inert;
        let listening = listening(&["view"]);
        if listening.awaits(handler, stream, page) {
            listening.hear(handler, page.plain_sequence(), Told::default());
        }
        let mut waited = Waited::new(listening, None, &wait);
        let runs: Arc<dyn Runs> = Arc::new(Past::new(9));
        let here = || async { Ok(false) };
        waited.on(&book, |_| Some(Arc::clone(&runs)), here).ready();
        assert_eq!(waited.finish(), [told], "{handler} {page:?}");
    }
}

/// The host's time standing still, its clock an hour later at each reading.
#[derive(Default)]
struct SetForward(std::sync::atomic::AtomicU64);

impl crate::Time for SetForward {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        let hours = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        crate::Timestamp::UNIX_EPOCH + Duration::from_secs(3_600 * hours)
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// Why: the projectors that a call names share its deadline, and each has the
/// whole of it. The computer's clock set forward while the first is asked is
/// no time that passed: read so, the second would have none left.
#[test]
fn a_clock_set_forward_takes_no_time_from_the_next_named_projector() {
    let book = EventBook {
        cover: Some(cover("account", 1)),
        pages: vec![angzarr_ports::contract::page(0, 1)],
    };
    let (time, view) = (SetForward::default(), Arc::new(Past::new(1)));
    let named = listening(&["balances", "audit"]);
    let mut waited = Waited::new(named, Some(DEFAULT_SYNC_DEADLINE), &time);
    let gone = || async { unreachable!("the store is not asked") };
    let runs = |_: &str| Some(Arc::clone(&view) as Arc<dyn Runs>);
    waited.on(&book, runs, gone).ready();
    let handled = |name| result(name, Outcome::AlreadyHandled(AlreadyHandled {}));
    assert_eq!(waited.finish(), [handled("balances"), handled("audit")]);
    let whole = Deadline::within(DEFAULT_SYNC_DEADLINE);
    assert_eq!(*view.waits.lock().unwrap(), [whole, whole]);
}

/// A handler at work, that never answers.
struct AtWork;

impl Runs for AtWork {
    fn told(&self, _: angzarr_ports::Touched) {}

    fn call(&self, _: &StreamKey, _: u64, _: Deadline) -> Asked {
        Some(Box::pin(std::future::pending()))
    }

    fn backfill(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn put_back(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        unreachable!("it is asked alone")
    }

    fn attach(&self, _: AnyFeed) -> BoxFuture<'static, Result<(), coded_diagnostic::Report>> {
        unreachable!("nothing feeds it")
    }

    fn leave(&self) {}

    fn cut(&self) {}

    fn stop(&self) -> BoxFuture<'static, usize> {
        Box::pin(std::future::ready(0))
    }
}

/// Why (C-1536, C-0677): at the deadline a handler that has yet to handle an
/// event that came back is late, but where another is still sending and it has
/// handled one of them: then no wait would have ended, and it is told by what it
/// did handle. The one that keeps
/// sending is late, and so is any that has not handled the call's own event.
#[test]
fn an_exchange_that_does_not_end_makes_late_only_who_keeps_it_up() {
    let book = deposited();
    let own = book.pages[0].plain_sequence();
    let back = |to: Vec<u64>| Told {
        back: to,
        ..Told::default()
    };
    // Whether the one that sends keeps on, and how many of the events that came
    // back the other has handled.
    for (goes_on, handled, late) in [
        (true, 1, &["sends"][..]),
        (true, 0, &["sends", "reads"]),
        (false, 0, &["reads"]),
        (false, 1, &["reads"]),
    ] {
        let listening = listening(&["sends", "reads"]);
        listening.hear("sends", own, back(vec![own + 1]));
        listening.hear("sends", own + 1, back(vec![own + 2]));
        for at in own..=own + handled {
            listening.hear("reads", at, Told::default());
        }
        if !goes_on {
            listening.hear("sends", own + 2, Told::default());
        }
        let time = Timer::firing();
        let mut waited = Waited::new(listening, Some(DEFAULT_SYNC_DEADLINE), &time);
        let gone = || async { unreachable!("the store is not asked") };
        let runs = |_: &str| Some(Arc::new(AtWork) as Arc<dyn Runs>);
        waited.on(&book, runs, gone).ready();
        let results = waited.finish();
        let failed = (results.iter())
            .filter(|one| matches!(one.outcome, Some(Outcome::Failed(_))))
            .map(|one| one.handler.as_str());
        assert_eq!(failed.collect::<Vec<_>>(), late, "{results:?}");
        assert_eq!(time.asked().len(), 1, "one time for the whole call");
    }
    let time = Timer::firing();
    let named = listening(&["sends", "reads"]);
    named.hear("sends", own, back(vec![own + 1]));
    let mut waited = Waited::new(named, Some(DEFAULT_SYNC_DEADLINE), &time);
    let gone = || async { unreachable!("the store is not asked") };
    let runs = |_: &str| Some(Arc::new(AtWork) as Arc<dyn Runs>);
    waited.on(&book, runs, gone).ready();
    for result in waited.finish() {
        let why = crate::toys::why_failed(&result);
        assert_eq!(why["cause"], "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    }
}

/// One asked for the events up to a head, which takes as many looks to be past
/// the first that came back as `looks` says, while more come back; past any
/// later one it never is.
struct GoesOn {
    listening: Arc<Listening>,
    own: u64,
}

impl Runs for GoesOn {
    fn told(&self, _: angzarr_ports::Touched) {}

    fn call(&self, _: &StreamKey, head: u64, _: Deadline) -> Asked {
        let (listening, own) = (Arc::clone(&self.listening), self.own);
        let mut looks = 0;
        Some(Box::pin(std::future::poll_fn(move |cx| {
            if head > own + 2 {
                return Poll::Pending;
            }
            if head == own + 2 && looks == 0 {
                looks += 1;
                let back = Told {
                    back: vec![own + 2],
                    ..Told::default()
                };
                listening.hear("sends", own + 1, back);
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Ok(Called {
                turned: Turned::To { next: head },
                answer: Some(Answered::Projected),
            }))
        })))
    }

    fn backfill(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn put_back(&self, _: &StreamKey, _: u64) -> Asked {
        unreachable!("it is asked alone")
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        unreachable!("it is asked alone")
    }

    fn attach(&self, _: AnyFeed) -> BoxFuture<'static, Result<(), coded_diagnostic::Report>> {
        unreachable!("nothing feeds it")
    }

    fn leave(&self) {}

    fn cut(&self) {}

    fn stop(&self) -> BoxFuture<'static, usize> {
        Box::pin(std::future::ready(0))
    }
}

/// Why (C-1536): in an exchange more comes back while a handler is at what came
/// before. Asked anew for all of it each time, one that keeps up would never be
/// seen to have handled any, and would be told as late.
#[tokio::test(start_paused = true)]
async fn one_that_keeps_up_with_an_exchange_is_done_with_what_it_handled() {
    let book = deposited();
    let own = book.pages[0].plain_sequence();
    let listening = listening(&["sends", "reads"]);
    let back = Told {
        back: vec![own + 1],
        ..Told::default()
    };
    listening.hear("sends", own, back);
    let reads = GoesOn {
        listening: Arc::clone(&listening),
        own,
    };
    let reads: Arc<dyn Runs> = Arc::new(reads);
    let runs = |name: &str| match name {
        "reads" => Some(Arc::clone(&reads)),
        _ => Some(Arc::new(AtWork) as Arc<dyn Runs>),
    };
    let time = crate::event_handler::tests::Clock;
    let mut waited = Waited::new(listening, Some(DEFAULT_SYNC_DEADLINE), &time);
    let gone = || async { unreachable!("the store is not asked") };
    waited.on(&book, runs, gone).await;
    let [sends, reads] = &waited.finish()[..] else {
        panic!("two results");
    };
    assert!(matches!(sends.outcome, Some(Outcome::Failed(_))));
    assert_eq!(reads.outcome, Some(super::done()));
}

/// Why (BUS-CALL-001): what a message back records may be handled by another
/// named handler before the message's own answer is here. Its answer is the
/// call's from the moment that the message is sent, or it would be lost and the
/// handler told as one that had nothing to say.
#[test]
fn what_a_message_back_records_is_the_calls_before_the_message_is_answered() {
    let book = deposited();
    let stream = book.cover.clone().unwrap();
    let listening = listening(&["sends", "reads"]);
    let came_back = angzarr_ports::contract::page(3, 9);
    let id = super::input_of(&came_back)
        .expect("caused by an input")
        .clone();
    assert!(!listening.awaits("reads", &stream, &came_back));
    let calls = vec![Arc::clone(&listening)];
    let mut hearers = Hearers::of(calls, ("sends", 2)).expect("one waits");
    hearers.follow(&id);
    assert!(listening.awaits("reads", &stream, &came_back));
    assert!(!listening.awaits("other", &stream, &came_back), "not named");
}
