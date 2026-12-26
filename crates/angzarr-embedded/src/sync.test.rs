//! SIMPLE: a command answered once the projectors it names have projected
//! its events, with their projections; a resend is a DUPLICATE that hands
//! them only what they are behind on, never an event again; a call that
//! names none, or one not run for its aggregate, is refused before
//! anything runs; a named projector that fails or outlasts the deadline
//! fails the call, its decision committed.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::toys::Declares as _;
use crate::Settings;
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::{Called, StreamKey, Turned};
use angzarr_ports::memory::MemoryStore;

use super::{reason, Waited};
use crate::event_handler::Answered;
use crate::event_handlers::Runs;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, opened, registry, slice, AccountCmd, Edit};
use crate::v1::handler_result::Outcome;
use crate::v1::{
    AlreadyHandled, CommandBook, DeliveryOutcome, EventBook, HandlerAnswer, HandlerResult,
};
use crate::{
    DeadlinePassed, Failure, Kernel, KernelError, Payload, Recovery, Registry,
    DEFAULT_SYNC_DEADLINE,
};
use coded_diagnostic::{Diagnostic, Report};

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

/// What a [`View`] answers for a book of `count` events.
fn counted(name: &str, count: usize) -> crate::Any {
    crate::Any {
        type_url: format!("type.googleapis.com/test.{name}.Count"),
        value: vec![count as u8].into(),
    }
}

impl angzarr_router::cpb::ProjectorService for View {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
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
            let pages = request.events.iter().flat_map(|book| &book.pages);
            let sequences: Vec<u64> = pages.map(|page| page.plain_sequence()).collect();
            let count = sequences.len();
            self.seen.lock().unwrap().extend(sequences);
            Ok(cpb::ProjectResponse {
                state: Some(counted(self.name, count)),
                ..cpb::ProjectResponse::default()
            })
        })
    }
}

impl crate::toys::Named for View {
    fn name(&self) -> &str {
        self.name
    }
}

/// The result of the projector `name` handed the account's deposit alone.
fn deposit_projection(name: &str) -> HandlerResult {
    let answer = HandlerAnswer {
        state: Some(counted(name, 1)),
        ..HandlerAnswer::default()
    };
    result(name, Outcome::Answered(answer))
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

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::EPOCH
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
    let mut call = pin!(kernel.handle_sync(&store, deposit(3, 25), &names, &sampled));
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
        [DEFAULT_SYNC_DEADLINE],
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
        .handle_sync(&store, deposit(3, 25), &names, &at(30))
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
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), &at(30))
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
        .handle_sync(&store, deposit(3, 25), &names, &at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let again = kernel
        .handle_sync(&store, deposit(3, 25), &names, &at(31))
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
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), &at(30))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let handled = kernel
        .handle_any(&store, deposit(3, 25), &at(31))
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
        .handle_sync(&store, deposit(3, 25), &[], &at(30))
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
            .handle_sync(&store, deposit(3, 25), &names(&["balances", name]), &at(30))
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
            &at(30),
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

#[test]
fn a_named_projector_that_fails_fails_the_call_its_decision_committed_and_a_resend_waits_again() {
    let view = View::named("balances");
    view.fail_with(Some(view_store_down()));
    let registry = Arc::new(with_views(&[&view]));
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(crate::toys::no_retries()),
    ));
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let names = names(&["balances"]);

    let failure = kernel
        .handle_sync(&store, deposit(3, 25), &names, &at(30))
        .ready()
        .err()
        .unwrap();
    let error = KernelError::SyncProjectionFailed {
        stream: Box::new(cover("account", 1)),
        projector: "balances".to_string(),
        cause: Report::of(&KernelError::Router(view_store_down())),
    };
    assert_eq!(failure, Failure::Kernel(error.clone()));
    assert_eq!(failure.recovery(), Recovery::Retry);
    assert_eq!(error.code(), "ANGZARR_REASON_SYNC_HANDLER_FAILED");
    let coded = error.as_coded().unwrap();
    assert_eq!(coded.code, Code::Unavailable);
    let stream = crate::error::cover_text(&cover("account", 1));
    assert_eq!(
        coded.args.into_iter().collect::<Vec<_>>(),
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
        "the args by name, as the metadata holds them"
    );
    assert_eq!(account_sequences(&store), [0, 1, 2], "the decision stays");
    assert_eq!(crate::toys::one_letter(&store).handler, "balances");
    assert_eq!(view.seen(), [] as [u64; 0]);

    view.fail_with(None);
    let again = kernel
        .handle_sync(&store, deposit(3, 25), &names, &at(31))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(again.handled.delivery(), DeliveryOutcome::Duplicate);
    assert_eq!(again.results, [deposit_projection("balances")]);
    assert_eq!(view.seen(), [2]);
    assert_eq!(account_sequences(&store), [0, 1, 2]);
    assert_eq!(crate::toys::letters(&store), [], "handled");
}

/// Of a SIMPLE call's named projectors' failures, the first stands unless
/// a later one is the store's (owner's ruling "store wins everywhere",
/// 2026-12-12), and once the call has failed no named projector after it
/// runs: two named projectors failing on their own answer the first's,
/// and a third is handed nothing. Guards a later projector's failure
/// displacing the first's (the call would name a projector the call never
/// handed its events), and a projector run, its mark moved, for a call
/// already failed.
#[test]
fn a_later_named_projectors_own_failure_never_displaces_the_first() {
    let first = View::named("balances");
    first.fail_with(Some(view_store_down()));
    let second = View::named("statements");
    second.fail_with(Some(CodedError::bug("toy-statements-down", [])));
    let third = View::named("audit");
    let registry = Arc::new(with_views(&[&first, &second, &third]));
    let named = names(&["balances", "statements", "audit"]);
    let failure = Kernel::new(Settings::new(registry.clone()))
        .handle_sync(&store(), deposit(3, 25), &named, &at(30))
        .ready()
        .err();
    assert!(
        third.seen().is_empty(),
        "handed nothing: {:?}",
        third.seen()
    );
    assert!(
        matches!(
            &failure,
            Some(Failure::Kernel(KernelError::SyncProjectionFailed { projector, .. }))
                if projector == "balances"
        ),
        "the first's: {failure:?}"
    );
}

/// A SIMPLE call's failure met outside a named projector's run (a book
/// that would not upcast for it) fails the call as the projector's own
/// would; a store failure met after it wins (owner's ruling "store wins
/// everywhere", 2026-12-12), and one met after the store's leaves it.
/// Guards the failure met outside the run dropped, the call answered as
/// if the projector had projected, and the precedence of what the call
/// keeps.
#[test]
fn a_failure_met_outside_a_named_projectors_run_fails_the_call() {
    let timer = Timer::never();
    let stream = cover("account", 1);
    let book = crate::v1::EventBook {
        cover: Some(stream.clone()),
        ..crate::v1::EventBook::default()
    };
    let named = names(&["balances", "statements", "audit"]);
    let failed = |projector: &str, cause: Report| KernelError::SyncProjectionFailed {
        stream: Box::new(stream.clone()),
        projector: projector.to_string(),
        cause,
    };
    let unupcast = Report::new("toy-not-upcast");
    let mut waited = super::Waited::new(named.clone(), None, &timer);
    waited.fail("balances", &book, unupcast.clone());
    let alone = waited.finish().err();
    assert_eq!(alone, Some(failed("balances", unupcast.clone())), "alone");

    let down = || crate::StoreError::transient(angzarr_ports::Cause::new("toy-down", []));
    let stored = Report::of(&KernelError::Store(down()));
    let mut waited = super::Waited::new(named, None, &timer);
    waited.fail("balances", &book, unupcast.clone());
    let answered = waited.unread("statements", &book, down());
    assert_eq!(answered, Report::of(&failed("statements", stored.clone())));
    waited.fail("audit", &book, unupcast);
    let kept = waited.finish().err();
    assert_eq!(kept, Some(failed("statements", stored)), "the store's");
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
            .sync_within(None),
    ));
    let store = store();

    let (names, sampled) = (names(&["balances"]), at(30));
    let mut call = pin!(kernel.handle_sync(&store, deposit(3, 25), &names, &sampled));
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
    assert_eq!(DEFAULT_SYNC_DEADLINE, Duration::from_secs(30));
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
        Settings::new(registry.clone()).sync_within(Some(Duration::from_secs(2))),
    ));
    assert_eq!(set.sync_deadline(), Some(Duration::from_secs(2)));
    let set_first = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry).sync_within(None).time_with(timer),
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
        .handle_sync(&store, nothing, &names(&["balances"]), &at(30))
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
    let synced = send(kernel.handle_sync(&store, deposit(3, 25), &names, &at(30)))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    assert_eq!(synced.results.len(), 1);
}

#[test]
fn a_passed_deadline_is_coded_with_its_milliseconds() {
    let passed = DeadlinePassed {
        deadline: Duration::from_millis(1500),
    };
    assert_eq!(passed.code(), "angzarr-embedded-sync-deadline-passed");
    assert!(matches!(
        passed.args()[..],
        [("deadline_ms", coded_diagnostic::Arg::Uint(1500))]
    ));
    assert_eq!(
        passed.to_string(),
        "angzarr-embedded-sync-deadline-passed deadline_ms=1500"
    );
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
        .handle_sync(&store, deposit(3, 25), &names(&["balances"]), &at(30))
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
        _: &'a cpb::ProjectRequest,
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

/// A named projector that panics fails the call, its decision committed; the
/// panic never unwinds into the caller. A crash may pass, so it is asked three
/// times before the call is answered the panic and the event's letter is kept.
#[test]
fn a_named_projector_that_panics_fails_the_call_its_decision_committed() {
    let mut registry = registry();
    registry.handler_projector(&["account"], Panicking).unwrap();
    let registry = Arc::new(registry);
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())));
    let store = store();

    let failure = kernel
        .handle_sync(&store, deposit(3, 25), &names(&["boom"]), &at(30))
        .ready()
        .err()
        .unwrap();
    let Failure::Kernel(KernelError::SyncProjectionFailed {
        projector, cause, ..
    }) = &failure
    else {
        panic!("a projection failure of the call: {failure:?}");
    };
    assert_eq!(projector, "boom");
    assert!(
        cause
            .to_string()
            .contains("ANGZARR_REASON_HANDLER_PANICKED"),
        "{cause}"
    );
    let letter = crate::toys::one_letter(&store);
    assert_eq!(letter.failures, 3, "a crash may pass");
    assert_eq!(account_sequences(&store), [0, 1, 2], "the decision stays");
}

/// A projector that is past `next` already, whoever asks: it handed the call
/// nothing.
struct Past {
    next: u64,
}

impl Runs for Past {
    fn call(
        &self,
        _: &StreamKey,
        _: u64,
        _: Deadline,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
        let turned = Turned::To { next: self.next };
        Box::pin(std::future::ready(Ok(Called {
            turned,
            answer: None,
        })))
    }

    fn backfill(
        &self,
        _: &StreamKey,
        _: u64,
    ) -> BoxFuture<'static, Result<Called<Answered>, CodedError>> {
        unreachable!("it is asked alone")
    }

    fn quiet(&self) -> BoxFuture<'static, u64> {
        unreachable!("it is asked alone")
    }

    fn cut(&self) -> Option<angzarr_bus::StopHandle> {
        None
    }

    fn stop(&self) -> BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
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
        ..EventBook::default()
    };
    let handled = Outcome::AlreadyHandled(AlreadyHandled {});
    let deleted = Outcome::Failed(reason(&crate::coordinator::purged(&stream)));
    for (next, gone, told) in [
        (2, Some(true), deleted),
        (2, Some(false), handled.clone()),
        (1, None, handled),
    ] {
        let wait = crate::Inert;
        let mut waited = Waited::new(names(&["view"]), None, &wait);
        let asked = async { Ok(gone.expect("the store is not asked")) };
        waited.asked("view", &Past { next }, &book, asked).ready();
        let results = waited.finish().expect("answered");
        assert_eq!(results, [result("view", told)], "past {next}, {gone:?}");
    }
}

/// The host's time standing still, its clock set an hour forward each time a
/// projector of it is asked.
#[derive(Default)]
struct SetForward(std::sync::atomic::AtomicU64);

impl crate::Time for SetForward {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        let hours = self.0.load(std::sync::atomic::Ordering::SeqCst);
        crate::UnixTime::from_since_epoch(Duration::from_secs(3_600 * hours))
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// A projector that sets the clock forward and notes the time it was given.
#[derive(Clone)]
struct Setting {
    name: &'static str,
    time: Arc<SetForward>,
    given: Arc<Mutex<Vec<Deadline>>>,
}

impl angzarr_router::cpb::ProjectorService for Setting {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.given.lock().unwrap().push(deadline);
        (self.time.0).fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(cpb::ProjectResponse::default())))
    }
}

impl crate::toys::Named for Setting {
    fn name(&self) -> &str {
        self.name
    }
}

/// Why: the projectors that a call names share its deadline, each given what
/// is left. The computer's clock set forward while the first is asked is no
/// time that passed: read so, the second would have none left, and the call
/// would fail.
#[test]
fn a_clock_set_forward_takes_no_time_from_the_next_named_projector() {
    let time = Arc::new(SetForward::default());
    let given: Arc<Mutex<Vec<Deadline>>> = Arc::default();
    let mut registry = registry();
    for name in ["balances", "audit"] {
        let (time, given) = (Arc::clone(&time), Arc::clone(&given));
        let setting = Setting { name, time, given };
        registry.handler_projector(&["account"], setting).unwrap();
    }
    let registry = Arc::new(registry);
    let store = store();
    crate::toys::caught_up(&store, &registry, &cover("account", 1));
    let settings = Settings::new(registry).time_with(time);
    let kernel = crate::testing::Attended::new(Kernel::new(settings));
    given.lock().unwrap().clear();
    kernel
        .handle_sync(
            &store,
            deposit(3, 25),
            &names(&["balances", "audit"]),
            &at(30),
        )
        .ready()
        .expect("answered in time");
    let whole = Deadline::within(DEFAULT_SYNC_DEADLINE);
    assert_eq!(*given.lock().unwrap(), [whole, whole]);
}
