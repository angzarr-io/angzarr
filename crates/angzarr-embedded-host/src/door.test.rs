//! What a call from outside passes on its way in, and what a stop does to the
//! calls under way. Logic at its work is a thread that blocks until the test lets
//! it go, and the clock is the test's.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::policy::{command, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::{page_event, Deadline};
use angzarr_embedded::v1::{CommandBook, Cover, DeleteStreamRequest};
use angzarr_embedded::{Answer, Failure, Handled, KernelError, Registry, Spawn};
use angzarr_embedded::{CatchUpError, Scope, Suspension, Which};
use angzarr_embedded::{PositionKey, PositionStore as _, ReadStore as _, StoreError, StreamRef};
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::{Arg, Cause, SignedDuration};
use angzarr_proto::unreachable::Logic;
use angzarr_proto_transport_distributed::v1::{
    DiscardDeadLetterRequest, ListDeadLettersRequest, ResumeSuspensionRequest,
};
use angzarr_store_sqlite::{connect, SqliteStore};
use test_dir::TestDir;

use super::tests::fixtures::{any, book, cover, decided, descriptor, no_facts, MET, VERSION};
use super::{App, AppBuilder};
use crate::clock::ManualClock;
use crate::described::Described as _;
use crate::stores::tests::Opening;
use crate::stores::Stores;

pub(crate) const MEET: &str = "/test.meet.v1.Meet";
pub(crate) const BUSY: &str = "ANGZARR_REASON_COMPONENT_BUSY";
pub(crate) const STOPPED: &str = "ANGZARR_REASON_COMPONENT_STOPPED";
/// How long a test waits for what it has set off, before it fails.
const SAFETY_NET: Duration = Duration::from_secs(20);

pub(crate) const fn seconds(many: u64) -> Duration {
    Duration::from_secs(many)
}

/// Where logic waits until the test lets it go.
#[derive(Default)]
pub(crate) struct Gate {
    state: Mutex<Waiting>,
    changed: Condvar,
}

#[derive(Default)]
struct Waiting {
    /// How many came.
    came: usize,
    /// How many may go on.
    may_go: usize,
}

impl Gate {
    /// Logic is here, and blocks its thread.
    pub(crate) fn pass(&self) {
        let mut state = self.state.lock().unwrap();
        state.came += 1;
        let mine = state.came;
        self.changed.notify_all();
        let blocked = |state: &mut Waiting| state.may_go < mine;
        let passed = (self.changed).wait_timeout_while(state, SAFETY_NET, blocked);
        drop(passed.unwrap());
    }

    /// The first `many` that come may go on.
    pub(crate) fn let_go(&self, many: usize) {
        self.state.lock().unwrap().may_go = many;
        self.changed.notify_all();
    }

    /// Wait until `many` have come.
    pub(crate) fn came(&self, many: usize) {
        let state = self.state.lock().unwrap();
        let fewer = |state: &mut Waiting| state.came < many;
        let (state, waited) = (self.changed)
            .wait_timeout_while(state, SAFETY_NET, fewer)
            .unwrap();
        assert!(!waited.timed_out(), "{} of {many} came", state.came);
        assert_eq!(state.came, many);
    }
}

/// Business logic that waits at its gate, and decides one event.
struct Gated(Arc<Gate>);

impl CommandHandlerService for Gated {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        self.0.pass();
        Box::pin(std::future::ready(Ok(decided(MET, VERSION))))
    }

    fn record<'a>(
        &'a self,
        request: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(std::future::ready(no_facts(request)))
    }
}

/// A gate that lets everybody through.
pub(crate) fn open() -> Arc<Gate> {
    let gate = Arc::<Gate>::default();
    gate.let_go(usize::MAX);
    gate
}

/// The aggregates, each at its gate.
pub(crate) fn gated(aggregates: &[(&str, &Arc<Gate>)]) -> Registry {
    let mut registry = Registry::new();
    for (name, gate) in aggregates {
        let logic = Gated(Arc::clone(gate));
        (registry.command_handler(name, logic, descriptor(name))).unwrap();
    }
    registry
}

pub(crate) fn over<R: Stores>(
    stores: R,
    registry: Registry,
    clock: &Arc<ManualClock>,
) -> AppBuilder<R> {
    App::builder(stores, registry, Arc::clone(clock)).spawn_on(crate::counted::current())
}

/// `app` with this limit on a call of its business logic, or told to have none.
pub(crate) fn limited<R: Stores>(app: AppBuilder<R>, limit: Option<Duration>) -> AppBuilder<R> {
    match limit {
        Some(limit) => app.logic_within(limit),
        None => app.logic_without_limit(),
    }
}

pub(crate) type Answered = Result<Answer, Failure<std::convert::Infallible>>;

/// Command `n` to `order`'s stream 1.
pub(crate) fn order(n: u8) -> CommandBook {
    book("order", 1, n, MEET)
}

/// `book` sent on a task of its own.
pub(crate) fn sent<R>(app: &Arc<App<R>>, book: CommandBook) -> tokio::task::JoinHandle<Answered>
where
    R: Stores<Key = ()> + 'static,
{
    let app = Arc::clone(app);
    tokio::spawn(async move { app.handle(book).await })
}

/// The reason that `answered` failed for, which may pass, and the aggregate it
/// names, by its streams.
pub(crate) fn turned_away<T>(
    answered: Result<T, Failure<std::convert::Infallible>>,
) -> (String, String) {
    match answered {
        Err(Failure::Kernel(KernelError::Router(refused))) => {
            assert_eq!(refused.code, Code::Unavailable);
            (refused.key.clone(), refused.args["aggregate"].clone())
        }
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("accepted"),
    }
}

pub(crate) fn turned(reason: &str, aggregate: &str) -> (String, String) {
    (reason.to_string(), aggregate.to_string())
}

pub(crate) fn applied(answered: Answered) {
    match answered {
        Ok(Answer::Accepted(Handled::Applied(_))) => {}
        Ok(Answer::Accepted(_)) => panic!("recorded before"),
        Ok(Answer::Refused(refused)) => panic!("{refused}"),
        Err(failure) => panic!("{failure:?}"),
    }
}

/// `work` polled once: whether it goes on.
pub(crate) async fn goes_on<F: Future>(work: &mut Pin<Box<F>>) -> bool {
    std::future::poll_fn(|cx| std::task::Poll::Ready(work.as_mut().poll(cx).is_pending())).await
}

/// How many events `cover`'s stream has.
pub(crate) async fn events<R: Stores<Key = ()>>(app: &App<R>, cover: &Cover) -> usize {
    let pages = app.events(cover).await.expect("read");
    pages
        .iter()
        .filter(|page| page_event(page).is_some())
        .count()
}

/// Why (C-0786): with no room for it, a caller is told at once, and what it was
/// told may pass; a queue without an end would hold them all for the one slow
/// aggregate, and the others with them. The room is each aggregate's own, and
/// comes back.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_beyond_the_room_is_turned_away_at_once() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let registry = gated(&[("order", &gate), ("payment", &open())]);
    let store = Arc::new(MemoryStore::new());
    let app = over(Arc::clone(&store), registry, &clock).calls_at_once(1);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let first = sent(&app, order(1));
    gate.came(1);
    let another = book("order", 2, 2, MEET);
    let busy = app.handle(another.clone()).await;
    assert_eq!(turned_away(busy), turned(BUSY, "order"));
    let deleted = DeleteStreamRequest {
        stream: Some(cover("order", 2)),
        ..Default::default()
    };
    let deleted = app.delete_stream(&deleted).await.expect_err("no room");
    assert_eq!(deleted.key, BUSY);
    applied(app.handle(book("payment", 1, 3, MEET)).await);
    gate.let_go(usize::MAX);
    applied(first.await.unwrap());
    applied(app.handle(another).await);
}

/// Why (C-1120, C-0786; the owner's ruling Q16): a stop loses no call that was
/// accepted, and takes no later one. It does not wait out its time where there is
/// nothing to wait for.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_serves_the_calls_under_way_and_takes_no_later_one() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let store = Arc::new(MemoryStore::new());
    let app = over(Arc::clone(&store), gated(&[("order", &gate)]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let first = sent(&app, order(1));
    gate.came(1);
    let mut stop = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut stop).await);
    let later = app.handle(order(2)).await;
    assert_eq!(turned_away(later), turned(STOPPED, "order"));
    gate.let_go(usize::MAX);
    applied(first.await.unwrap());
    stop.await;
    assert_eq!(clock.elapsed(), Duration::ZERO);
    gate.came(1);
    let after = app.handle(order(2)).await;
    assert_eq!(turned_away(after), turned(STOPPED, "order"));
}

/// Why (C-2112): the platform kills what does not stop in time, and with it
/// everything that a stop would still have put in order. The caller is told to
/// try again, nothing of its command is kept, and what the logic still answers
/// goes nowhere: with a limit, where it runs on a thread of its own, and without.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_outlasts_the_stop_is_cut_off_and_can_be_sent_again() {
    for limit in [None, Some(seconds(30))] {
        let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
        let store = Arc::new(MemoryStore::new());
        let app = over(Arc::clone(&store), gated(&[("order", &gate)]), &clock);
        let app = limited(app, limit).start().await;
        let app = Arc::new(app.expect("the app starts"));
        let first = sent(&app, order(1));
        gate.came(1);
        let mut stop = Box::pin(app.shutdown(seconds(10)));
        assert!(goes_on(&mut stop).await);
        clock.advance(seconds(9));
        assert!(goes_on(&mut stop).await, "it has its ten seconds");
        clock.advance(seconds(1));
        stop.await;
        assert_eq!(clock.elapsed(), seconds(10));
        gate.let_go(usize::MAX);
        let cut = turned_away(first.await.unwrap());
        assert_eq!(cut, turned(STOPPED, "order"));
        drop(app);

        let app = over(Arc::clone(&store), gated(&[("order", &open())]), &clock);
        let app = app.start().await.expect("it starts again");
        assert_eq!(events(&app, &cover("order", 1)).await, 0);
        applied(app.handle(order(1)).await);
        assert_eq!(events(&app, &cover("order", 1)).await, 1);
    }
}

/// Why (review S2): somebody may still hold the application, a served call above
/// all. Its stores are closed all the same, once, or the next start would find
/// them open; and none is opened after.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_closes_the_stores_while_a_call_is_held() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let stores = Opening::starting_with(&["a"]);
    let app = over(stores.clone(), gated(&[("order", &gate)]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let held = Arc::clone(&app);
    let held = tokio::spawn(async move {
        let key = "a".to_string();
        turned_away(held.handle_in(&key, order(1)).await)
    });
    gate.came(1);
    app.shutdown(Duration::ZERO).await;
    assert_eq!(
        (stores.closed(), stores.closes()),
        (vec!["a".to_string()], 1)
    );
    let late = app.events_in(&"b".to_string(), &cover("order", 1)).await;
    let late = late.expect_err("not opened").to_string();
    assert!(late.contains(STOPPED), "{late}");
    assert_eq!(stores.opened(), ["a"]);
    gate.let_go(usize::MAX);
    assert_eq!(held.await.unwrap(), turned(STOPPED, "order"));
}

/// `failure` of an application that has stopped, for whoever `named` was asked for.
#[track_caller]
pub(crate) fn stopped_for(failure: StoreError, named: &[(&'static str, &str)]) {
    let args = named
        .iter()
        .map(|(arg, name)| (*arg, Arg::Str(name.to_string())));
    let code = match named {
        [] => "RUNTIME_CONDITION_STOPPING",
        _ => STOPPED,
    };
    assert_eq!(failure, StoreError::transient(Cause::new(code, args)));
}

/// The store's failure that `failure` is.
#[track_caller]
pub(crate) fn of_the_store<T>(answered: Result<T, KernelError>) -> StoreError {
    match answered.map(drop) {
        Err(KernelError::Store(failure)) => failure,
        other => panic!("{other:?}"),
    }
}

/// Whom `refused`, a store not opened, is about: its cause's arguments that say so.
#[track_caller]
fn about(refused: CodedError) -> Vec<(String, String)> {
    assert_eq!(refused.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
    let named = ["cause.name", "cause.aggregate", "cause.component"];
    let args = refused.args.into_iter();
    args.filter(|(arg, _)| named.contains(&arg.as_str()))
        .collect()
}

/// [`about`] this aggregate.
fn aggregate(name: &str) -> Vec<(String, String)> {
    ["cause.aggregate", "cause.name"]
        .map(|arg| (arg.to_string(), name.to_string()))
        .to_vec()
}

/// [`about`] this component, an event handler.
fn component(name: &str) -> Vec<(String, String)> {
    ["cause.component", "cause.name"]
        .map(|arg| (arg.to_string(), name.to_string()))
        .to_vec()
}

/// An application that has stopped, and that had opened store `a` of `stores`.
async fn stopped_over(stores: &Opening) -> App<Opening> {
    let registry = gated(&[("order", &open())]);
    let app = over(stores.clone(), registry, &ManualClock::new());
    let app = app.start().await.expect("the app starts");
    app.shutdown(Duration::ZERO).await;
    app
}

/// Why: a caller reads in an answer whom it was about, and takes what stands under
/// `component` for a component's name, never the name of the store that was not
/// opened. A call that asks for nobody is told that the runtime stops.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_not_opened_for_a_stop_names_whom_it_was_asked_for() {
    let stores = Opening::starting_with(&["a"]);
    let app = stopped_over(&stores).await;
    let (key, stream) = (&"b".to_string(), cover("order", 1));
    let order = [("name", "order"), ("aggregate", "order")];
    let view = [("name", "view"), ("component", "view")];

    stopped_for(of_the_store(app.events_in(key, &stream).await), &order);
    let caught_up = app
        .catch_up_in(key, "view", Scope::Stream(stream.clone()))
        .await;
    match caught_up.map(drop) {
        Err(CatchUpError::StoreUnavailable { cause }) => stopped_for(cause, &view),
        other => panic!("{other:?}"),
    }
    let resumed = app.resume_in(key, &Suspension::of_handler("view")).await;
    stopped_for(resumed.expect_err("not opened"), &view);

    let readiness = app.component_readiness_in(key, "view").await;
    assert_eq!(about(readiness.expect_err("not opened")), component("view"));
    let request = ResumeSuspensionRequest {
        component: "view".to_string(),
        ..Default::default()
    };
    let resumed = app.resume_suspension_in(key, &request).await;
    assert_eq!(about(resumed.expect_err("not opened")), component("view"));

    assert_eq!(stores.opened(), ["a"]);
}

/// Why: as above, of the calls about dead letters. One asked for by its id, or all of
/// them, names nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_not_opened_for_dead_letters_names_whose_they_are() {
    let app = stopped_over(&Opening::starting_with(&["a"])).await;
    let (key, stream) = (&"b".to_string(), cover("order", 1));
    let asked = |handler: &str, stream: Option<Cover>| ListDeadLettersRequest {
        handler: handler.to_string(),
        stream,
        ..Default::default()
    };
    for (request, named) in [
        (asked("view", Some(stream.clone())), component("view")),
        (asked("", Some(stream.clone())), aggregate("order")),
        (asked("", None), vec![]),
    ] {
        let listed = app.dead_letters_in(key, &request).await;
        assert_eq!(about(listed.expect_err("not opened")), named);
    }
    for (which, named) in [
        (Which::Handler("view".to_string()), component("view")),
        (Which::Stream(stream.clone()), aggregate("order")),
        (Which::Id(1), vec![]),
    ] {
        let put_back = app.put_back_in(key, which).await.map(drop);
        assert_eq!(about(put_back.expect_err("not opened")), named);
    }
    let request = DiscardDeadLetterRequest {
        id: 1,
        ..Default::default()
    };
    let discarded = app.discard_dead_letter_in(key, &request).await;
    assert_eq!(about(discarded.expect_err("not opened")), vec![]);
}

/// Why (C-2113): a policy at work when the stop begins has to end what it began:
/// turned away as a client is, its event would be left with a dead letter at each
/// stop.
#[tokio::test(flavor = "multi_thread")]
async fn while_an_application_stops_its_components_still_reach_each_other() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let mut registry = gated(&[("order", &open()), ("inventory", &open())]);
    let at_work = Arc::clone(&gate);
    let reserves = PolicyDispatch::new("order-inventory")
        .sending(["test.inventory.v1.Meet"])
        .on_event("order", MET.trim_start_matches('/'), move |_, _| {
            at_work.pass();
            let root = cover("inventory", 7).root;
            Ok(vec![command(root, any("/test.inventory.v1.Meet"))])
        });
    registry.dispatch_policy(reserves).unwrap();
    let store = Arc::new(MemoryStore::new());
    let app = over(Arc::clone(&store), registry, &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    applied(app.handle(order(1)).await);
    gate.came(1);
    let mut stop = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut stop).await);
    let client = app.handle(book("inventory", 7, 2, MEET)).await;
    assert_eq!(turned_away(client), turned(STOPPED, "inventory"));
    gate.let_go(usize::MAX);
    stop.await;
    assert_eq!(clock.elapsed(), Duration::ZERO);
    assert_eq!(events(&app, &cover("inventory", 7)).await, 1);
    let from = cover("order", 1);
    let stream = StreamRef::try_from(&from).unwrap();
    let passed = store.position(PositionKey {
        handler: "order-inventory",
        stream,
    });
    assert_eq!(passed.await, Ok(1));
}

/// Why: two hosts' signals, or a host that stops in its handler and at its end,
/// must not close a store under the first stop, nor find a child gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_stop_waits_for_the_first() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let store = Arc::new(MemoryStore::new());
    let app = over(Arc::clone(&store), gated(&[("order", &gate)]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let held = sent(&app, order(1));
    gate.came(1);
    let mut first = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut first).await);
    let mut second = Box::pin(app.shutdown(Duration::ZERO));
    assert!(goes_on(&mut second).await);
    gate.let_go(usize::MAX);
    applied(held.await.unwrap());
    first.await;
    assert_eq!(second.await.stores, Ok(()));
}

/// What `work` comes to, which nothing the test holds keeps waiting.
async fn soon<F: Future>(work: F) -> F::Output {
    let ended = tokio::time::timeout(SAFETY_NET, work).await;
    ended.expect("it ends")
}

/// Its one connection is waited for as if for ever.
async fn in_memory() -> SqliteStore {
    let settings = connect::Settings {
        busy_timeout: SignedDuration::from_hours(1),
        ..Default::default()
    };
    let connections = connect::in_memory(&settings).await;
    SqliteStore::over(connections.unwrap())
}

/// The call whose write, the next one, waits at `gate` and then for `meanwhile`.
fn held_writing(
    app: &Arc<App<Arc<FaultyStore<SqliteStore>>>>,
    gate: &Arc<Gate>,
    meanwhile: impl FnOnce(&SqliteStore) + Send + 'static,
) -> tokio::task::JoinHandle<Answered> {
    let held = Arc::clone(gate);
    app.store().before(At::Write, move |store| {
        held.pass();
        meanwhile(store);
    });
    let call = sent(app, order(1));
    gate.came(1);
    call
}

/// An application over SQLite whose first write waits at `gate`, and its call,
/// whose write the store has in hand.
async fn writing(
    clock: &Arc<ManualClock>,
    gate: &Arc<Gate>,
    spawn: Arc<dyn Spawn>,
) -> (
    Arc<App<Arc<FaultyStore<SqliteStore>>>>,
    tokio::task::JoinHandle<Answered>,
) {
    let store = Arc::new(FaultyStore::new(in_memory().await));
    let app = over(Arc::clone(&store), gated(&[("order", &open())]), clock);
    let app = app.spawn_on(spawn).start().await;
    let app = Arc::new(app.expect("the app starts"));
    let call = held_writing(&app, gate, |_| {});
    (app, call)
}

/// Why (C-1125): a caller that leaves once the store has the write cannot know
/// whether it landed. It is finished, so that the event is there for a resend to
/// find.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_has_begun_is_finished_though_its_caller_leaves() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let (app, call) = writing(&clock, &gate, crate::counted::current()).await;
    // It has the one connection of a store in memory, so the write is not made
    // before the caller has left.
    let reads = app.store().begin_read().await.expect("a unit");
    call.abort();
    gate.let_go(usize::MAX);
    assert!(call.await.expect_err("dropped").is_cancelled());
    drop(reads);
    // Once its place is free it has ended.
    app.door.until(|inside| inside.calls.is_empty()).await;
    assert_eq!(events(&app, &cover("order", 1)).await, 1);
    match app.handle(order(1)).await {
        Ok(Answer::Accepted(Handled::Duplicate(found))) => assert_eq!(found.pages.len(), 1),
        other => panic!("{:?}", other.map(drop)),
    }
}

/// Why: a store that does not answer, its machine gone without a word, answers no
/// write either, and a stop that waited for one would outlast its time and be
/// killed. A write that is cut off is what a crash leaves: it may have landed, so its
/// caller is told what is known, and sends the same again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_cuts_off_a_write_that_does_not_end() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let (app, call) = writing(&clock, &gate, crate::counted::current()).await;
    // The one connection: the write waits for it from here on.
    let reads = app.store().begin_read().await.expect("a unit");
    gate.let_go(usize::MAX);
    let mut stop = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut stop).await);
    clock.advance(seconds(10));
    assert_eq!(soon(stop).await.stores, Ok(()));
    match soon(call).await.expect("answered") {
        Err(Failure::Kernel(KernelError::Store(unsure))) => {
            let named = [("name", "order"), ("aggregate", "order")];
            let named = named.map(|(name, value)| (name, Arg::Str(value.to_string())));
            let stopped = StoreError::transient(Cause::new(STOPPED, named));
            assert_eq!(unsure, stopped);
        }
        other => panic!("{:?}", other.map(drop)),
    }
    drop(reads);
}

/// Why: a stop waits for no write of a call, so the store may be closed, and the file
/// opened by the next start of the same process, while a thread is still about to
/// make one. That write must reach neither: it lands in no closed store, holds no
/// lock on the file, and its caller is not told that it was made.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_made_after_its_store_is_closed_reaches_no_file() {
    let dir = TestDir::new("door");
    let path = dir.path().join("events.db");
    let opened = async || {
        let connections = connect::to_write(&path, &Default::default()).await;
        Arc::new(FaultyStore::new(SqliteStore::over(connections.unwrap())))
    };
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let store = opened().await;
    let app = over(Arc::clone(&store), gated(&[("order", &open())]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let call = held_writing(&app, &gate, |_| {});
    soon(app.shutdown(Duration::ZERO)).await;
    soon(store.inner().close()).await.expect("closed");

    let next = opened().await;
    let again = over(Arc::clone(&next), gated(&[("order", &open())]), &clock);
    let again = again.start().await.expect("the next start");
    gate.let_go(usize::MAX);
    match soon(call).await.expect("answered") {
        Err(Failure::Kernel(KernelError::Store(_))) => {}
        other => panic!("{:?}", other.map(drop)),
    }
    assert_eq!(events(&again, &cover("order", 1)).await, 0);
    applied(soon(again.handle(order(1))).await);
    assert_eq!(events(&again, &cover("order", 1)).await, 1);
    again.shutdown(Duration::ZERO).await;
    next.inner().close().await.expect("closed");
}

/// Why: as above, of the test write that is made while a store refuses writes: a
/// store that is silent is one that has just refused some.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_cuts_off_a_test_write_that_does_not_end() {
    let clock = ManualClock::new();
    let store = Arc::new(FaultyStore::new(in_memory().await));
    let app = over(Arc::clone(&store), gated(&[("order", &open())]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    store.fail([Fault::Error(full)]);
    let call = sent(&app, order(1));
    // The next try, as the test write, is made once the clock moves.
    let refused = async {
        while store.attempts() == 0 || clock.wakes().is_empty() {
            tokio::task::yield_now().await;
        }
    };
    soon(refused).await;
    let reads = store.begin_read().await.expect("a unit");
    let tested = async {
        while store.probes() == 0 {
            if !clock.wakes().is_empty() {
                clock.advance(seconds(1));
            }
            tokio::task::yield_now().await;
        }
    };
    soon(tested).await;
    assert_eq!(soon(app.shutdown(Duration::ZERO)).await.stores, Ok(()));
    soon(call)
        .await
        .expect("answered")
        .map(drop)
        .expect_err("cut off");
    drop(reads);
}

/// Why: a write that lost its race leaves nothing to finish, and its caller is
/// gone: were the command decided again, logic would be asked for nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_did_not_land_is_not_made_again_for_a_caller_that_has_left() {
    let (clock, gate, logic) = (ManualClock::new(), Arc::<Gate>::default(), open());
    let store = Arc::new(FaultyStore::new(in_memory().await));
    let app = over(Arc::clone(&store), gated(&[("order", &logic)]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let call = held_writing(&app, &gate, |store| {
        let page = angzarr_ports::contract::page(0, 9);
        let stream = cover("order", 1);
        let stream = StreamRef::try_from(&stream).unwrap();
        let first = angzarr_ports::contract::append(store, stream, 0, std::slice::from_ref(&page));
        let runtime = tokio::runtime::Handle::current();
        runtime.block_on(first).expect("another is first");
    });
    call.abort();
    gate.let_go(usize::MAX);
    app.door.until(|inside| inside.calls.is_empty()).await;
    assert!(call.await.expect_err("dropped").is_cancelled());
    logic.came(1);
    assert_eq!(app.store().attempts(), 1);
}

/// Why (788): what a store says of other copies decides who is looked after and whether a
/// reactor writes its start. The runtime's own wraps must not turn a shared database's yes into
/// the default, which is no.
#[test]
fn a_store_as_a_call_has_it_says_whether_other_copies_use_it() {
    use angzarr_embedded::Store as _;
    for shared in [false, true] {
        let store = FaultyStore::new(MemoryStore::new());
        let store = match shared {
            true => store.shared(),
            false => store,
        };
        let door = crate::door::Door::new(std::num::NonZeroUsize::MIN);
        let at_door = crate::door::AtDoor {
            store: Arc::new(angzarr_embedded::Observed::new(store, Default::default())),
            place: door.enter(Logic::Aggregate("order")).expect("room"),
        };
        assert_eq!(at_door.is_shared(), shared);
    }
}
