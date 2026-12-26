//! What a caller is told whose call a stop cuts, at each step it may have come
//! to, and how a stop ends whatever it meets: a projector at its work, a store
//! being opened, an earlier stop that was given up half way.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_ports::DeadLetterStore as _;
use angzarr_embedded::angzarr_router::cpb::{self, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    diagnostic_arg::Value, handler_result::Outcome, CommandBook, Cover, DeleteStreamRequest,
    DeliveryOutcome, Diagnostic, EventPage, HandlerAnswer, HandlerResult, ReferenceBook,
};
use angzarr_embedded::{
    Answer, Failure, HandledSync, KernelError, OnRetryable, PositionKey, PositionStore as _,
    PublishFailure, Publishes, Registry, StoreError, StreamRef,
};
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_proto_transport_distributed::v1 as wire;
use tokio::sync::{Notify, Semaphore};

use super::door_tests::{
    applied, events, gated, goes_on, open, order, over, seconds, sent, turned, turned_away, Gate,
    MEET, STOPPED,
};
use super::tests::fixtures::{book, cover, descriptor};
use super::tests::sampled;
use super::App;
use crate::clock::ManualClock;
use crate::counted::Living;
use crate::described::{Described as _, Named};
use crate::stores::Stores;

/// How long a test waits for what is to end, before it fails.
const SAFETY_NET: Duration = Duration::from_secs(20);

/// A projector at its gate.
struct View {
    name: &'static str,
    gate: Arc<Gate>,
}

impl Named for View {
    fn name(&self) -> &str {
        self.name
    }
}

impl ProjectorService for View {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.gate.pass();
        Box::pin(std::future::ready(Ok(cpb::ProjectResponse::default())))
    }
}

/// The order aggregate, which decides at once, and projectors of it, each at its
/// gate.
fn viewed(views: &[(&'static str, &Arc<Gate>)]) -> Registry {
    let mut registry = gated(&[("order", &open())]);
    for (name, gate) in views {
        let gate = Arc::clone(gate);
        registry
            .handler_projector(&["order"], View { name, gate })
            .unwrap();
    }
    registry
}

type AnsweredSync = Result<Answer<HandledSync>, Failure<std::convert::Infallible>>;

/// `order`'s command `n` sent, naming `views` to wait for.
fn waiting<R>(
    app: &Arc<App<R>>,
    n: u8,
    views: &[&str],
) -> impl Future<Output = AnsweredSync> + Send + 'static
where
    R: Stores<Key = ()> + 'static,
{
    let app = Arc::clone(app);
    let views: Vec<String> = views.iter().map(|view| view.to_string()).collect();
    async move { app.handle_sync(order(n), &views, &sampled(1)).await }
}

/// [`waiting`], on a task of its own.
fn waits<R>(app: &Arc<App<R>>, n: u8, views: &[&str]) -> tokio::task::JoinHandle<AnsweredSync>
where
    R: Stores<Key = ()> + 'static,
{
    tokio::spawn(waiting(app, n, views))
}

/// What `call` is answered, within the safety net.
async fn told<T>(call: tokio::task::JoinHandle<T>) -> T {
    let told = tokio::time::timeout(SAFETY_NET, call).await;
    told.expect("it is answered").expect("it does not panic")
}

/// The text of `failed`'s arg `name`.
fn arg<'d>(failed: &'d Diagnostic, name: &str) -> Option<&'d str> {
    let arg = failed.typed_args.iter().find(|arg| arg.name == name)?;
    match arg.value.as_ref()? {
        Value::Text(text) => Some(text),
        _ => None,
    }
}

/// The accepted call's delivery, its events' number, and its results.
fn accepted(answered: AnsweredSync) -> (DeliveryOutcome, usize, Vec<HandlerResult>) {
    match answered {
        Ok(Answer::Accepted(HandledSync { handled, results })) => {
            let recorded = handled.books().iter().map(|book| book.pages.len()).sum();
            (handled.delivery(), recorded, results)
        }
        other => panic!("not accepted: {:?}", other.map(drop)),
    }
}

/// `result` says that its handler had not heard when the application stopped.
#[track_caller]
fn unheard(result: &HandlerResult) {
    let Some(Outcome::Failed(failed)) = &result.outcome else {
        panic!("an error of its own: {result:?}");
    };
    assert_eq!(failed.code, "ANGZARR_REASON_SYNC_HANDLER_FAILED");
    assert_eq!(arg(failed, "handler"), Some(&*result.handler));
    assert_eq!(arg(failed, "cause"), Some(STOPPED));
}

/// Why (C-1125, C-0677): a caller told "stopped" may send its command under a
/// new id, and what is recorded is recorded twice. It is told that the command is
/// recorded, what the projector that has heard made of it, and that the other
/// had not when the application stopped; at the stop's end and not when that
/// projector's thread comes back, which without a limit nothing bounds.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_whose_command_is_recorded_is_told_so_by_a_stop() {
    for limit in [Some(seconds(30)), None] {
        for again in [false, true] {
            let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
            let registry = viewed(&[("audit", &open()), ("view", &gate)]);
            let app = over(Arc::new(MemoryStore::new()), registry, &clock).logic_within(limit);
            let app = Arc::new(app.start().await.expect("the app starts"));
            if again {
                applied(app.handle(order(1), &sampled(1)).await);
            }
            let mut call = Box::pin(waiting(&app, 1, &["view", "audit"]));
            if again {
                // The store in memory answers at once, and no logic is asked: one
                // turn has the call find its command recorded, and wait.
                assert!(goes_on(&mut call).await);
            }
            let call = tokio::spawn(call);
            gate.came(1);
            // Answered once that projector's turn with the event is over.
            accepted(told(waits(&app, 1, &["audit"])).await);
            let mut stop = Box::pin(app.shutdown(seconds(10)));
            assert!(goes_on(&mut stop).await);
            clock.advance(seconds(10));
            assert!(goes_on(&mut stop).await || limit.is_some());
            let (delivery, recorded, results) = accepted(told(call).await);
            let as_sent = match again {
                true => DeliveryOutcome::Duplicate,
                false => DeliveryOutcome::Applied,
            };
            assert_eq!((delivery, recorded), (as_sent, 1));
            let [view, audit] = &results[..] else {
                panic!("one of each: {results:?}");
            };
            unheard(view);
            assert_eq!(audit.handler, "audit");
            let heard = Outcome::Answered(HandlerAnswer::default());
            if !again {
                assert_eq!(audit.outcome, Some(heard));
            }
            gate.let_go(usize::MAX);
            stop.await;
            assert_eq!(events(&app, &cover("order", 1)).await, 1);
        }
    }
}

/// Wait until `handler` is past the first event of `order`'s stream.
async fn until_handled(store: &MemoryStore, handler: &str) {
    let from = cover("order", 1);
    let stream = StreamRef::try_from(&from).unwrap();
    let handled = async {
        while store.position(PositionKey { handler, stream }).await != Ok(1) {
            tokio::task::yield_now().await;
        }
    };
    let handled = tokio::time::timeout(SAFETY_NET, handled).await;
    handled.expect("it handles the event");
}

/// Why (C-1125): the store took the write and its answer was lost. The command
/// may be recorded, so its caller is told what the store said, not that nothing
/// ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_whose_command_may_be_recorded_is_not_told_that_the_application_stopped() {
    let clock = ManualClock::new();
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let app = over(Arc::clone(&store), gated(&[("order", &open())]), &clock);
    let app = app.on_retryable(OnRetryable::default()).start().await;
    let app = Arc::new(app.expect("the app starts"));
    store.fail([Fault::LandsThenFails]);
    let when = sampled(1);
    let mut call = Box::pin(app.handle(order(1), &when));
    // It waits out the backoff before it looks whether the write landed.
    while store.attempts() == 0 {
        assert!(goes_on(&mut call).await);
        tokio::task::yield_now().await;
    }
    app.shutdown(Duration::ZERO).await;
    let told = match call.await {
        Err(Failure::Kernel(KernelError::Store(told))) => told,
        other => panic!("{:?}", other.map(drop)),
    };
    assert!(matches!(told, StoreError::Unavailable { .. }), "{told:?}");
    assert_eq!(events(&app, &cover("order", 1)).await, 1);
}

/// A coordinator elsewhere that takes what it is sent, and never answers.
struct Silent;

macro_rules! silent {
    ($($call:ident($request:ty) -> $answer:ty),+ $(,)?) => {
        $(fn $call<'a>(
            &'a self,
            _: &'a $request,
            _: Deadline,
        ) -> BoxFuture<'a, Result<$answer, CodedError>> {
            Box::pin(std::future::pending())
        })+
    };
}

impl wire::CommandHandlerCoordinatorService for Silent {
    silent! {
        handle(CommandBook) -> wire::CommandResult,
        record(ReferenceBook) -> wire::Accepted,
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
    }
}

impl wire::StreamAdminService for Silent {
    silent! {
        end_stream(wire::EndStreamRequest) -> wire::EndStreamResponse,
        delete_stream(DeleteStreamRequest) -> wire::DeleteStreamResponse,
    }
}

/// Why (C-1125): the command is with another process, which may have recorded
/// it. Its caller is told that this one has not answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_whose_command_is_elsewhere_is_told_that_it_was_not_answered() {
    let clock = ManualClock::new();
    let mut registry = Registry::new();
    registry.remote("order", Silent, Silent).unwrap();
    let app = over(Arc::new(MemoryStore::new()), registry, &clock).start();
    let app = app.await.expect("the app starts");
    let when = sampled(1);
    let mut call = Box::pin(app.handle(order(1), &when));
    assert!(goes_on(&mut call).await);
    app.shutdown(Duration::ZERO).await;
    let told = match call.await {
        Err(Failure::Kernel(KernelError::Router(told))) => told,
        other => panic!("{:?}", other.map(drop)),
    };
    assert_eq!(told.key, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    assert_eq!(
        (&*told.args["aggregate"], &*told.args["cause"]),
        ("order", STOPPED)
    );
}

/// A broker that never answers.
struct Away;

impl Publishes for Away {
    fn publish_committed<'a>(
        &'a self,
        _: &'a Cover,
        _: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        Box::pin(std::future::pending())
    }
}

/// Why (C-1125): between the write and its answer the event goes to the host's
/// broker, which may be away. The caller is not held by it past the stop, nor
/// told that nothing ran.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_a_publish_and_the_caller_is_told_that_its_command_is_recorded() {
    let clock = ManualClock::new();
    let retry = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let app = over(
        Arc::new(MemoryStore::new()),
        gated(&[("order", &open())]),
        &clock,
    );
    let app = app.publish_to(Arc::new(Away)).on_retryable(retry).start();
    let app = Arc::new(app.await.expect("the app starts"));
    let when = sampled(1);
    let mut call = Box::pin(app.handle(order(1), &when));
    while events(&app, &cover("order", 1)).await == 0 {
        assert!(goes_on(&mut call).await);
    }
    app.shutdown(Duration::ZERO).await;
    let told = tokio::time::timeout(SAFETY_NET, call).await;
    applied(told.expect("it is answered"));
}

/// A broker that takes nothing until the test lets it.
struct Held {
    open: Semaphore,
    taken: Mutex<Vec<u64>>,
}

impl Publishes for Held {
    fn publish_committed<'a>(
        &'a self,
        _: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        Box::pin(async {
            self.open.acquire().await.expect("open").forget();
            let sequences = pages.iter().map(|page| page.plain_sequence());
            self.taken.lock().unwrap().extend(sequences);
            Ok(())
        })
    }
}

/// Why: what is recorded is published whoever waits for it, and a broker that is
/// slow with an event whose caller left has no other caller turned away. A stop
/// serves it as any call under way.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_caller_that_left_recorded_is_published_and_takes_nobodys_place() {
    let clock = ManualClock::new();
    let broker = Arc::new(Held {
        open: Semaphore::new(0),
        taken: Mutex::default(),
    });
    let registry = gated(&[("order", &open())]);
    let app = over(Arc::new(MemoryStore::new()), registry, &clock);
    let app = app
        .publish_to(broker.clone())
        .calls_at_once(NonZeroUsize::MIN);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let when = sampled(1);
    let mut left = Box::pin(app.handle(order(1), &when));
    while events(&app, &cover("order", 1)).await == 0 {
        assert!(goes_on(&mut left).await);
    }
    drop(left);
    let second = sent(&app, book("order", 2, 2, MEET));
    while events(&app, &cover("order", 2)).await == 0 {
        assert!(!second.is_finished(), "it is not turned away");
        tokio::task::yield_now().await;
    }
    let mut stop = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut stop).await);
    broker.open.add_permits(2);
    applied(told(second).await);
    stop.await;
    assert_eq!(*broker.taken.lock().unwrap(), [0, 0], "both");
    assert_eq!(clock.elapsed(), Duration::ZERO);
}

/// Why: a page that its reader closed waits for nothing any more. Its place at
/// the door is another caller's, whom a projector that hangs would else have
/// turned away. The projector works on.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_that_left_keeps_no_place_while_only_the_waiting_is_left() {
    let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
    let app = over(
        Arc::new(MemoryStore::new()),
        viewed(&[("view", &gate)]),
        &clock,
    );
    let app = app.calls_at_once(NonZeroUsize::MIN).start().await;
    let app = Arc::new(app.expect("the app starts"));
    let call = waits(&app, 1, &["view"]);
    gate.came(1);
    call.abort();
    assert!(call.await.expect_err("dropped").is_cancelled());
    applied(app.handle(book("order", 2, 2, MEET), &sampled(1)).await);
    gate.let_go(usize::MAX);
    until_handled(app.store(), "view").await;
}

/// Why: `timeout(d, app.shutdown(..))`, and then a second try, is how a host
/// stops. The first left a projector's write in hand; a second that ended before
/// it would have the host close the store under it. Two at once end together.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_given_up_half_way_is_finished_by_the_next() {
    let (clock, writing) = (ManualClock::new(), Arc::<Gate>::default());
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let gate = Arc::<Gate>::default();
    let app = over(Arc::clone(&store), viewed(&[("view", &gate)]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    applied(app.handle(order(1), &sampled(1)).await);
    gate.came(1);
    let held = Arc::clone(&writing);
    store.before(At::Write, move |_| held.pass());
    gate.let_go(usize::MAX);
    writing.came(1);
    let mut first = Box::pin(app.shutdown(Duration::ZERO));
    assert!(goes_on(&mut first).await);
    drop(first);
    let mut second = Box::pin(app.shutdown(Duration::ZERO));
    let mut third = Box::pin(app.shutdown(Duration::ZERO));
    for _ in 0..100 {
        assert!(goes_on(&mut second).await, "the write is in hand");
        assert!(goes_on(&mut third).await, "the write is in hand");
        tokio::task::yield_now().await;
    }
    writing.let_go(usize::MAX);
    tokio::join!(second, third);
    let from = cover("order", 1);
    let stream = StreamRef::try_from(&from).unwrap();
    let key = PositionKey {
        handler: "view",
        stream,
    };
    assert_eq!(store.position(key).await, Ok(1), "it landed before the end");
}

/// A set whose store opens when the test lets it.
#[derive(Clone, Default)]
struct Opens(Arc<Opened>);

#[derive(Default)]
struct Opened {
    may_open: Notify,
    asked: Mutex<usize>,
    store: Mutex<Option<std::sync::Weak<MemoryStore>>>,
}

impl Stores for Opens {
    type Key = ();
    type Store = Arc<MemoryStore>;

    async fn store(&self, _: &()) -> Result<Arc<MemoryStore>, StoreError> {
        *self.0.asked.lock().unwrap() += 1;
        self.0.may_open.notified().await;
        let store = Arc::default();
        *self.0.store.lock().unwrap() = Some(Arc::downgrade(&store));
        Ok(store)
    }

    fn named(&self, _: &()) -> String {
        "slow".to_string()
    }

    fn at_start(&self) -> Vec<()> {
        Vec::new()
    }
}

/// Why (C-2112): a store on a disk that hangs opens in minutes, or never. The
/// platform kills what does not stop in time, and the caller, for whom nothing
/// ran, is told to send the same again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_waits_for_no_store_that_is_being_opened() {
    let (clock, stores) = (ManualClock::new(), Opens::default());
    let app = over(stores.clone(), gated(&[("order", &open())]), &clock);
    let app = Arc::new(app.start().await.expect("the app starts"));
    // One is opening it; the other waits for the first.
    let when = sampled(1);
    let mut first = Box::pin(app.handle(order(1), &when));
    assert!(goes_on(&mut first).await);
    let second = sent(&app, order(2));
    let mut stop = Box::pin(app.shutdown(seconds(10)));
    assert!(goes_on(&mut stop).await);
    clock.advance(seconds(10));
    // The first caller's own task has not come round yet.
    let stopped = tokio::time::timeout(SAFETY_NET, stop).await;
    stopped.expect("it ends on time");
    assert_eq!(turned_away(told(second).await), turned(STOPPED, "order"));
    stores.0.may_open.notify_one();
    assert_eq!(turned_away(first.await), turned(STOPPED, "order"));
    assert_eq!(*stores.0.asked.lock().unwrap(), 1);
    let late = stores.0.store.lock().unwrap().take();
    assert!(late.is_none_or(|store| store.upgrade().is_none()), "let go");
}

/// A projector that says it is asked, and waits for ever on something whose
/// destructor panics.
struct Bomb(Arc<Notify>);

struct Panics;

impl Drop for Panics {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            panic!("a destructor that panics");
        }
    }
}

impl Named for Bomb {
    fn name(&self) -> &str {
        "view"
    }
}

impl ProjectorService for Bomb {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        self.0.notify_one();
        Box::pin(async {
            let _panics = Panics;
            std::future::pending().await
        })
    }
}

/// Why: given up at its limit, such a call would take the handler's task with
/// it: no letter, and nothing more handed. It is a crash of that call, tried
/// again as any, and then its event's letter. On one thread: the test goes on
/// only where the call waits, and is not being polled.
#[tokio::test]
async fn a_call_whose_destructor_panics_as_it_is_given_up_has_crashed() {
    let clock = ManualClock::new();
    let store = Arc::new(MemoryStore::new());
    let mut registry = gated(&[("order", &open())]);
    let asked = Arc::<Notify>::default();
    let bomb = Bomb(Arc::clone(&asked));
    registry.handler_projector(&["order"], bomb).unwrap();
    let retry = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let app = over(Arc::clone(&store), registry, &clock).on_retryable(retry);
    let app = Arc::new(app.start().await.expect("the app starts"));
    applied(app.handle(order(1), &sampled(1)).await);
    let waits = tokio::time::timeout(SAFETY_NET, asked.notified()).await;
    waits.expect("it is asked");
    clock.advance_ending(seconds(30));
    let quiet = tokio::time::timeout(SAFETY_NET, app.quiet()).await;
    quiet.expect("the event is given up");
    let letters = store.letters(None, None, None, 10).await.unwrap();
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    let why = format!("{:?}", letter.latest);
    assert!(why.contains("ANGZARR_REASON_HANDLER_PANICKED"), "{why}");
}

/// A broker that says it is asked, and never answers.
struct Asked(Arc<Notify>);

impl Publishes for Asked {
    fn publish_committed<'a>(
        &'a self,
        _: &'a Cover,
        _: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        self.0.notify_one();
        Box::pin(std::future::pending())
    }
}

/// Why (C-1125): a projector that angzarr suspended needs an operator, and one
/// that a stop cut needs the call sent again. A call that comes to its wait only
/// once the handlers have ended is told which it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_projector_that_a_stop_cut_says_so_to_a_call_that_was_in_its_write() {
    let (clock, writing) = (ManualClock::new(), Arc::<Gate>::default());
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    let living = Living::default();
    let app = over(Arc::clone(&store), viewed(&[("view", &open())]), &clock);
    let app = app.spawn_on(Arc::new(living.clone())).start().await;
    let app = Arc::new(app.expect("the app starts"));
    let held = Arc::clone(&writing);
    store.before(At::Write, move |_| held.pass());
    let call = waits(&app, 1, &["view"]);
    writing.came(1);
    let mut stop = Box::pin(app.shutdown(Duration::ZERO));
    while living.0.load(Ordering::SeqCst) > 0 {
        assert!(goes_on(&mut stop).await);
        tokio::task::yield_now().await;
    }
    assert!(goes_on(&mut stop).await, "the handlers have ended");
    writing.let_go(usize::MAX);
    let (_, recorded, results) = accepted(told(call).await);
    assert_eq!(recorded, 1);
    unheard(&results[0]);
    stop.await;
}

/// Why: as above, of a call that was in its publish.
#[tokio::test(flavor = "multi_thread")]
async fn a_projector_that_a_stop_cut_says_so_to_a_call_that_was_in_its_publish() {
    let clock = ManualClock::new();
    let (gate, asked) = (Arc::<Gate>::default(), Arc::<Notify>::default());
    let retry = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let registry = viewed(&[("view", &gate)]);
    let app = over(Arc::new(MemoryStore::new()), registry, &clock)
        .publish_to(Arc::new(Asked(Arc::clone(&asked))))
        .on_retryable(retry);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let mut call = Box::pin(waiting(&app, 1, &["view"]));
    let publishes = async {
        while tokio::time::timeout(Duration::ZERO, asked.notified())
            .await
            .is_err()
        {
            assert!(goes_on(&mut call).await);
        }
    };
    let publishes = tokio::time::timeout(SAFETY_NET, publishes).await;
    publishes.expect("it publishes");
    app.shutdown(Duration::ZERO).await;
    let answered = tokio::time::timeout(SAFETY_NET, call).await;
    let (_, recorded, results) = accepted(answered.expect("it is answered"));
    assert_eq!(recorded, 1);
    unheard(&results[0]);
    gate.let_go(usize::MAX);
}

/// Logic that says it is asked, and waits for ever on something whose destructor
/// panics.
impl cpb::CommandHandlerService for Bomb {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        self.0.notify_one();
        Box::pin(async {
            let _panics = Panics;
            std::future::pending().await
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        unreachable!("no fact is sent")
    }
}

/// Why: a call that is given up drops what its logic holds, with a limit or
/// without one. A panic of that which came out of the call would end the task of
/// a caller who was to be told "stopped", or who had only left.
#[tokio::test]
async fn a_destructor_that_panics_reaches_no_caller_whatever_the_limit() {
    for limit in [Some(seconds(30)), None] {
        for leaves in [false, true] {
            let (clock, asked) = (ManualClock::new(), Arc::<Notify>::default());
            let mut registry = Registry::new();
            let logic = Bomb(Arc::clone(&asked));
            (registry.command_handler("order", logic, descriptor("order"))).unwrap();
            let app = over(Arc::new(MemoryStore::new()), registry, &clock).logic_within(limit);
            let app = app.start().await.expect("the app starts");
            let when = sampled(1);
            let mut call = Box::pin(app.handle(order(1), &when));
            let decides = async {
                tokio::select! {
                    biased;
                    () = asked.notified() => {}
                    _ = &mut call => panic!("answered"),
                }
            };
            let decides = tokio::time::timeout(SAFETY_NET, decides).await;
            decides.expect("it is asked");
            if leaves {
                drop(call);
                app.shutdown(Duration::ZERO).await;
                continue;
            }
            app.shutdown(Duration::ZERO).await;
            assert_eq!(turned_away(call.await), turned(STOPPED, "order"));
        }
    }
}

/// A set that keeps what it opens, as one of a store per tenant does, and says
/// what it does in order. The store "late" is opened at its gate; with `lingers`,
/// it is open before the set answers.
struct Keeps {
    late: Arc<Gate>,
    lingers: bool,
    closing: Arc<Gate>,
    did: Mutex<Vec<&'static str>>,
    store: Arc<FaultyStore<MemoryStore>>,
}

impl Keeps {
    /// With a close that waits for `closing`.
    fn new(lingers: bool, closing: &Arc<Gate>) -> Arc<Keeps> {
        Arc::new(Keeps {
            late: Arc::default(),
            lingers,
            closing: Arc::clone(closing),
            did: Mutex::default(),
            store: Arc::new(FaultyStore::new(MemoryStore::new())),
        })
    }

    fn does(&self, what: &'static str) {
        self.did.lock().unwrap().push(what);
    }

    fn did(&self) -> Vec<&'static str> {
        self.did.lock().unwrap().clone()
    }
}

struct Tenants(Arc<Keeps>);

impl Stores for Tenants {
    type Key = &'static str;
    type Store = Arc<FaultyStore<MemoryStore>>;

    async fn store(&self, key: &&'static str) -> Result<Self::Store, StoreError> {
        if *key == "late" {
            self.0.late.pass();
            self.0.does("opened");
            if self.0.lingers {
                std::future::pending::<()>().await;
            }
        }
        Ok(Arc::clone(&self.0.store))
    }

    fn named(&self, key: &&'static str) -> String {
        key.to_string()
    }

    fn at_start(&self) -> Vec<&'static str> {
        Vec::new()
    }

    async fn close_opened(&self) -> Result<(), StoreError> {
        self.0.does("closes");
        self.0.closing.pass();
        self.0.does("closed");
        Ok(())
    }
}

/// `order`'s command 1, sent on a task of its own to the store of `key`.
fn sent_in(
    app: &Arc<App<Tenants>>,
    key: &'static str,
) -> tokio::task::JoinHandle<super::door_tests::Answered> {
    let app = Arc::clone(app);
    tokio::spawn(async move { app.handle_in(&key, order(1), &sampled(1)).await })
}

/// Why: a stop waits for no store that is being opened, and a set may have one
/// open that it never came to hand over. Closed by nobody it would keep its file
/// from whoever comes after, with nothing to say so.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_opens_after_the_set_is_closed_is_closed_too() {
    for lingers in [false, true] {
        let clock = ManualClock::new();
        let keeps = Keeps::new(lingers, &open());
        let app = over(
            Tenants(Arc::clone(&keeps)),
            gated(&[("order", &open())]),
            &clock,
        );
        let app = Arc::new(app.start().await.expect("the app starts"));
        let call = sent_in(&app, "late");
        keeps.late.came(1);
        app.shutdown(Duration::ZERO).await;
        assert_eq!(keeps.did(), ["closes", "closed"]);
        keeps.late.let_go(1);
        assert_eq!(turned_away(told(call).await), turned(STOPPED, "order"));
        let did = ["closes", "closed", "opened", "closes", "closed"];
        assert_eq!(keeps.did(), did, "lingers: {lingers}");
    }
}

/// Why: the set closes every store at once. Closed for one that opened late
/// while a write of another is in hand, it would close the store under that; and
/// the stop closes it all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_opens_late_closes_no_other_before_the_stop_does() {
    let (clock, writing) = (ManualClock::new(), Arc::<Gate>::default());
    let keeps = Keeps::new(false, &open());
    let held = Arc::clone(&writing);
    (keeps.store).before(At::Write, move |_| held.pass());
    let app = over(
        Tenants(Arc::clone(&keeps)),
        gated(&[("order", &open())]),
        &clock,
    );
    let app = Arc::new(app.start().await.expect("the app starts"));
    let writes = sent_in(&app, "other");
    writing.came(1);
    let late = sent_in(&app, "late");
    keeps.late.came(1);
    let mut stop = Box::pin(app.shutdown(Duration::ZERO));
    assert!(goes_on(&mut stop).await);
    keeps.late.let_go(1);
    assert_eq!(turned_away(told(late).await), turned(STOPPED, "order"));
    assert_eq!(keeps.did(), ["opened"], "a write is in hand");
    writing.let_go(1);
    stop.await;
    applied(told(writes).await);
    assert_eq!(keeps.did(), ["opened", "closes", "closed"]);
}

/// Why (C-0808, C-1531): the projector has answered the caller's event, and is at
/// a later one of the stream, which may take as long as it likes. The caller did
/// not ask for that.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_waits_for_no_event_that_came_after_its_own() {
    for asks_first in [false, true] {
        let (clock, gate) = (ManualClock::new(), Arc::<Gate>::default());
        let broker = Arc::new(Held {
            open: Semaphore::new(0),
            taken: Mutex::default(),
        });
        let registry = viewed(&[("view", &gate)]);
        let app = over(Arc::new(MemoryStore::new()), registry, &clock)
            .publish_to(broker.clone())
            .logic_within(None);
        let app = Arc::new(app.start().await.expect("the app starts"));
        let mut call = Box::pin(waiting(&app, 1, &["view"]));
        // In one turn it is recorded, and at the broker.
        assert!(goes_on(&mut call).await);
        gate.came(1);
        let later = sent(&app, order(2));
        while events(&app, &cover("order", 1)).await < 2 {
            tokio::task::yield_now().await;
        }
        if asks_first {
            broker.open.add_permits(2);
            // Until it is done with the broker, and at its wait.
            while broker.taken.lock().unwrap().is_empty() {
                assert!(goes_on(&mut call).await);
            }
            assert!(goes_on(&mut call).await);
        }
        gate.let_go(1);
        gate.came(2);
        broker.open.add_permits(2);
        // The projector's gate opens by itself at the net's end.
        let answered = tokio::time::timeout(SAFETY_NET / 2, call).await;
        let (_, _, results) = accepted(answered.expect("it does not wait"));
        let heard = Outcome::Answered(HandlerAnswer::default());
        assert_eq!(results[0].outcome, Some(heard), "asks first: {asks_first}");
        applied(told(later).await);
        gate.let_go(usize::MAX);
    }
}
