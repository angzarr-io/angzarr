//! [`Attended`]: a kernel whose event handlers run in the caller's own task.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::{Positions, StreamKey};
use angzarr_bus::{Outcome, Report};
use angzarr_ports::buffer::Buffer;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::trace::{self, TraceContext};
use angzarr_ports::{
    Backoff, BoxFuture, CommitNotify, DeadLetterStore, Delete, Follower, ListStreams, Mark,
    Processed, SignedDuration, Spawn, Time, Touched,
};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{DeleteStreamResponse, StreamCatchUp};

use crate::angzarr_router::error::CodedError;
use crate::angzarr_router::Deadline;
use crate::event_handlers::Hears;
use crate::v1::{CommandBook, Cover, DeleteStreamRequest, ReferenceBook};
use crate::{
    Aggregate, Answer, CatchUpError, EventHandlers, Failure, Handled, HandledSync, Kernel, OnTasks,
    Store, StoreError, StreamRef, Telling, Timestamp,
};

/// A kernel and its event handlers, as an application's App runs them, but on
/// no runtime: each call made here starts them over the call's store, and
/// returns once they have handled all it led to, or given it up, or are held,
/// and have stopped. So a test reads what they made of a call as soon as it has
/// its answer. The calls are those of one program that goes on: what waits for a
/// handler since before a call it is handed by its stream's next event, and by a
/// restart, [`Attended::started`].
///
/// An event's own tries are waited out on the kernel's time. A stream whose
/// event was given up, or that is held, has no other turn in the call: its next
/// event, or [`Attended::told_of`], goes on with it. Every other method is the
/// kernel's.
pub struct Attended {
    kernel: Kernel,
    told: Telling,
}

/// The delay before the next attempt on a held stream, which never passes
/// ([`Held`]).
const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_secs(60),
    multiplier: 1.0,
    max: SignedDuration::from_secs(60),
    jitter: 0.0,
};

/// The time a held stream waits on: its clock and its draw are the kernel's,
/// and no sleep of it ends, so that a call sees one attempt however fast the
/// kernel's time passes.
struct Held(Arc<dyn Time>);

impl Time for Held {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn now(&self) -> Timestamp {
        self.0.now()
    }

    fn steady(&self) -> Duration {
        self.0.steady()
    }

    fn draw(&self) -> f64 {
        self.0.draw()
    }
}

impl Attended {
    /// `kernel`, its registry's event handlers run beside each call.
    pub fn new(kernel: Kernel) -> Attended {
        Attended {
            kernel,
            told: Arc::new(|_| {}),
        }
    }

    /// `told` is told what the handlers report ([`OnTasks::told`]).
    pub fn told(self, told: Telling) -> Attended {
        Attended { told, ..self }
    }

    /// The kernel.
    pub fn kernel(&self) -> &Kernel {
        &self.kernel
    }

    /// `call`, which commits to `store`, with the event handlers running
    /// beside it, and all that what it commits leads to.
    pub async fn during<S, T>(&self, store: &S, call: impl Future<Output = T>) -> T
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        // Boxed: a call's whole chain is one future.
        let call = Box::pin(call);
        self.running(store, GoesOn::on, async |handlers| {
            let mut commits = store.follow();
            let answered = call.await;
            handlers.settled(&mut commits).await;
            answered
        })
        .await
    }

    /// The handlers told of each of `streams` up to its head, as each commit to
    /// it tells them, and all that leads to.
    ///
    /// # Errors
    ///
    /// A stream's head cannot be read.
    pub async fn told_of<S>(&self, store: &S, streams: &[Cover]) -> Result<(), StoreError>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        self.running(store, GoesOn::on, async |handlers| {
            let mut commits = store.follow();
            for stream in streams {
                let head = store.head(StreamRef::try_from(stream)?).await?;
                handlers.told(stream, head.next_sequence, None).await;
            }
            handlers.settled(&mut commits).await;
            Ok(())
        })
        .await
    }

    /// The program started again over `store`: each handler handed what waits there for
    /// it, and all that leads to.
    pub async fn started<S>(&self, store: &S)
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        self.running(
            store,
            |kept| kept,
            async |handlers| {
                let mut commits = store.follow();
                handlers.settled(&mut commits).await;
            },
        )
        .await;
    }

    /// `run` with the event handlers started over `store`, each at what `positions`
    /// makes of its own, and stopped after.
    async fn running<S, T>(
        &self,
        store: &S,
        positions: fn(Arc<dyn Positions>) -> Arc<dyn Positions>,
        run: impl AsyncFnOnce(&Handlers) -> T,
    ) -> T
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let tasks = Tasks::default();
        let conditions = RuntimeConditions::starting();
        let holds = Arc::new(Holds::default());
        let on = OnTasks {
            spawn: &tasks,
            retry: RETRY,
            conditions: &conditions,
            told: Holds::heard(&holds, Arc::clone(&self.told)),
        };
        let time = Arc::new(Held(Arc::clone(self.kernel.settings().time())));
        // Told of each commit by whoever waits for it ([`Handlers::told`]), and
        // by nothing beside it: a turn that nobody waits for, a later event's
        // on a stream given up, would be cut off by the end of the call or not
        // by how often the call yields.
        let store = Arc::new(store.clone());
        let running = {
            let hears = Hears {
                woken: false,
                positions,
            };
            EventHandlers::told_by(&self.kernel, &store, (&on, time), &hears)
        };
        let handlers = Handlers { running, holds };
        let ran = tasks.beside(run(&handlers)).await;
        tasks
            .beside(handlers.running.shutdown(Duration::ZERO))
            .await;
        ran
    }

    /// [`Kernel::handle`], and what it leads to.
    pub async fn handle<D: Aggregate, S>(
        &self,
        store: &S,
        book: CommandBook,
        now: Timestamp,
    ) -> Result<Answer, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle::<D, S>(store, book, now);
        self.during(store, call).await
    }

    /// [`Kernel::record`], and what it leads to.
    pub async fn record<D: Aggregate, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        now: Timestamp,
    ) -> Result<Handled, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record::<D, S>(store, book, now);
        self.during(store, call).await
    }

    /// [`Kernel::handle_any`], and what it leads to.
    pub async fn handle_any<S>(
        &self,
        store: &S,
        book: CommandBook,
        now: Timestamp,
    ) -> Result<Answer, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle_any(store, book, now);
        self.during(store, call).await
    }

    /// [`Kernel::record_any`], and what it leads to.
    pub async fn record_any<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        now: Timestamp,
    ) -> Result<Handled, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record_any(store, book, now);
        self.during(store, call).await
    }

    /// [`Kernel::handle_sync`], and what it leads to.
    pub async fn handle_sync<S>(
        &self,
        store: &S,
        book: CommandBook,
        handlers: &[String],
        now: Timestamp,
    ) -> Result<Answer<HandledSync>, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle_sync(store, book, handlers, now);
        self.during(store, call).await
    }

    /// [`Kernel::record_sync`], and what it leads to.
    pub async fn record_sync<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        handlers: &[String],
        now: Timestamp,
    ) -> Result<HandledSync, Failure<Infallible>>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record_sync(store, book, handlers, now);
        self.during(store, call).await
    }

    /// [`Kernel::delete_stream`], and what it leads to.
    pub async fn delete_stream<S>(
        &self,
        store: &S,
        request: &DeleteStreamRequest,
    ) -> Result<DeleteStreamResponse, CodedError>
    where
        S: Store + Delete + DeadLetterStore + Buffer + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.delete_stream(store, request);
        self.during(store, call).await
    }

    /// [`Kernel::catch_up`] to its end, and what it leads to.
    pub async fn catch_up<S: Managed>(
        &self,
        store: &S,
        component: &str,
        scope: Scope,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError> {
        let call = super::to_end(self.kernel.catch_up(store, component, scope));
        self.during(store, call).await
    }
}

/// A handler's positions in a program that goes on: nothing is taken up again.
struct GoesOn(Arc<dyn Positions>);

impl GoesOn {
    fn on(kept: Arc<dyn Positions>) -> Arc<dyn Positions> {
        Arc::new(GoesOn(kept))
    }
}

impl Positions for GoesOn {
    fn position<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<u64, StoreError>> {
        self.0.position(stream)
    }

    fn open<'a>(
        &'a self,
        _after: Option<&'a StreamKey>,
        _limit: usize,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, StoreError>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    fn save<'a>(&'a self, marks: &'a [Mark<'a>]) -> BoxFuture<'a, Result<(), StoreError>> {
        self.0.save(marks)
    }
}

/// A store an operator's calls are made over.
pub trait Managed:
    Store + Delete + DeadLetterStore + Buffer + ListStreams + Processed + CommitNotify + Clone + 'static
{
}

impl<S> Managed for S where
    S: Store
        + Delete
        + DeadLetterStore
        + Buffer
        + ListStreams
        + Processed
        + CommitNotify
        + Clone
        + 'static
{
}

impl std::ops::Deref for Attended {
    type Target = Kernel;

    fn deref(&self) -> &Kernel {
        &self.kernel
    }
}

/// The streams held in one run, or whose event was given up, by handler: none
/// has another turn in it.
#[derive(Default)]
struct Holds(Mutex<Holding>);

#[derive(Default)]
struct Holding {
    held: Vec<(String, Cover)>,
    /// The handlers with a stream that is held, not given up: each owes it something
    /// for as long as the run lasts.
    owing: BTreeSet<String>,
    /// Who waits for the next.
    waiting: Option<Waker>,
}

/// Whether a handler stays at an event that it failed on so.
fn stays(outcome: Outcome) -> bool {
    match outcome {
        Outcome::Held { .. } | Outcome::DeadLettered { behind: false } => true,
        Outcome::Tried | Outcome::DeadLettered { behind: true } => false,
    }
}

impl Holds {
    /// `told`, `holds` hearing of every hold and every dead letter first.
    fn heard(holds: &Arc<Holds>, told: Telling) -> Telling {
        let holds = Arc::clone(holds);
        Arc::new(move |report| {
            match report {
                Report::Failed(failed) if stays(failed.outcome) => {
                    let given_up = matches!(failed.outcome, Outcome::DeadLettered { .. });
                    holds.add(&failed.subscription, &failed.stream, given_up);
                }
                Report::Failed(_)
                | Report::Suspended { .. }
                | Report::Disconnected { .. }
                | Report::Released { .. } => {}
            }
            told(report);
        })
    }

    fn add(&self, handler: &str, stream: &Cover, given_up: bool) {
        let mut holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !given_up {
            holds.owing.insert(handler.to_string());
        }
        holds.held.push((handler.to_string(), stream.clone()));
        if let Some(waiting) = holds.waiting.take() {
            waiting.wake();
        }
    }

    /// Whether `stream` is one of `handler`'s.
    fn has(&self, handler: &str, stream: &Cover) -> bool {
        let holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        (holds.held.iter()).any(|(by, on)| by == handler && on == stream)
    }

    /// Whether `handler` has a stream that is held.
    fn owes(&self, handler: &str) -> bool {
        let holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        holds.owing.contains(handler)
    }

    /// Resolves once `holds` does, asked again at every hold.
    async fn once(&self, holds: impl Fn(&Holds) -> bool) {
        std::future::poll_fn(|cx| {
            if holds(self) {
                return Poll::Ready(());
            }
            let mut holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            holds.waiting = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

/// The event handlers of one run.
struct Handlers {
    running: EventHandlers,
    holds: Arc<Holds>,
}

impl Handlers {
    /// Every handler told of what `commits` has to tell, and waited for, until
    /// there is no more: each stream is handled to its end, held or given up.
    async fn settled(&self, commits: &mut Follower) {
        loop {
            self.quiet().await;
            let Some(touched) = at_once(commits.next()) else {
                return;
            };
            for Touched {
                stream,
                head,
                causes,
                ..
            } in touched
            {
                let trace = causes.of(head.saturating_sub(1)).cloned();
                self.told(&stream, head, trace).await;
            }
        }
    }

    /// Every handler waited for that nobody waits for: what follows a dead letter
    /// that was put back runs in turns of its own. One with a stream that is held is
    /// never done, and is not waited for.
    async fn quiet(&self) {
        for (name, runs) in &self.running.running {
            let held = self.holds.once(|holds| holds.owes(name));
            either(runs.quiet(), held).await;
        }
    }

    /// Every handler told that `stream` has events up to `head`, which `trace` brought,
    /// one after another, and waited for.
    async fn told(&self, stream: &Cover, head: u64, trace: Option<Arc<TraceContext>>) {
        let Ok(key) = StreamKey::try_from(stream) else {
            return;
        };
        for (name, runs) in &self.running.running {
            if self.holds.has(name, stream) {
                continue;
            }
            let call = || runs.call(&key, head, Deadline::NONE);
            let Some(turned) = trace::within(trace.clone(), call) else {
                continue;
            };
            let held = self.holds.once(|holds| holds.has(name, stream));
            either(turned, held).await;
        }
    }
}

/// `done` waited for, or `held`, whichever is first.
async fn either<T>(done: BoxFuture<'_, T>, held: impl Future<Output = ()>) {
    let (mut done, mut held) = (done, pin!(held));
    std::future::poll_fn(|cx| match done.as_mut().poll(cx) {
        Poll::Ready(_) => Poll::Ready(()),
        Poll::Pending => held.as_mut().poll(cx),
    })
    .await;
}

/// What `future` answers now, if it does.
fn at_once<T>(future: impl Future<Output = T>) -> Option<T> {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => Some(answer),
        Poll::Pending => None,
    }
}

/// The tasks the handlers run on: polled by whoever waits for them.
#[derive(Clone, Default)]
struct Tasks(Arc<Mutex<Vec<BoxFuture<'static, ()>>>>);

impl Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        (self.0.lock().unwrap_or_else(PoisonError::into_inner)).push(task);
    }
}

impl Tasks {
    /// `work`, the tasks polled beside it for as long as any goes on.
    async fn beside<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        std::future::poll_fn(|cx| {
            let stirred = Arc::new(Stirred {
                again: AtomicBool::new(true),
                caller: cx.waker().clone(),
            });
            let waker = Waker::from(Arc::clone(&stirred));
            let cx = &mut Context::from_waker(&waker);
            while stirred.again.swap(false, Ordering::Relaxed) {
                if let Poll::Ready(done) = work.as_mut().poll(cx) {
                    return Poll::Ready(done);
                }
                self.poll(cx);
            }
            Poll::Pending
        })
        .await
    }

    fn poll(&self, cx: &mut Context<'_>) {
        let taken = || std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        let mut running = taken();
        running.retain_mut(|task| Pin::new(task).poll(cx).is_pending());
        running.extend(taken());
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = running;
    }
}

/// Whether any task was woken since the last look; the caller's is, too.
struct Stirred {
    again: AtomicBool,
    caller: Waker,
}

impl Wake for Stirred {
    fn wake(self: Arc<Self>) {
        self.again.store(true, Ordering::Relaxed);
        self.caller.wake_by_ref();
    }
}

#[cfg(test)]
#[path = "attended.test.rs"]
mod tests;
