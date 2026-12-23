//! [`Attended`]: a kernel whose event handlers run in the caller's own task.

use std::convert::Infallible;
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::StreamKey;
use angzarr_bus::{Outcome, Report};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    Backoff, BoxFuture, CommitNotify, Follower, LetterId, ListStreams, Processed, Spawn, Time,
    Touched, UnixTime,
};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{
    DeleteDeadLetterResponse, ReplayDeadLetterResponse, StreamCatchUp,
};

use crate::v1::{CommandBook, Cover, ReferenceBook};
use crate::{
    Aggregate, Answer, CatchUpError, DeadLetterStore, DlqAdminError, EventHandlers, Failure,
    Handled, HandledSync, Kernel, Lifted, OnTasks, Outbox, Sampled, Store, StoreError, StreamRef,
    Telling,
};

/// A kernel and its event handlers, as an application's App runs them, but on
/// no runtime: each call made here starts them over the call's store, and
/// returns once they have handled all it led to, or are held, and have
/// stopped. So a test reads what they made of a call as soon as it has its
/// answer, and every call is also a restart.
///
/// A step's own retries are waited out on the kernel's time. A stream that is
/// held is not waited for: its next event, or [`Attended::take_up`], goes on
/// with it. Every other method is the kernel's.
pub struct Attended {
    kernel: Kernel,
    told: Telling,
}

/// The delay before the next attempt on a held stream, which never passes
/// ([`Held`]).
const RETRY: Backoff = Backoff {
    initial: Duration::from_secs(60),
    multiplier: 1.0,
    max: Duration::from_secs(60),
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

    fn now(&self) -> UnixTime {
        self.0.now()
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
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        // Boxed: a call's whole chain is one future.
        let call = Box::pin(call);
        self.running(store, async |handlers| {
            let mut commits = store.follow();
            let answered = call.await;
            handlers.settled(&mut commits).await;
            answered
        })
        .await
    }

    /// The handlers going on, as at a start, with the streams their waiting
    /// marks name, and with what they left owed in the outbox, and all that
    /// leads to.
    ///
    /// # Errors
    ///
    /// The marks cannot be read.
    pub async fn take_up<S>(&self, store: &S) -> Result<(), StoreError>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        self.running(store, async |handlers| {
            let mut commits = store.follow();
            handlers.running.send_owed().await;
            handlers.running.take_up().await?;
            for (name, _) in &handlers.running.running {
                for (stream, ..) in store.waiting(name).await? {
                    let head = store.head(StreamRef::try_from(&stream)?).await?;
                    handlers.told(&stream, head.next_sequence).await;
                }
            }
            handlers.settled(&mut commits).await;
            Ok(())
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
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        self.running(store, async |handlers| {
            let mut commits = store.follow();
            for stream in streams {
                let head = store.head(StreamRef::try_from(stream)?).await?;
                handlers.told(stream, head.next_sequence).await;
            }
            handlers.settled(&mut commits).await;
            Ok(())
        })
        .await
    }

    /// `run` with the event handlers started over `store`, and stopped after.
    async fn running<S, T>(&self, store: &S, run: impl AsyncFnOnce(&Handlers) -> T) -> T
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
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
        let running = EventHandlers::timed(&self.kernel, &Arc::new(store.clone()), (&on, time));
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
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle::<D, S>(store, book, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::record`], and what it leads to.
    pub async fn record<D: Aggregate, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record::<D, S>(store, book, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::handle_any`], and what it leads to.
    pub async fn handle_any<S>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle_any(store, book, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::record_any`], and what it leads to.
    pub async fn record_any<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record_any(store, book, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::handle_sync`], and what it leads to.
    pub async fn handle_sync<S>(
        &self,
        store: &S,
        book: CommandBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<Answer<HandledSync>, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.handle_sync(store, book, projectors, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::record_sync`], and what it leads to.
    pub async fn record_sync<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<HandledSync, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + Clone + 'static,
    {
        let call = self.kernel.record_sync(store, book, projectors, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::purge`], and what it leads to.
    pub async fn purge<S>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        S: Store + Outbox + CommitNotify + angzarr_ports::Purge + Clone + 'static,
    {
        let call = self.kernel.purge(store, stream, expected, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::catch_up`], and what it leads to.
    pub async fn catch_up<S: Managed>(
        &self,
        store: &S,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError> {
        let call = self.kernel.catch_up(store, component, scope, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::catch_up_from_start`], and what it leads to.
    pub async fn catch_up_from_start<S: Managed>(
        &self,
        store: &S,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError> {
        let call = self
            .kernel
            .catch_up_from_start(store, component, scope, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::delete_dead_letter`], and what it leads to.
    pub async fn delete_dead_letter<S: Managed + DeadLetterStore>(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<DeleteDeadLetterResponse, DlqAdminError> {
        let call = self.kernel.delete_dead_letter(store, id, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::replay_dead_letter`], and what it leads to.
    pub async fn replay_dead_letter<S: Managed + DeadLetterStore>(
        &self,
        store: &S,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<ReplayDeadLetterResponse, DlqAdminError> {
        let call = self.kernel.replay_dead_letter(store, id, sampled);
        self.during(store, call).await
    }

    /// [`Kernel::lift_at_restart`], and what it leads to.
    pub async fn lift_at_restart<S: Managed>(&self, store: &S, sampled: &Sampled) -> Vec<Lifted> {
        let call = self.kernel.lift_at_restart(store, sampled);
        self.during(store, call).await
    }
}

/// A store an operator's calls are made over.
pub trait Managed:
    Store + Outbox + ListStreams + Processed + CommitNotify + Clone + 'static
{
}

impl<S> Managed for S where
    S: Store + Outbox + ListStreams + Processed + CommitNotify + Clone + 'static
{
}

impl std::ops::Deref for Attended {
    type Target = Kernel;

    fn deref(&self) -> &Kernel {
        &self.kernel
    }
}

/// The streams held in one run, by handler: none has another turn in it.
#[derive(Default)]
struct Holds(Mutex<Holding>);

#[derive(Default)]
struct Holding {
    held: Vec<(String, Cover)>,
    /// Who waits for the next.
    waiting: Option<Waker>,
}

impl Holds {
    /// `told`, `holds` hearing of every hold first.
    fn heard(holds: &Arc<Holds>, told: Telling) -> Telling {
        let holds = Arc::clone(holds);
        Arc::new(move |report| {
            if let Report::Failed(failed) = report {
                if failed.outcome == Outcome::Held {
                    holds.add(&failed.subscription, &failed.stream);
                }
            }
            told(report);
        })
    }

    fn add(&self, handler: &str, stream: &Cover) {
        let mut holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        holds.held.push((handler.to_string(), stream.clone()));
        if let Some(waiting) = holds.waiting.take() {
            waiting.wake();
        }
    }

    /// Resolves once `handler` holds `stream`.
    async fn on(&self, handler: &str, stream: &Cover) {
        std::future::poll_fn(|cx| {
            let mut holds = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let held = holds
                .held
                .iter()
                .any(|(by, on)| by == handler && on == stream);
            if held {
                return Poll::Ready(());
            }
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
    /// there is no more: each stream is handled to its end, held or parked.
    async fn settled(&self, commits: &mut Follower) {
        while let Some(touched) = at_once(commits.next()) {
            for Touched { stream, head, .. } in touched {
                self.told(&stream, head).await;
            }
        }
    }

    /// Every handler told that `stream` has events up to `head`, one after
    /// another, and waited for.
    async fn told(&self, stream: &Cover, head: u64) {
        let Ok(key) = StreamKey::try_from(stream) else {
            return;
        };
        for (name, runs) in &self.running.running {
            let mut turned = runs.tell(&key, head);
            let mut held = pin!(self.holds.on(name, stream));
            std::future::poll_fn(|cx| match turned.as_mut().poll(cx) {
                Poll::Ready(_) => Poll::Ready(()),
                Poll::Pending => held.as_mut().poll(cx),
            })
            .await;
        }
    }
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
