//! A call of business logic, held to a limit.
//!
//! Logic in this process may block its thread, and nothing ends a thread. So a
//! call with a limit ([`Settings::logic_within`](crate::Settings::logic_within))
//! is a task on the host's executor ([`Settings::spawn_on`](crate::Settings::spawn_on)),
//! and whoever asked waits for its answer or for the limit, whichever is first:
//!
//! - **At the limit**, or when whoever asked leaves, nobody waits any more, and
//!   what the call answers goes nowhere.
//! - **A call that only waits** (its future is not being polled) is ended there
//!   and then, and nothing is left of it. One that panics as it is ended has
//!   crashed.
//! - **A call that blocks its thread** runs on. The runtime remembers it
//!   ([`RuntimeMemory`](crate::RuntimeMemory)) for as long as it does, and the
//!   same component is not asked about the same stream meanwhile
//!   ([`Watch::still_runs`]).
//!
//! A call that the host's executor drops has not crashed: its program ends, and the tasks
//! of a program end one after another. Dropped before it began, the logic was given
//! nothing: it does not run ([`NOT_RUNNING`]), which is no try of an event. Dropped later,
//! it broke off ([`BROKEN_OFF`]), which is one: what it was at may be half done.
//!
//! The step in a trace that the call is made in is held open by it for as long as it
//! runs, and that one alone, where traces are handed on: what stands above it is known
//! to it as text.
//!
//! After a hang it is not known whether the call did anything outside angzarr:
//! it is made again, as after a crash.
//!
//! A call to a coordinator elsewhere blocks nothing here, so it is raced in place
//! ([`within`]): nothing is known of it but that no answer came.
//!
//! Without a limit a call runs in place, where it was asked, and nothing is
//! spawned.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, TryLockError, Weak};
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, Spawn, Time};
use angzarr_proto::unreachable::{Whose, BROKEN_OFF, NOT_RUNNING};
use angzarr_proto::v1::{reason_args, AngzarrReason, Cover};
use angzarr_router::error::CodedError;
use futures_channel::oneshot;
use tracing::Instrument as _;

use super::error::{cover_text, KernelError};
use super::failures::RuntimeMemory;
use super::handle::Kernel;
use super::remote::Remote;
use super::route::{caught, crashes, guarded};

/// The `cause` of `ANGZARR_REASON_HANDLER_UNAVAILABLE` for a call that ran past
/// its limit.
pub(crate) const PAST_LIMIT: &str = "timeout";
/// The `cause` for a call not made, as an earlier one for the stream still runs.
pub(crate) const STILL_RUNNING: &str = "still-running";

/// What the calls of one component are held to its limit by.
#[derive(Clone, Copy)]
pub(crate) struct Watch<'k> {
    component: &'k str,
    /// Whether it is an aggregate's, not an event handler's.
    is_aggregates: bool,
    limit: Duration,
    spawn: &'k dyn Spawn,
    time: &'k dyn Time,
    memory: &'k RuntimeMemory,
}

impl Kernel {
    /// What holds the calls of `component`, an event handler, to its limit; none, it has
    /// no limit.
    pub(crate) fn watch<'k>(&'k self, component: &'k str) -> Option<Watch<'k>> {
        Some(Watch {
            component,
            is_aggregates: false,
            limit: self.settings.limit_of(component)?,
            spawn: self.settings.spawner()?,
            time: self.time(),
            memory: &self.memory,
        })
    }

    /// [`Kernel::watch`], of `component` that owns an aggregate.
    pub(crate) fn watch_aggregate<'k>(&'k self, component: &'k str) -> Option<Watch<'k>> {
        let is_aggregates = true;
        self.watch(component).map(|watch| Watch {
            is_aggregates,
            ..watch
        })
    }

    /// What `remote` is waited for ([`within`]): nothing ends it where there is
    /// no time to measure it.
    pub(crate) fn limit_elsewhere(&self, remote: &Remote) -> Option<BoxFuture<'_, ()>> {
        let timed = self.settings.is_timed();
        timed.then(|| self.time().sleep(remote.limit))
    }

    /// Whether `error` says that logic in this process hangs, its own or a
    /// message's target's: another try would hang as well, or not be made. One
    /// in another process may be another by then.
    pub(crate) fn hangs(&self, error: &KernelError) -> bool {
        let owner = |aggregate: &str| self.registry().catalog().component_name(aggregate);
        let (component, cause) = match error {
            KernelError::HandlerUnavailable { stream, cause, .. } => {
                (owner(&stream.aggregate), Some(cause))
            }
            KernelError::Router(error)
                if error.key == AngzarrReason::HandlerUnavailable.as_str_name() =>
            {
                let arg = |name| error.args.get(name);
                let handler = arg(reason_args::COMPONENT).cloned();
                let owner = || arg(reason_args::AGGREGATE).and_then(|name| owner(name));
                (handler.or_else(owner), arg(reason_args::CAUSE))
            }
            _ => return false,
        };
        let hung = [PAST_LIMIT, STILL_RUNNING].map(String::from);
        cause.is_some_and(|cause| hung.contains(cause))
            && component.is_some_and(|component| self.watch(&component).is_some())
    }
}

impl Watch<'_> {
    /// Whose calls about `stream` it holds.
    fn whose<'a>(&'a self, stream: &'a Cover) -> Whose<'a> {
        match self.is_aggregates {
            true => Whose::Aggregate(&stream.aggregate),
            false => Whose::Component(self.component),
        }
    }

    /// Why the component is not asked about `stream` now, where an earlier call
    /// of it still runs.
    pub(crate) fn still_runs(&self, stream: &Cover) -> Option<CodedError> {
        let runs = self.memory.still_runs(self.component, stream);
        runs.then(|| unanswered(self.whose(stream), stream, STILL_RUNNING))
    }

    /// As [`Watch::still_runs`], where that call left the event at `sequence` its
    /// dead letter: another try would say nothing new.
    pub(crate) fn has_letter(&self, stream: &Cover, sequence: u64) -> Option<CodedError> {
        let kept = (self.memory).has_letter(self.component, stream, sequence);
        kept.then(|| unanswered(self.whose(stream), stream, STILL_RUNNING))
    }

    /// The dead letter of `stream`'s event at `sequence` was kept.
    pub(crate) fn letter_kept(&self, stream: &Cover, sequence: u64) {
        (self.memory).letter_kept(self.component, stream, sequence);
    }
}

/// Whether business logic gave no answer for `cause`: its time was over.
pub(crate) fn is_past_limit(cause: &str) -> bool {
    [PAST_LIMIT, STILL_RUNNING].contains(&cause)
}

/// The event handler `component` had not answered about `stream` when whoever asked it
/// stopped waiting.
pub(crate) fn late(component: &str, stream: &Cover) -> CodedError {
    unanswered(Whose::Component(component), stream, PAST_LIMIT)
}

fn unanswered(whose: Whose<'_>, stream: &Cover, cause: &str) -> CodedError {
    let (whose, name) = whose.arg();
    let args = [
        (reason_args::STREAM, cover_text(stream)),
        (whose, name.to_string()),
        (reason_args::CAUSE, cause.to_string()),
    ];
    let args = args.map(|(name, value)| (name.to_string(), value));
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

/// What the call of business logic `call` makes about `stream` answers, a panic
/// of it a crash ([`guarded`]); held to the limit of `watch`, if any.
pub(crate) async fn watched<T, F>(
    watch: Option<Watch<'_>>,
    stream: &Cover,
    call: impl FnOnce() -> F + MaybeSend + 'static,
) -> Result<T, CodedError>
where
    T: MaybeSend + 'static,
    F: Future<Output = Result<T, CodedError>> + MaybeSend + 'static,
{
    let Some(watch) = watch else {
        return guarded(call).await;
    };
    if let Some(runs) = watch.still_runs(stream) {
        return Err(runs);
    }
    // Made first: the limit counts from here.
    let limit = watch.time.sleep(watch.limit);
    let begun = Arc::new(AtomicBool::new(false));
    let begins = Arc::clone(&begun);
    let call = move || {
        begins.store(true, Ordering::SeqCst);
        call()
    };
    let work: Arc<Work<T>> = Arc::new(Mutex::new(Some(Box::pin(caught(call).in_current_span()))));
    let (answer, answered) = oneshot::channel();
    let running = Arc::new(());
    let mut asked = Asked {
        watch,
        stream,
        left: false,
        running: Arc::downgrade(&running),
        work: Arc::clone(&work),
    };
    watch.spawn.spawn(Box::pin(ran(work, answer, running)));
    let ended = first(answered, limit).await;
    let crashed = asked.leaves();
    match ended {
        Some(Ok(answered)) => answered,
        // The host's executor dropped the call: it goes on no more.
        Some(Err(oneshot::Canceled)) => {
            let cause = match begun.load(Ordering::SeqCst) {
                true => BROKEN_OFF,
                false => NOT_RUNNING,
            };
            Err(unanswered(watch.whose(stream), stream, cause))
        }
        None if crashed => Err(CodedError::panicked()),
        None => Err(unanswered(watch.whose(stream), stream, PAST_LIMIT)),
    }
}

/// What a coordinator elsewhere answers `call`, about a `stream` of its own; it
/// is given up where `limit`, if any, ends first.
pub(crate) async fn within<T>(
    limit: Option<BoxFuture<'_, ()>>,
    stream: &Cover,
    call: impl Future<Output = Result<T, CodedError>>,
) -> Result<T, CodedError> {
    let Some(limit) = limit else {
        return call.await;
    };
    let answered = first(call, limit).await;
    answered.unwrap_or_else(|| {
        Err(unanswered(
            Whose::Aggregate(&stream.aggregate),
            stream,
            PAST_LIMIT,
        ))
    })
}

/// `work`'s output, or none where `limit` ends first.
async fn first<W: Future>(work: W, mut limit: BoxFuture<'_, ()>) -> Option<W::Output> {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|cx| match work.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending => limit.as_mut().poll(cx).map(|()| None),
    })
    .await
}

/// A call's future, locked while it is polled; none, once it is over.
type Work<T> = Mutex<Option<BoxFuture<'static, Result<T, CodedError>>>>;

/// A call's task: `work` to its end, or until nobody waits. It lets go of the
/// logic before it answers, so that who has the answer holds the logic's last
/// handles. `running` is dropped last.
async fn ran<T>(
    work: Arc<Work<T>>,
    mut answer: oneshot::Sender<Result<T, CodedError>>,
    running: Arc<()>,
) {
    let answered = std::future::poll_fn(|cx| {
        if answer.poll_canceled(cx).is_ready() {
            return Poll::Ready(None);
        }
        let mut work = work.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(logic) = work.as_mut() else {
            return Poll::Ready(None);
        };
        let polled = logic.as_mut().poll(cx);
        if polled.is_ready() {
            *work = None;
        }
        polled.map(Some)
    })
    .await;
    // Its last handle, where the caller left as it was polled: whoever left is
    // told of nothing.
    let _crashed = crashes(work);
    if let Some(answered) = answered {
        // Refused only when nobody waits.
        let _ = answer.send(answered);
    }
    drop(running);
}

/// Whoever asked, until it has its answer or leaves.
struct Asked<'a, T> {
    watch: Watch<'a>,
    stream: &'a Cover,
    left: bool,
    running: Weak<()>,
    work: Arc<Work<T>>,
}

impl<T> Asked<'_, T> {
    /// Nobody waits any more: a call that only waits is ended. Whether it
    /// crashed at that.
    fn leaves(&mut self) -> bool {
        if std::mem::replace(&mut self.left, true) {
            return false;
        }
        let ended = match self.work.try_lock() {
            Ok(mut work) => work.take(),
            Err(TryLockError::Poisoned(work)) => work.into_inner().take(),
            Err(TryLockError::WouldBlock) => {
                let Watch {
                    component, memory, ..
                } = self.watch;
                memory.given_up(component, self.stream, self.running.clone());
                None
            }
        };
        crashes(ended)
    }
}

impl<T> Drop for Asked<'_, T> {
    fn drop(&mut self) {
        // Whoever left is told of nothing.
        let _crashed = self.leaves();
    }
}

#[cfg(test)]
#[path = "watched.test.rs"]
mod tests;
