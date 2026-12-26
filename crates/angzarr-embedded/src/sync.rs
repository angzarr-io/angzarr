//! The SIMPLE command mode: a command handled as [`Kernel::handle_any`]
//! handles it, answered only once each projector the caller names has
//! projected its events, with what each answered
//! ([`Kernel::handle_sync`]; angzarr's `HandleSync`,
//! docs/design/command-handling.md §10).
//!
//! The call commits, then asks the projectors it names, all at once, to have
//! handled the command's events, and waits. Each runs on tasks of its own
//! ([`EventHandlers`](super::EventHandlers)): one behind is handed the events
//! between first, in the stream's one turn.
//!
//! - What it answers is the command's outcome and, for each named projector, a
//!   [`HandlerResult`] of its own. A command that is recorded is answered as
//!   accepted, whatever the projectors made of it.
//! - A result is what the projector answered the command's last event, whoever
//!   had it handed that event: the call listens from before it commits
//!   ([`Listening`]), so one that the commit's own notice brings about before the
//!   call asks is not lost, and one is given as it comes, whatever later event of
//!   the stream the projector is at. One that had handled the events before the call
//!   is told as that: its answer is kept nowhere.
//! - A projector that fails, that is suspended or that is not running, has its
//!   failure as its result, `ANGZARR_REASON_SYNC_HANDLER_FAILED` with what
//!   failed as its cause. Its own tries and its dead letter are as for any event.
//!   The caller may send the command again under the same id: a DUPLICATE, which
//!   waits for the named projectors again.
//! - The call waits once, for them all, no longer than the kernel's deadline
//!   ([`Settings::sync_within`]), timed on the kernel's
//!   [`Time`](angzarr_ports::Time). One still at work by then has not answered
//!   ([`watched::late`]), and works on.
//!
//! The projectors not named run as after [`Kernel::handle_any`].

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_ports::{BoxFuture, SignedDuration, StoreError, StreamRef, Time, TimeLimit};
use angzarr_proto::v1::handler_result::Outcome;
use angzarr_proto::v1::{
    reason_args, AlreadyHandled, AngzarrReason, Cover, EventBook, EventPage, HandlerAnswer,
    HandlerResult, Uuid,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;

use super::answer::Handled;
use super::attempts::reason;
use super::check::Identified;
use super::error::{cover_text, KernelError};
use super::event_handler::{coded, Answered};
use super::event_handlers::Runs;
use super::registry::Registry;
use super::watched;
use crate::DiagnosticToWire;

#[cfg(doc)]
use super::handle::Kernel;
#[cfg(doc)]
use super::settings::Settings;

/// How long a SIMPLE call waits, by default, for the projectors it names:
/// thirty seconds from when it asks them, where one does not answer at once.
pub const DEFAULT_SYNC_DEADLINE: SignedDuration = SignedDuration::from_secs(30);

/// What [`Kernel::handle_sync`] answers: the command's outcome, as
/// [`Kernel::handle_any`] answers it (its events and its delivery, APPLIED
/// or DUPLICATE), and each named projector's [`HandlerResult`], one per name,
/// in the order first named.
pub struct HandledSync {
    pub handled: Handled,
    pub results: Vec<HandlerResult>,
}

/// The projectors `projectors` names, each once, in the order first named,
/// for a command to `aggregate`: refused, before anything runs, when it names
/// none ([`KernelError::SyncNoProjectors`]) or names one `registry` does
/// not run for `aggregate`'s events, an unknown name included
/// ([`KernelError::SyncProjectorNotSubscribed`]).
pub(crate) fn named(
    projectors: &[String],
    aggregate: &str,
    registry: &Registry,
) -> Result<Vec<String>, KernelError> {
    if projectors.is_empty() {
        return Err(KernelError::SyncNoProjectors);
    }
    let mut names: Vec<String> = Vec::new();
    for name in projectors {
        let subscribed = registry
            .projectors()
            .iter()
            .any(|entry| &entry.name == name && entry.sources.iter().any(|s| s == aggregate));
        if !subscribed {
            return Err(KernelError::SyncProjectorNotSubscribed {
                aggregate: aggregate.to_string(),
                projector: name.clone(),
            });
        }
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    Ok(names)
}

/// What a SIMPLE call hears of its command's events, from before they are
/// committed: what each projector it names answered them, whoever had it handed
/// them.
pub(crate) struct Listening {
    names: Vec<String>,
    stream: Cover,
    input: Uuid,
    heard: Mutex<Heard>,
}

/// What was heard.
#[derive(Default)]
struct Heard {
    /// The last of the events that each has handled, and its answer.
    answers: BTreeMap<String, (u64, HandlerAnswer)>,
    /// The call, once it waits.
    waits: Option<Waker>,
}

impl Listening {
    /// To what `names` answer the events of `input`.
    pub(crate) fn to(names: &[String], input: &Identified) -> Arc<Listening> {
        Arc::new(Listening {
            names: names.to_vec(),
            stream: input.cover().clone(),
            input: input.command_id().clone(),
            heard: Mutex::default(),
        })
    }

    /// `handler` has handled `stream`'s event `page`, its position saved, and
    /// answered it this.
    pub(crate) fn hear(&self, handler: &str, stream: &Cover, page: &EventPage, told: &Answered) {
        let Answered::Projected(response) = told else {
            return;
        };
        let causation = page.meta.as_ref().and_then(|meta| meta.causation.as_ref());
        let ours = causation.and_then(|cause| cause.input_id()) == Some(&self.input);
        let [own, handled] = [&self.stream, stream].map(|one| StreamRef::try_from(one).ok());
        if !ours || own != handled || !self.names.iter().any(|name| name == handler) {
            return;
        }
        let answer = HandlerAnswer {
            state: response.state.clone(),
            ..HandlerAnswer::default()
        };
        let mut heard = self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        let answer = (page.plain_sequence(), answer);
        heard.answers.insert(handler.to_string(), answer);
        let waits = heard.waits.take();
        drop(heard);
        if let Some(waits) = waits {
            waits.wake();
        }
    }

    /// `waker` woken by the next answer that is heard.
    fn wakes(&self, waker: &Waker) {
        let mut heard = self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        heard.waits = Some(waker.clone());
    }

    /// What `handler` answered the event at `sequence`, if it was heard.
    fn heard(&self, handler: &str, sequence: u64) -> Option<Outcome> {
        let heard = self.heard.lock().unwrap_or_else(PoisonError::into_inner);
        let (at, answer) = heard.answers.get(handler)?;
        (*at == sequence).then(|| Outcome::Answered(answer.clone()))
    }
}

/// A SIMPLE call's wait for the projectors it names.
pub(crate) struct Waited<'w> {
    names: Vec<String>,
    deadline: Option<Duration>,
    wait: &'w dyn Time,
    listening: Arc<Listening>,
    results: BTreeMap<String, Outcome>,
}

/// `handler`'s failure of the events of `stream`, for `cause`, as its result.
fn failed(handler: &str, stream: &Cover, cause: CodedError) -> Outcome {
    let nested = (cause.args.into_iter())
        .map(|(name, value)| (format!("{}.{name}", reason_args::CAUSE), value));
    let args = [
        (reason_args::STREAM.to_string(), cover_text(stream)),
        (reason_args::HANDLER.to_string(), handler.to_string()),
        (reason_args::CAUSE.to_string(), cause.key),
    ];
    let args = args.into_iter().chain(nested);
    Outcome::Failed(CodedError::spec(AngzarrReason::SyncHandlerFailed, args).diagnostic())
}

/// `handler` was handed nothing of `stream` ([`Stopped`]), as its result.
fn handed_nothing(handler: &str, stream: &Cover) -> Outcome {
    let stopped = Stopped::of(handler, stream).to_wire();
    let cause = CodedError::from_diagnostic(Code::Unavailable, &stopped);
    failed(handler, stream, cause)
}

/// What a named projector is asked of: the events of `stream` below `head`.
struct Events<'b> {
    stream: &'b Cover,
    head: u64,
}

impl Events<'_> {
    /// The projector `name`, that runs as `runs`, asked to have handled them, and
    /// what it made of the last; none, the time passed.
    ///
    /// It has not handled them if the stream was deleted first, whatever it
    /// makes of the delete: `gone` says whether it was, asked where the projector
    /// is past more than them and nobody saw what it was handed, and where it
    /// failed.
    async fn asked_of(
        &self,
        name: &str,
        runs: Option<Arc<dyn Runs>>,
        deadline: Deadline,
        gone: impl Future<Output = Result<bool, StoreError>>,
    ) -> Option<Outcome> {
        let stream = match StreamKey::try_from(self.stream) {
            Ok(stream) => stream,
            Err(error) => return Some(self.unread(name, error)),
        };
        let called = match runs.and_then(|runs| runs.call(&stream, self.head, deadline)) {
            Some(called) => called.await,
            None => return Some(handed_nothing(name, self.stream)),
        };
        let called = match called {
            Ok(called) => called,
            Err(error) if error.code == Code::DeadlineExceeded => return None,
            Err(error) => return Some(failed(name, self.stream, error)),
        };
        let handled = Outcome::AlreadyHandled(AlreadyHandled {});
        Some(match (called.turned, called.answer) {
            (Turned::To { .. }, Some(Answered::Projected(response))) => {
                Outcome::Answered(HandlerAnswer {
                    state: response.state,
                    ..HandlerAnswer::default()
                })
            }
            (Turned::To { .. }, Some(Answered::Deleted)) => self.deleted(),
            (Turned::To { next }, None) if next > self.head => match gone.await {
                Ok(true) => self.deleted(),
                Ok(false) => handled,
                Err(error) => self.unread(name, error),
            },
            (Turned::To { .. }, Some(Answered::Nothing) | None) => handled,
            (Turned::Away(error) | Turned::Stopped(error), _) => match gone.await {
                Ok(true) => self.deleted(),
                _ => failed(name, self.stream, error),
            },
            (Turned::Paused | Turned::Unread, _) => handed_nothing(name, self.stream),
        })
    }

    /// The store could not say what the projector `name` has handled.
    fn unread(&self, name: &str, error: StoreError) -> Outcome {
        failed(name, self.stream, coded(&KernelError::Store(error)))
    }

    /// The stream was deleted before the projector was handed them.
    fn deleted(&self) -> Outcome {
        Outcome::Failed(reason(&super::coordinator::purged(self.stream)))
    }
}

/// One projector asked: what it came to once it has.
struct Asking<F: Future> {
    name: String,
    asked: Pin<Box<F>>,
    came_to: Option<F::Output>,
}

impl<F: Future> Asking<F> {
    /// Whether it has ended by now.
    fn is_over(&mut self, cx: &mut Context<'_>) -> bool {
        if self.came_to.is_none() {
            if let Poll::Ready(came_to) = self.asked.as_mut().poll(cx) {
                self.came_to = Some(came_to);
            }
        }
        self.came_to.is_some()
    }
}

impl<'w> Waited<'w> {
    /// For the projectors that `listening` names.
    pub(crate) fn new(
        listening: Arc<Listening>,
        deadline: Option<SignedDuration>,
        wait: &'w dyn Time,
    ) -> Self {
        Waited {
            names: listening.names.clone(),
            deadline: deadline.map(|deadline| TimeLimit::from(deadline).into()),
            wait,
            listening,
            results: BTreeMap::new(),
        }
    }

    /// Every named projector asked to have handled `book`, what the call
    /// recorded, and waited for within the deadline. `running` says how each
    /// runs, and `gone` whether the stream was deleted.
    pub(crate) async fn on<G>(
        &mut self,
        book: &EventBook,
        running: impl Fn(&str) -> Option<Arc<dyn Runs>>,
        gone: impl Fn() -> G,
    ) where
        G: Future<Output = Result<bool, StoreError>>,
    {
        let (Some(stream), Some(last)) = (&book.cover, book.pages.last()) else {
            return;
        };
        let last = last.plain_sequence();
        let head = last + 1;
        let events = Events { stream, head };
        let within = self.deadline.map_or(Deadline::NONE, Deadline::within);
        let mut asking = Vec::with_capacity(self.names.len());
        for name in &self.names {
            let asked = events.asked_of(name, running(name), within, gone());
            asking.push(Asking {
                name: name.clone(),
                asked: Box::pin(asked),
                came_to: None,
            });
        }
        self.within(&mut asking, last).await;
        for Asking { name, came_to, .. } in asking {
            // What it answered these events, whoever had it handed them.
            let heard = self.listening.heard(&name, last);
            let result = (heard.or(came_to.flatten()))
                .unwrap_or_else(|| failed(&name, stream, watched::late(&name, stream)));
            self.results.insert(name, result);
        }
    }

    /// Wait until each of `asking` has ended or is heard to have answered the
    /// event at `last`, whatever it is at since, or the deadline passes. The timer
    /// is started where one does not answer at once.
    async fn within<F: Future>(&self, asking: &mut [Asking<F>], last: u64) {
        let mut timer: Option<BoxFuture<'_, ()>> = None;
        std::future::poll_fn(|cx| {
            // Before the look: what is heard after it wakes the call.
            self.listening.wakes(cx.waker());
            // Each of them, at every turn.
            let at_work = asking.iter_mut().filter_map(|one| {
                let over = self.listening.heard(&one.name, last).is_some() || one.is_over(cx);
                (!over).then_some(())
            });
            if at_work.count() == 0 {
                return Poll::Ready(());
            }
            let Some(deadline) = self.deadline else {
                return Poll::Pending;
            };
            let timer = timer.get_or_insert_with(|| self.wait.sleep(deadline));
            timer.as_mut().poll(cx)
        })
        .await;
    }

    /// Each named projector's result, in the order named. Where the call
    /// recorded nothing, there was nothing to do.
    pub(crate) fn finish(mut self) -> Vec<HandlerResult> {
        let nothing = || Outcome::Answered(HandlerAnswer::default());
        (self.names.into_iter())
            .map(|handler| HandlerResult {
                outcome: Some(self.results.remove(&handler).unwrap_or_else(nothing)),
                handler,
            })
            .collect()
    }
}

/// Why a named projector was handed nothing of a stream: it is suspended, or
/// does not run.
#[derive(Debug)]
pub(crate) struct Stopped {
    handler: String,
    stream: String,
}

impl Stopped {
    pub(crate) fn of(handler: &str, stream: &Cover) -> Stopped {
        Stopped {
            handler: handler.to_string(),
            stream: cover_text(stream),
        }
    }
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for Stopped {
    fn code(&self) -> &str {
        coded_diagnostic::code!("handler-stopped")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![
            ("handler", self.handler.as_str().into()),
            ("stream", self.stream.as_str().into()),
        ]
    }
}

#[cfg(test)]
#[path = "sync.test.rs"]
mod tests;
