//! The SIMPLE command mode: a command handled as [`Kernel::handle_any`]
//! handles it, answered only once each projector the caller names has
//! projected its events, with what each answered
//! ([`Kernel::handle_sync`]; angzarr's `HandleSync`,
//! docs/design/command-handling.md §10).
//!
//! The call commits, then asks each named projector, which runs on tasks of
//! its own ([`EventHandlers`](super::EventHandlers)), to have handled the
//! command's events, and waits: one behind is handed the events between
//! first, in the stream's one turn.
//!
//! - What it answers is the call's, as a [`HandlerResult`], one per named
//!   projector, for the command's own
//!   stream. One whose position is past the events already, handed them by
//!   their commit's own notice or by another caller's, had handled them
//!   ([`Waited::covered`]): the position proves
//!   its read model current, and its answer is not kept anywhere.
//! - Its failure is the call's: [`KernelError::SyncProjectionFailed`],
//!   UNAVAILABLE, the decision committed (decision 14.105). The projector's
//!   own tries and its dead letter are as for any event. Of the named
//!   projectors' failures, a store failure is the call's answer whatever
//!   failed before it, else the first (owner's ruling "store wins
//!   everywhere", 2026-12-12). The caller resends with the same command id;
//!   the resend is a DUPLICATE, and waits for the named projectors again.
//! - One suspended on the stream is waited for by nobody: at once, its result
//!   is its own failure, coded as the call's would be, and the call answers with
//!   it beside the others' ([`super::suspension`]).
//! - A call never answers around a projector that is not running: it fails the
//!   call the same way, its cause the projector stopped ([`Waited::stopped`];
//!   `angzarr-embedded-handler-stopped`). One that gave an event of the stream
//!   up is tried on it at once, and its failure there is the call's.
//! - The wait is bounded by the kernel's deadline
//!   ([`Settings::sync_within`]), timed on the kernel's
//!   [`Time`](angzarr_ports::Time): a named projector still at work when it
//!   passes fails the call, its cause [`DeadlinePassed`], and works on.
//!
//! The projectors not named run as after [`Kernel::handle_any`].

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_ports::{BoxFuture, StoreError, Time};
use angzarr_proto::v1::handler_result::Outcome;
use angzarr_proto::v1::{
    AlreadyHandled, AngzarrReason, Cover, EventBook, HandlerAnswer, HandlerResult,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::answer::Handled;
use super::attempts::reason;
use super::error::KernelError;
use super::event_handler::Answered;
use super::event_handlers::Runs;
use super::handle::{keep_failure, Weighed};
use super::registry::Registry;

#[cfg(doc)]
use super::handle::Kernel;

/// How long a SIMPLE call waits, by default, for the projectors it names:
/// thirty seconds from the first one's run that does not answer at once.
pub const DEFAULT_SYNC_DEADLINE: Duration = Duration::from_secs(30);

/// What [`Kernel::handle_sync`] answers: the command's outcome, as
/// [`Kernel::handle_any`] answers it (its events and its delivery, APPLIED
/// or DUPLICATE), and each named projector's [`HandlerResult`], one per name,
/// in the order first named.
pub struct HandledSync {
    pub handled: Handled,
    pub results: Vec<HandlerResult>,
}

/// A named projector was still running when the SIMPLE call's deadline
/// passed: the cause of its [`KernelError::SyncProjectionFailed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeadlinePassed {
    /// The deadline that passed.
    pub deadline: Duration,
}

impl fmt::Display for DeadlinePassed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for DeadlinePassed {
    fn code(&self) -> &str {
        code!("sync-deadline-passed")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let millis = u64::try_from(self.deadline.as_millis()).unwrap_or(u64::MAX);
        vec![("deadline_ms", millis.into())]
    }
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

/// A SIMPLE call's named projectors as the chain runs them: which they
/// are, the deadline and its timer, what each answered, and the call's
/// failure.
pub(crate) struct Waited<'w> {
    names: Vec<String>,
    deadline: Option<Duration>,
    wait: &'w dyn Time,
    /// Started the first time a named projector does not answer at once.
    timer: Option<BoxFuture<'w, ()>>,
    /// When the first projector on tasks of its own was asked
    /// ([`Time::steady`]).
    began: Option<Duration>,
    answered: BTreeMap<String, Outcome>,
    failed: Option<Missed>,
}

/// A SIMPLE call's failure at a named projector, and whether it is the
/// store's (it could not say where the projector is, or read the events
/// below the call's), which [`keep_failure`] weighs.
struct Missed {
    error: KernelError,
    stored: bool,
}

impl Weighed for Missed {
    fn stored(&self) -> bool {
        self.stored
    }
}

/// The call's failure at the named projector `name` over `book`'s stream,
/// for `cause`.
fn failed_at(name: &str, book: &EventBook, cause: Report) -> KernelError {
    KernelError::SyncProjectionFailed {
        stream: Box::new(book.cover.clone().unwrap_or_default()),
        projector: name.to_string(),
        cause,
    }
}

/// Why the projector `name` was handed nothing of `book` ([`Stopped`]).
fn handed_nothing(name: &str, book: &EventBook) -> Report {
    let stream = book.cover.clone().unwrap_or_default();
    Report::of(&Stopped::of(name, &stream))
}

impl<'w> Waited<'w> {
    pub(crate) fn new(names: Vec<String>, deadline: Option<Duration>, wait: &'w dyn Time) -> Self {
        Waited {
            names,
            deadline,
            wait,
            timer: None,
            began: None,
            answered: BTreeMap::new(),
            failed: None,
        }
    }

    /// Whether the call waits for `projector`.
    pub(crate) fn waits_for(&self, projector: &str) -> bool {
        self.names.iter().any(|name| name == projector)
    }

    /// The named projector `name`, which runs on tasks of its own as `runs`,
    /// asked to have applied `book`, and waited for, within the deadline: it
    /// is handed the events between first, in the stream's one turn. What it
    /// answered the last event of `book` is its result. It is asked
    /// whatever failed before it: a store failure is the call's answer
    /// ([`Self::keep`]).
    ///
    /// It has not applied `book` if the stream was deleted first, whatever it
    /// makes of the delete: `gone` says whether it was, asked where the projector
    /// is past more than `book` and nobody saw what it was handed, and where it
    /// failed. An accepted cost: a projector that had handled `book` before the
    /// delete is then answered for as one that had not.
    pub(crate) async fn asked(
        &mut self,
        name: &str,
        runs: &dyn Runs,
        book: &EventBook,
        gone: impl Future<Output = Result<bool, StoreError>>,
    ) {
        let (Some(cover), Some(last)) = (&book.cover, book.pages.last()) else {
            return;
        };
        let stream = match StreamKey::try_from(cover) {
            Ok(stream) => stream,
            Err(error) => {
                self.unread(name, book, error);
                return;
            }
        };
        let head = last.plain_sequence() + 1;
        let Some(called) = runs.call(&stream, head, self.left()) else {
            self.stopped(name, book);
            return;
        };
        let called = match self.within(called).await {
            Some(Ok(called)) => called,
            Some(Err(error)) if error.code != Code::DeadlineExceeded => {
                self.keep_coded(name, book, error);
                return;
            }
            _ => {
                let deadline = self.deadline.unwrap_or_default();
                self.fail(name, book, Report::of(&DeadlinePassed { deadline }));
                return;
            }
        };
        match (called.turned, called.answer) {
            (Turned::To { .. }, Some(Answered::Projected(response))) => {
                let answer = HandlerAnswer {
                    state: response.state,
                    ..HandlerAnswer::default()
                };
                (self.answered).insert(name.to_string(), Outcome::Answered(answer));
            }
            (Turned::To { .. }, Some(Answered::Deleted)) => self.deleted(name, cover),
            (Turned::To { next }, None) if next > head => match gone.await {
                Ok(true) => self.deleted(name, cover),
                Ok(false) => self.covered(name),
                Err(error) => {
                    self.unread(name, book, error);
                }
            },
            (Turned::To { .. }, Some(Answered::Nothing) | None) => self.covered(name),
            (Turned::Away(error) | Turned::Stopped(error), _) => match gone.await {
                Ok(true) => self.deleted(name, cover),
                _ => self.keep_coded(name, book, error),
            },
            (Turned::Paused, _) => self.suspended(name, book),
            (Turned::Unread, _) => {
                self.stopped(name, book);
            }
        }
    }

    /// The call failed at the named projector `name` over `book`'s stream for
    /// `error`, kept as the store's failure if it is one.
    fn keep_coded(&mut self, name: &str, book: &EventBook, error: CodedError) {
        let stored = [
            AngzarrReason::StoreUnavailable,
            AngzarrReason::StoreLost,
            AngzarrReason::StoreDamaged,
            AngzarrReason::StoreFormatChanged,
        ];
        let stored = stored.iter().any(|key| key.as_str_name() == error.key);
        let cause = Report::of(&KernelError::Router(error));
        self.keep(failed_at(name, book, cause), stored);
    }

    /// The time left of the call's deadline, which counts from the first time
    /// this is asked.
    fn left(&mut self) -> Deadline {
        let Some(deadline) = self.deadline else {
            return Deadline::NONE;
        };
        let now = self.wait.steady();
        let began = *self.began.get_or_insert(now);
        Deadline::within(deadline.saturating_sub(now.saturating_sub(began)))
    }

    /// The named projector `name` is past the call's events, so is handed
    /// nothing of them: unless it answered the call already, it had handled
    /// them before (no answer is kept to repeat).
    pub(crate) fn covered(&mut self, name: &str) {
        self.answered
            .entry(name.to_string())
            .or_insert(Outcome::AlreadyHandled(AlreadyHandled {}));
    }

    /// The call failed at the named projector `name` over `book`'s stream,
    /// for `cause`: a book that would not upcast, or the call's failure
    /// already kept ([`Self::keep`]).
    pub(crate) fn fail(&mut self, name: &str, book: &EventBook, cause: Report) {
        self.keep(failed_at(name, book, cause), false);
    }

    /// The call failed at the named projector `name` over `book`'s stream:
    /// the store could not say where the projector is, or read the events
    /// below `book`, which stay owed. The call's failure, as answered to
    /// every named projector after: the store's, whatever failed before it
    /// ([`Self::keep`]).
    pub(crate) fn unread(&mut self, name: &str, book: &EventBook, error: StoreError) -> Report {
        let cause = Report::of(&KernelError::Store(error));
        Report::of(self.keep(failed_at(name, book, cause), true))
    }

    /// The named projector `name` was told that `stream` is deleted in place of
    /// the call's events, which it was not handed: that is its result.
    fn deleted(&mut self, name: &str, stream: &Cover) {
        let error = super::coordinator::purged(stream);
        (self.answered).insert(name.to_string(), Outcome::Failed(reason(&error)));
    }

    /// The named projector `name` is suspended, so is handed nothing of
    /// `book`: that is its own failure, and its result.
    fn suspended(&mut self, name: &str, book: &EventBook) {
        let error = failed_at(name, book, handed_nothing(name, book));
        (self.answered).insert(name.to_string(), Outcome::Failed(reason(&error)));
    }

    /// The call failed at the named projector `name`, handed nothing of
    /// `book`'s stream: it is not running. Its cause names the projector and
    /// the stream ([`Stopped`]). The call's failure, as answered to every named
    /// projector after ([`Self::keep`]).
    pub(crate) fn stopped(&mut self, name: &str, book: &EventBook) -> Report {
        let cause = handed_nothing(name, book);
        Report::of(self.keep(failed_at(name, book, cause), false))
    }

    /// Keep `error`, met at a named projector, the store's or not
    /// (`stored`), as the call's failure: of the call's failures, a store
    /// failure whatever failed before it, else the first ([`keep_failure`];
    /// owner's ruling "store wins everywhere", 2026-12-12). The failure
    /// kept.
    fn keep(&mut self, error: KernelError, stored: bool) -> &KernelError {
        let met = Missed { error, stored };
        let kept = keep_failure(self.failed.take(), met);
        &self.failed.insert(kept).error
    }

    /// `work`'s output, or `None` when the deadline passes first. The
    /// timer is started the first time `work` does not answer at once. Once it
    /// has fired, work that does not answer at once is not waited for.
    async fn within<T>(&mut self, work: BoxFuture<'_, T>) -> Option<T> {
        let mut work = work;
        let deadline = self.deadline;
        let wait = self.wait;
        let timer = &mut self.timer;
        std::future::poll_fn(move |cx| {
            if let Poll::Ready(out) = work.as_mut().poll(cx) {
                return Poll::Ready(Some(out));
            }
            let Some(deadline) = deadline else {
                return Poll::Pending;
            };
            let timer = timer.get_or_insert_with(|| wait.sleep(deadline));
            let fired = timer.as_mut().poll(cx);
            if fired.is_ready() {
                *timer = Box::pin(std::future::ready(()));
            }
            fired.map(|()| None)
        })
        .await
    }

    /// The call's answer: its failure, else each named projector's
    /// result in the order named; one that was handed nothing (a
    /// decision that recorded no event) had nothing to do.
    pub(crate) fn finish(mut self) -> Result<Vec<HandlerResult>, KernelError> {
        if let Some(failed) = self.failed.take() {
            return Err(failed.error);
        }
        let nothing = || Outcome::Answered(HandlerAnswer::default());
        Ok((self.names.into_iter())
            .map(|handler| HandlerResult {
                outcome: Some(self.answered.remove(&handler).unwrap_or_else(nothing)),
                handler,
            })
            .collect())
    }
}

/// Why a named projector was handed nothing of a stream
/// ([`Waited::stopped`]).
#[derive(Debug)]
pub(crate) struct Stopped {
    handler: String,
    stream: String,
}

impl Stopped {
    pub(crate) fn of(handler: &str, stream: &Cover) -> Stopped {
        Stopped {
            handler: handler.to_string(),
            stream: crate::error::cover_text(stream),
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
