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
//! - What it answers is kept, as a [`Projection`] the kernel builds
//!   (decision 14.97), one per named projector, for the command's own
//!   stream. One whose position is past the events already, handed them by
//!   their commit's own notice or by another caller's, covers them by its
//!   position and holds no answer ([`Waited::covered`]): the position proves
//!   its read model current, and its answer is not kept anywhere.
//! - Its failure is the call's: [`KernelError::SyncProjectionFailed`],
//!   UNAVAILABLE, the decision committed (decision 14.105). The projector's
//!   own retries and failure setting are as for any event. Of the named
//!   projectors' failures, a store failure is the call's answer whatever
//!   failed before it, else the first (owner's ruling "store wins
//!   everywhere", 2026-12-12). The caller resends with the same command id;
//!   the resend is a DUPLICATE, and waits for the named projectors again.
//! - A call never answers around a stopped projector: one whose stream is
//!   parked, that is halted, or that is not running fails the call the same
//!   way, its cause the projector stopped ([`Waited::stopped`];
//!   `angzarr-embedded-handler-stopped`; decision 14.163). The caller learns
//!   at once that its read model is held, until the letters parking it are
//!   replayed or deleted.
//! - The wait is bounded by the kernel's deadline
//!   ([`Settings::sync_within`]), timed on the kernel's
//!   [`Time`](angzarr_ports::Time): a named projector still at work when it
//!   passes fails the call, its cause [`DeadlinePassed`], and works on.
//!
//! The projectors not named run as after [`Kernel::handle_any`].

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::task::Poll;
use std::time::Duration;

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_ports::{BoxFuture, StoreError, Time, UnixTime};
use angzarr_proto::v1::{AngzarrReason, Cover, EventBook, Projection};
use angzarr_router::cpb::ProjectorService;
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::answer::Handled;
use super::error::KernelError;
use super::event_handlers::Runs;
use super::handle::{keep_failure, Weighed};
use super::registry::Registry;
use super::route::Handed;

#[cfg(doc)]
use super::handle::Kernel;

/// How long a SIMPLE call waits, by default, for the projectors it names:
/// thirty seconds from the first one's run that does not answer at once.
pub const DEFAULT_SYNC_DEADLINE: Duration = Duration::from_secs(30);

/// What [`Kernel::handle_sync`] answers: the command's outcome, as
/// [`Kernel::handle_any`] answers it (its events and its delivery, APPLIED
/// or DUPLICATE), and each named projector's [`Projection`], one per name,
/// in the order first named.
pub struct HandledSync {
    pub handled: Handled,
    pub projections: Vec<Projection>,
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

/// A projector panicked while handling a committed book: a bug of that
/// projector, caught so that it unwinds into no caller and stops no other
/// projector. It travels as the router's INTERNAL coded error under this
/// code, `name` the projector and `message` the panic's text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectorPanicked {
    /// The projector that panicked.
    pub name: String,
    /// The panic's message, empty when it carried no text.
    pub message: String,
}

impl fmt::Display for ProjectorPanicked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for ProjectorPanicked {
    fn code(&self) -> &str {
        code!("projector-panicked")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            ("name", self.name.as_str().into()),
            ("message", self.message.as_str().into()),
        ]
    }
}

impl ProjectorPanicked {
    /// This panic as the coded error a projector's failure travels as.
    fn coded(&self) -> CodedError {
        CodedError {
            key: self.code().to_string(),
            args: [
                ("name".to_string(), self.name.clone()),
                ("message".to_string(), self.message.clone()),
            ]
            .into_iter()
            .collect(),
            errors: Vec::new(),
            code: Code::Internal,
        }
    }
}

/// The text a panic carried, when it carried any.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default()
}

/// `handler` run over `request`, a panic of it (in the call or in any poll
/// of its future) answered as [`ProjectorPanicked`]'s coded error, never
/// unwound. A panicked future is not polled again.
pub(crate) async fn guarded_dispatch(
    name: &str,
    handler: &dyn ProjectorService,
    request: &angzarr_router::cpb::ProjectRequest,
    (handed, deadline): (Handed, Deadline),
) -> Result<angzarr_router::cpb::ProjectResponse, CodedError> {
    let panicked = |payload: Box<dyn std::any::Any + Send>| {
        ProjectorPanicked {
            name: name.to_string(),
            message: panic_message(payload.as_ref()),
        }
        .coded()
    };
    let dispatch = || super::route::handing(handed, || handler.project(request, deadline));
    let mut work = match catch_unwind(AssertUnwindSafe(dispatch)) {
        Ok(work) => work,
        Err(payload) => return Err(panicked(payload)),
    };
    std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| {
            Future::poll(std::pin::Pin::new(&mut work), cx)
        })) {
            Ok(poll) => poll,
            Err(payload) => Poll::Ready(Err(panicked(payload))),
        }
    })
    .await
    .map_err(super::route::from_handler)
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
    /// When the first projector on tasks of its own was asked.
    began: Option<UnixTime>,
    answered: BTreeMap<String, Projection>,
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
    /// answered the last event of `book` is its projection. It is asked
    /// whatever failed before it: a store failure is the call's answer
    /// ([`Self::keep`]).
    pub(crate) async fn asked(&mut self, name: &str, runs: &dyn Runs, book: &EventBook) {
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
        let called = runs.call(&stream, head, self.left());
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
        match (called.turned, called.answer.flatten()) {
            (Turned::To { .. }, Some(response)) => {
                self.answered.insert(
                    name.to_string(),
                    Projection {
                        cover: book.cover.clone(),
                        projector: name.to_string(),
                        next_sequence: Some(angzarr_proto::v1::Sequence::at(head)),
                        projection: response.projection,
                    },
                );
            }
            (Turned::To { .. }, None) => self.covered(name, book),
            (Turned::Held(error), _) => self.keep_coded(name, book, error),
            (Turned::Paused | Turned::Unread | Turned::Stopped, _) => {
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
        let now = self.wait.now();
        let began = *self.began.get_or_insert(now);
        Deadline::within(deadline.saturating_sub(now.duration_since(began)))
    }

    /// The named projector `name` is past `book`, so is handed nothing of
    /// it: its projection, unless it answered the call already, covers the
    /// book by position, holding no answer (none is kept to repeat).
    pub(crate) fn covered(&mut self, name: &str, book: &EventBook) {
        let next = book
            .pages
            .last()
            .map_or(0, |page| page.plain_sequence() + 1);
        self.answered
            .entry(name.to_string())
            .or_insert_with(|| Projection {
                cover: book.cover.clone(),
                projector: name.to_string(),
                next_sequence: Some(angzarr_proto::v1::Sequence::at(next)),
                projection: None,
            });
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

    /// The call failed at the named projector `name`, handed nothing of
    /// `book`'s stream: the stream parked for it, or it halted, by its
    /// failure setting (decision 14.163). Its cause names the projector and
    /// the stream ([`Stopped`]). The call's failure,
    /// as answered to every named projector after ([`Self::keep`]).
    pub(crate) fn stopped(&mut self, name: &str, book: &EventBook) -> Report {
        let stream = book.cover.clone().unwrap_or_default();
        let cause = Report::of(&Stopped::of(name, &stream));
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
    /// projection in the order named; one that was handed nothing (a
    /// decision that recorded no event) names itself and `stream`, and
    /// holds no projection.
    pub(crate) fn finish(mut self, stream: &Cover) -> Result<Vec<Projection>, KernelError> {
        if let Some(failed) = self.failed.take() {
            return Err(failed.error);
        }
        Ok(self
            .names
            .iter()
            .map(|name| {
                self.answered.remove(name).unwrap_or_else(|| Projection {
                    cover: Some(stream.clone()),
                    projector: name.clone(),
                    next_sequence: Some(angzarr_proto::v1::Sequence::at(0)),
                    projection: None,
                })
            })
            .collect())
    }
}

/// Why a named projector was handed nothing of a stream: its stream
/// parked, or it halted, by its failure setting (decision 14.163).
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
