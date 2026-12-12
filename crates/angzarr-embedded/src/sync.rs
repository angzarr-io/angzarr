//! The SIMPLE command mode: a command handled as [`Kernel::handle_any`]
//! handles it, answered only once each projector the caller names has
//! projected its events, with what each answered
//! ([`Kernel::handle_sync`]; angzarr's `HandleSync`,
//! docs/design/command-handling.md §10).
//!
//! The kernel runs every registered projector inline: after a commit, each
//! is handed the committed books of its sources and awaited before the
//! call returns ([`Registry::described_projector`]). So the wait is the
//! projector's own future, awaited in the call, and nothing is polled. A
//! named projector is handed the call's books as any inline projector is,
//! from its position on the book's stream: one behind is handed the events
//! between first, and its position is moved past what it was handed, so
//! the stream's next commit does not hand those events again. It differs
//! from the others in three ways:
//!
//! - what it answers is kept, as a [`Projection`] the kernel builds
//!   (decision 14.97: the coordinator builds it, once the projector has
//!   answered), one per named projector, for the command's own stream;
//! - its failure is the CALLER's, answered at once and never retried or
//!   dead-lettered: [`KernelError::SyncProjectionFailed`], UNAVAILABLE, the
//!   decision committed (decision 14.105), and its position not moved. A
//!   store that cannot read its position, or the events between, fails the
//!   call the same way, the events left owed rather than handed out of
//!   order. The caller resends with the same command id; the resend is a
//!   DUPLICATE, and the named projectors are handed the command's events
//!   again (from their positions, if behind) and waited for again;
//! - its run is bounded by the kernel's deadline
//!   ([`Kernel::sync_within`]), timed on the kernel's [`Wait`]: a named
//!   projector still running when it passes fails the call as a failure of
//!   its own would, its cause [`DeadlinePassed`].
//!
//! The projectors not named run as [`Kernel::handle_any`] runs them.

use std::collections::BTreeMap;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{Cover, EventBook, Projection};
use angzarr_router::error::{CodedError, GrpcCode};
use angzarr_router::router::DynProjectorHandler;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use super::error::KernelError;
use super::handle::{Handled, Wait};
use super::registry::Registry;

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
            code: self.code().to_string(),
            extras: [
                ("name".to_string(), self.name.clone()),
                ("message".to_string(), self.message.clone()),
            ]
            .into_iter()
            .collect(),
            grpc: GrpcCode::Internal,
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
    handler: &dyn DynProjectorHandler,
    request: &angzarr_router::cpb::ProjectRequest,
) -> Result<angzarr_router::cpb::ProjectResponse, CodedError> {
    let panicked = |payload: Box<dyn std::any::Any + Send>| {
        ProjectorPanicked {
            name: name.to_string(),
            message: panic_message(payload.as_ref()),
        }
        .coded()
    };
    let mut work = match catch_unwind(AssertUnwindSafe(|| handler.dispatch(request))) {
        Ok(work) => work,
        Err(payload) => return Err(panicked(payload)),
    };
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(poll) => poll,
            Err(payload) => Poll::Ready(Err(panicked(payload))),
        },
    )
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
/// are, the deadline and its timer, what each answered, and the first
/// failure.
pub(crate) struct Waited<'w> {
    names: Vec<String>,
    deadline: Option<Duration>,
    wait: &'w dyn Wait,
    /// Started the first time a named projector does not answer at once.
    timer: Option<BoxFuture<'w, ()>>,
    answered: BTreeMap<String, Projection>,
    failed: Option<KernelError>,
}

impl<'w> Waited<'w> {
    pub(crate) fn new(names: Vec<String>, deadline: Option<Duration>, wait: &'w dyn Wait) -> Self {
        Waited {
            names,
            deadline,
            wait,
            timer: None,
            answered: BTreeMap::new(),
            failed: None,
        }
    }

    /// Whether the call waits for `projector`.
    pub(crate) fn waits_for(&self, projector: &str) -> bool {
        self.names.iter().any(|name| name == projector)
    }

    /// Hand `book` to the named projector `name`, `handler`, and wait for
    /// its answer, within the deadline: whether it answered, its failure
    /// otherwise. Its first answer to a book the call committed (`kept`;
    /// not to a catch-up's) is kept as its projection; its failure, or the
    /// deadline passing, is the call's, and once the call has failed no
    /// named projector runs again: each is answered the call's failure.
    pub(crate) async fn project(
        &mut self,
        name: &str,
        handler: &dyn DynProjectorHandler,
        book: &EventBook,
        kept: bool,
    ) -> Result<(), Report> {
        if let Some(failed) = &self.failed {
            return Err(Report::of(failed));
        }
        let request = angzarr_router::cpb::ProjectRequest {
            events: Some(book.clone()),
        };
        let cover = book.cover.clone().unwrap_or_default();
        let failed = |cause: Report| KernelError::SyncProjectionFailed {
            stream: cover.clone(),
            projector: name.to_string(),
            cause,
        };
        match self
            .within(Box::pin(guarded_dispatch(name, handler, &request)))
            .await
        {
            Some(Ok(response)) if kept => {
                let next_sequence = Some(angzarr_proto::v1::Sequence::at(
                    book.pages
                        .last()
                        .map_or(0, |page| page.plain_sequence() + 1),
                ));
                self.answered
                    .entry(name.to_string())
                    .or_insert_with(|| Projection {
                        cover: book.cover.clone(),
                        projector: name.to_string(),
                        next_sequence,
                        projection: response.projection,
                    });
                Ok(())
            }
            Some(Ok(_caught_up)) => Ok(()),
            Some(Err(error)) => {
                let error = failed(Report::of(&KernelError::Router(error)));
                Err(Report::of(&*self.failed.insert(error)))
            }
            None => {
                let deadline = self.deadline.unwrap_or_default();
                let error = failed(Report::of(&DeadlinePassed { deadline }));
                Err(Report::of(&*self.failed.insert(error)))
            }
        }
    }

    /// The call failed at the named projector `name` over `book`'s stream,
    /// for `cause`, unless it had failed already: a store that could not
    /// say where the projector is, or a book that would not upcast, as
    /// [`Self::project`] keeps the projector's own failure.
    pub(crate) fn fail(&mut self, name: &str, book: &EventBook, cause: Report) {
        self.failed
            .get_or_insert_with(|| KernelError::SyncProjectionFailed {
                stream: book.cover.clone().unwrap_or_default(),
                projector: name.to_string(),
                cause,
            });
    }

    /// `work`'s output, or `None` when the deadline passes first. The
    /// timer is started the first time `work` does not answer at once, and
    /// is never polled again once it has fired (the call has failed).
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
            let timer = timer.get_or_insert_with(|| wait.wait(deadline));
            timer.as_mut().poll(cx).map(|()| None)
        })
        .await
    }

    /// The call's answer: its failure, else each named projector's
    /// projection in the order named; one that was handed nothing (a
    /// decision that recorded no event) names itself and `stream`, and
    /// holds no projection.
    pub(crate) fn finish(mut self, stream: &Cover) -> Result<Vec<Projection>, KernelError> {
        if let Some(failed) = self.failed.take() {
            return Err(failed);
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

#[cfg(test)]
#[path = "sync.test.rs"]
mod tests;
