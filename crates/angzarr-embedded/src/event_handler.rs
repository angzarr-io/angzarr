//! An event handler as the hub runs it, on tasks of its own
//! ([`angzarr_bus::event_hub`]): a registered projector, policy or
//! reactor.
//!
//! The hub decides which events it gets, in what order, and what waits. What
//! is here is one step of it:
//!
//! - **An event that fails** is tried a few times ([`Attempts`]), its handler's
//!   own call as a message's target, and is then the dead letter: kept with its
//!   reasons, the position before it, in one write. The host is told once. The
//!   handler is handed nothing of the stream until something has the stream
//!   looked at again, and then the same event first; every other stream goes
//!   on.
//! - **A handler stopped so on too many streams** is suspended by the write of
//!   that letter, and is handed nothing of any stream ([`super::suspension`]).
//!   The host is told of it apart, once.
//! - **What the handler needs being away** (the store, an upcaster) is no
//!   failure of the event: the hub holds the stream and goes on by itself, for
//!   as long as it takes. No letter is written, and the host is told each time.
//! - **While the store takes no writes** (`UNWRITABLE`) no step begins
//!   ([`EventHandler::paused_by`]).
//!
//! One event a call, whatever the handler declares.

use std::sync::Arc;

use angzarr_bus::event_hub::{positions_of, Book, Handled, Handler, Positions, StreamKey};
use angzarr_bus::{Failed, Outcome, Report};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{
    tombstone, BoxFuture, Codec, FailedEvent, Message, Opaque, Page, Purge, Write,
};
use angzarr_proto::v1::{ComponentKind, Cover, EventBook, EventPage};
use angzarr_router::cpb::ProjectResponse;
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{code, Diagnostic};

use super::attempts::{Attempts, Ended, Tried};
use super::check::Sampled;
use super::error::{fault_of_kernel, on_write, KernelError};
use super::handle::{Kernel, Reacted};
use super::hatch::Projector;
use super::log;
use super::projector::project_request;
use super::registry::PolicyEntry;
use super::route::{self, Handed};
use super::store::{Store, StoreError};
use super::suspension;
use crate::DiagnosticToWire;

/// What a handler answered a book, for the caller that waits for it.
#[derive(Clone, Debug, PartialEq)]
pub enum Answered {
    /// A projector's answer.
    Projected(ProjectResponse),
    /// The stream was deleted, and the delete is what it was handed: no event
    /// that was recorded before it (ruling 431).
    Deleted,
    /// Any other handler's, and a projector's that was handed nothing.
    Nothing,
}

/// What an event handler tells its host of ([`EventHandler::telling`]):
/// each event that failed, and that it is suspended.
pub type Telling = Arc<dyn Fn(&Report<'_>) + Send + Sync>;

/// See the module.
pub struct EventHandler<S> {
    kernel: Kernel,
    store: Arc<S>,
    receives: Receives,
    sources: Vec<String>,
    positions: Arc<dyn Positions>,
    unwritable: Option<RuntimeConditions>,
    told: Option<Telling>,
}

/// What it runs.
enum Receives {
    Projector(Projector),
    Reacts(PolicyEntry),
}

impl<S: Store + Purge + 'static> EventHandler<S> {
    /// Every event handler `kernel`'s registry holds, over `store`: each to
    /// be started on a hub of its own, under its [`name`](Self::name), with
    /// its [`positions`](Self::positions).
    pub fn all(kernel: &Kernel, store: &Arc<S>) -> Vec<EventHandler<S>> {
        let registry = kernel.registry();
        let reacting = registry.all_policies().map(|policy| {
            let sources = policy.sources().to_vec();
            (Receives::Reacts(policy.clone()), sources)
        });
        let projecting = (registry.projectors().iter()).map(|entry| {
            let projector = Receives::Projector(entry.handler.clone());
            (projector, entry.sources.clone())
        });
        let all = reacting.chain(projecting);
        all.map(|(receives, sources)| EventHandler {
            kernel: kernel.clone(),
            store: Arc::clone(store),
            positions: positions_of(Arc::clone(store), receives.name()),
            receives,
            sources,
            unwritable: None,
            told: None,
        })
        .collect()
    }

    /// It, beginning no step while `conditions` hold UNWRITABLE (`health.md`
    /// §4). Once they hold STOPPING too, a step that waits for them has
    /// failed: a stop waits for no disk.
    #[must_use]
    pub fn paused_by(self, conditions: RuntimeConditions) -> EventHandler<S> {
        EventHandler {
            unwritable: Some(conditions),
            ..self
        }
    }

    /// It, telling `told` of each attempt that failed, and what became of it.
    #[must_use]
    pub fn telling(self, told: Telling) -> EventHandler<S> {
        EventHandler {
            told: Some(told),
            ..self
        }
    }

    /// Its registered name.
    pub fn name(&self) -> &str {
        self.receives.name()
    }

    /// The aggregates whose events it handles.
    pub fn sources(&self) -> &[String] {
        &self.sources
    }

    /// Where it stands on each stream.
    pub fn positions(&self) -> Arc<dyn Positions> {
        Arc::clone(&self.positions)
    }

    /// Resolves once nothing pauses a step ([`Self::paused_by`]): an error
    /// where the runtime stops first.
    async fn writable(&self) -> Result<(), StoreError> {
        use crate::v1::RuntimeCondition::{Stopping, Unwritable};
        let Some(conditions) = &self.unwritable else {
            return Ok(());
        };
        loop {
            let seen = conditions.version();
            if !conditions.holds(Unwritable) {
                return Ok(());
            }
            if conditions.holds(Stopping) {
                let cause = angzarr_ports::Cause::new(StoppedUnwritable.code(), []);
                return Err(StoreError::unwritable(cause));
            }
            conditions.changed(seen).await;
        }
    }

    /// `page` of `stream` as it is stored: as the application's codec writes it,
    /// or, one held in memory that the codec does not write, as the store has
    /// it.
    async fn stored(&self, stream: &StreamKey, page: &Page) -> Result<EventPage, StoreError> {
        let codec: &dyn Codec = self.kernel.registry().decoder().unwrap_or(&Opaque);
        if let Ok(stored) = page.encoded(codec) {
            return Ok(stored);
        }
        let at = page.plain_sequence();
        let read = self.store.read(stream.at(), at, Some(at + 1)).await?;
        let missing = StoreError::Discontinuous {
            stream: Box::new(stream.cover().clone()),
            expected: at,
            found: read.next_sequence,
        };
        read.pages.into_iter().next().ok_or(missing)
    }

    /// The step on `page` of `book`'s stream, the handler's next, and its one
    /// write: its position past the event, or the event's letter.
    async fn stepped(&self, book: &Book, page: &Page) -> Handled<Answered> {
        let stored = match self.stored(&book.stream, page).await {
            Ok(stored) => stored,
            Err(error) => return Handled::Away(self.coded(&error), 1),
        };
        let attempts = Attempts {
            kernel: &self.kernel,
            handler: self.name(),
            stream: book.stream.cover(),
            sequence: page.plain_sequence(),
            told: self.told.as_ref(),
        };
        let at = (&stored, typed(page));
        let stepped = match &self.receives {
            Receives::Projector(projector) => self.projected(projector, book, at, &attempts).await,
            Receives::Reacts(policy) => match self.reacted(policy, at, &attempts).await {
                Ok(Reacted::Deleted) => return Handled::Moved,
                Ok(Reacted::Sent) => Ok(Answered::Nothing),
                Err(ended) => Err(ended),
            },
        };
        // The one thing left of the step that did all else.
        let ended = match stepped {
            Err(ended) => ended,
            Ok(answer) => match attempts.trying(|| self.passed(book)).await {
                Err(ended) => ended,
                Ok(false) => return Handled::Moved,
                Ok(true) => {
                    let next = book.next();
                    let answer = match tombstone::is(&stored) {
                        true => Answered::Deleted,
                        false => answer,
                    };
                    return Handled::To { next, answer };
                }
            },
        };
        match ended {
            Ended::Away(tried) => Handled::Away(coded(&tried.error), tried.tries.get()),
            Ended::Failed(tried) => self.given_up(book, &stored, (&attempts, *tried)).await,
        }
    }

    /// The position saved past `book`, with nothing else in the write: false
    /// where another instance moved it first, or `book`'s stream was deleted.
    async fn passed(&self, book: &Book) -> Result<bool, KernelError> {
        let mark = book.mark(book.next());
        // The hub was told of the delete.
        if mark.expected >= mark.next {
            return Ok(false);
        }
        match self.positions.save(&[mark]).await {
            Ok(()) => Ok(true),
            Err(error) if self.moved(&error, book.next()) => Ok(false),
            Err(error) => Err(on_write(self.name(), book.stream.cover(), error)),
        }
    }

    /// Whether `error` says that another instance moved the position a write
    /// for the events below `next` expected, which is told.
    fn moved(&self, error: &StoreError, next: u64) -> bool {
        if !matches!(error.first(), StoreError::PositionMoved { .. }) {
            return false;
        }
        let lost = match error.covers_mark(next) {
            true => log::Lost::Covered,
            false => log::Lost::Rerun,
        };
        log::contention(self.name(), error, lost);
        true
    }

    /// The event `stored`, `book`'s, its tries `tried` over: its letter, the
    /// position staying at it, the handler suspended if that is one too many,
    /// and the host told of each once.
    async fn given_up(
        &self,
        book: &Book,
        stored: &EventPage,
        (attempts, tried): (&Attempts<'_>, Tried),
    ) -> Handled<Answered> {
        // Where the hub was told of the delete, the mark's position is none at all.
        // The store is then to refuse the letter, and that is logged, so it is
        // written where the handler stands: at its event. A handler given a delete
        // may stand before it.
        let position = book.mark(book.next()).expected.min(attempts.sequence);
        // Told of a delete, a handler that cannot forget the stream is not one
        // that cannot handle its events.
        let counts = tried.counts && !tombstone::is(stored);
        let failure = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: self.receives.kind(),
            event: stored,
            tries: tried.tries,
            first: &tried.first,
            latest: &tried.latest,
            counts: counts.then(|| self.kernel.settings().suspended_after()),
        };
        let write = Write {
            failure: Some(failure),
            ..Write::by(self.name())
        };
        match self.store.write(write).await {
            Ok(written) => {
                attempts.tell(&tried.error, Outcome::DeadLettered);
                if let (true, Some(told)) = (written.suspended, &self.told) {
                    let subscription = self.name();
                    told(&Report::Suspended { subscription });
                }
                Handled::Stopped(coded(&tried.error))
            }
            Err(error) if self.moved(&error, book.next()) => Handled::Moved,
            Err(error) => Handled::Away(self.coded(&error), tried.tries.get()),
        }
    }

    /// `projector` handed `stored`, tried a few times: its answer; none, it was
    /// not asked: a framework page is handed to nobody, and its sequence
    /// counts.
    async fn projected(
        &self,
        projector: &Projector,
        book: &Book,
        (stored, typed): (&EventPage, Option<&Message>),
        attempts: &Attempts<'_>,
    ) -> Result<Answered, Ended> {
        let catalog = self.kernel.registry().catalog();
        let project = || async move {
            let pages = vec![stored.clone()];
            let request = project_request(catalog, attempts.stream, pages, book.next()).await?;
            let events = request
                .events
                .as_ref()
                .filter(|book| !book.pages.is_empty());
            let Some(events) = events else {
                return Ok(Answered::Nothing);
            };
            let left = book.left(self.kernel.time().now());
            let handed = handed(events, (attempts.sequence, typed));
            let work = || route::handing(handed, || projector.service().project(&request, left));
            let answered = route::guarded(work).await;
            (answered.map(Answered::Projected))
                .map_err(|error| KernelError::Router(route::from_handler(error)))
        };
        attempts.trying(project).await
    }

    /// `policy`'s step on `stored`, but for its write.
    async fn reacted(
        &self,
        policy: &PolicyEntry,
        (stored, typed): (&EventPage, Option<&Message>),
        attempts: &Attempts<'_>,
    ) -> Result<Reacted, Ended> {
        let sampled = Sampled::at(self.kernel.time());
        let at = (attempts.stream, stored, typed);
        let step = (self.kernel).react_served(&*self.store, policy, at, (&sampled, attempts));
        step.await
    }
}

impl Receives {
    fn name(&self) -> &str {
        match self {
            Receives::Projector(projector) => projector.name(),
            Receives::Reacts(policy) => policy.name(),
        }
    }

    fn kind(&self) -> ComponentKind {
        match self {
            Receives::Projector(_) => ComponentKind::Projector,
            Receives::Reacts(policy) => policy.kind,
        }
    }
}

impl<S: Store + Purge + 'static> Handler for EventHandler<S> {
    type Answer = Answered;

    fn wants(&self, stream: &Cover) -> bool {
        self.sources.contains(&stream.aggregate)
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(suspension::holds(&*self.store, self.name(), stream.at()))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<Answered>> {
        Box::pin(async move {
            if let Err(full) = self.writable().await {
                return Handled::Away(self.coded(&full), 1);
            }
            // One event a call.
            match book.pages.first() {
                Some(page) => self.stepped(&book, page).await,
                None => Handled::Moved,
            }
        })
    }

    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError, failures: u32) {
        let Some(told) = &self.told else {
            return;
        };
        let why = fault_of_kernel(&KernelError::Router(error.clone()));
        told(&Report::Failed(&Failed {
            subscription: self.name().to_string(),
            stream: stream.cover().clone(),
            sequence: next,
            cause: why.cause,
            status: why.status,
            // The few quick tries first.
            outcome: Outcome::Held {
                alert: failures > self.kernel.retryable().max_retries,
            },
        }));
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        coded(&KernelError::Store(error.clone()))
    }
}

/// Why a step that waited for its store to take writes again did not begin:
/// the runtime stopped first.
#[derive(Debug)]
pub(crate) struct StoppedUnwritable;

impl std::fmt::Display for StoppedUnwritable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for StoppedUnwritable {
    fn code(&self) -> &str {
        code!("stopped-unwritable")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
    }
}

/// `error` as a coordinator answers it, else its reason under its status.
pub(crate) fn coded(error: &KernelError) -> CodedError {
    error.as_coded().unwrap_or_else(|| {
        let fault = fault_of_kernel(error);
        CodedError::from_diagnostic(
            fault.status.unwrap_or(Code::Internal),
            &fault.cause.to_wire(),
        )
    })
}

/// `page`'s event, if it is in memory: none where it is carried as its
/// bytes, which its handler decodes.
fn typed(page: &Page) -> Option<&Message> {
    page.event().filter(|event| event.as_opaque().is_none())
}

/// What of `book` (the event `sequence`, upcast) a projector is handed in
/// memory: `event`, its payload, where it is still the type it was carried as.
fn handed(book: &EventBook, (sequence, event): (u64, Option<&Message>)) -> Handed {
    let mut handed = Handed::default();
    let Some(event) = event else {
        return handed;
    };
    for upcast in &book.pages {
        let at = upcast.sequence.unwrap_or_default();
        let same =
            angzarr_router::page_event(upcast).is_some_and(|any| any.type_url == event.type_url());
        if same && at.sequence == sequence {
            handed.push(&at, event.clone());
        }
    }
    handed
}

#[cfg(test)]
#[path = "event_handler.test.rs"]
pub(crate) mod tests;
