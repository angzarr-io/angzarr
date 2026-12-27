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
//!   that dead letter, and is handed nothing of any stream ([`super::suspension`]).
//!   The host is told of it apart, once.
//! - **What the handler needs being away** (the store, its logic, an upcaster) is no
//!   failure of the event: the hub holds the stream and goes on by itself, for
//!   as long as it takes. No dead letter is written, and the host is told each time.
//! - **An event whose handling runs past its limit** is the dead letter at once.
//!   While the call that was given up still runs, the handler is handed nothing of
//!   the stream, and whoever has it looked at again is told so. A caller's own
//!   deadline ends his wait alone.
//! - **While the store takes no writes** (`UNWRITABLE`) no step begins
//!   ([`EventHandler::paused_by`]), and one that it kept from being saved is
//!   made again as soon as it takes them. Who waits for the handler's answer is
//!   told of the failure meanwhile ([`EventHandler::unsaved`]).
//!
//! One event a call, whatever the handler declares.

use std::pin::pin;
use std::sync::Arc;

use angzarr_bus::event_hub::{
    positions_of, Book, Called, Handled, Handler, Positions, StreamKey, Turned,
};
use angzarr_bus::{Failed, Outcome, Report};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{tombstone, BoxFuture, FailedEvent, Purge, Write};
use angzarr_proto::v1::{AngzarrReason, ComponentKind, Cover, EventPage};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{code, Diagnostic};

use futures_util::future::{select, Either};

use super::attempts::{Attempts, Ended, Tried};
use super::disk_waits::{DiskWaits, Found};
use super::error::{fault_of_kernel, on_write, KernelError};
use super::handle::{Kernel, Reacted};
use super::hatch::Projector;
use super::log;
use super::observed::damaged;
use super::projector::project_request;
use super::registry::PolicyEntry;
use super::route;
use super::start_time::StartTime;
use super::store::{Store, StoreError};
use super::suspension;
use super::sync::Told;
use super::watched::watched;
use crate::DiagnosticToWire;

/// What a handler answered a book, for the caller that waits for it.
#[derive(Clone, Debug, PartialEq)]
pub enum Answered {
    /// A projector's: it has projected them.
    Projected,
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
    /// Where it begins a stream that is new to it, if its host gave it a start time.
    start: Option<Arc<StartTime>>,
    conditions: Option<RuntimeConditions>,
    /// Its steps that wait for the store to take writes.
    waits: DiskWaits,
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
        all.map(|(receives, sources)| {
            let kept = positions_of(Arc::clone(store), receives.name());
            let from = match &receives {
                Receives::Projector(_) => None,
                Receives::Reacts(policy) => kernel.settings().start_time(policy.name()),
            };
            let start = from.map(|from| Arc::new(StartTime::new(from, Arc::clone(&kept))));
            EventHandler {
                kernel: kernel.clone(),
                store: Arc::clone(store),
                positions: match &start {
                    Some(start) => Arc::clone(start) as Arc<dyn Positions>,
                    None => kept,
                },
                start,
                receives,
                sources,
                conditions: None,
                waits: DiskWaits::default(),
                told: None,
            }
        })
        .collect()
    }

    /// It, beginning no step while `conditions` hold UNWRITABLE for its store, by
    /// the store's name (`health.md` §4). Once they hold STOPPING too, a step that waits for them has
    /// failed: a stop waits for no disk. STORE_DAMAGED is set there, and alerted, at
    /// each attempt that finds an event absent though the store has a later one.
    #[must_use]
    pub fn paused_by(self, conditions: RuntimeConditions) -> EventHandler<S> {
        EventHandler {
            conditions: Some(conditions),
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

    /// Resolves once nothing pauses the step on `stream`
    /// ([`Self::paused_by`]), or a caller's write has landed
    /// ([`Self::unsaved`]): an error where the runtime stops first. `met` is what
    /// the step failed on, if it was tried.
    async fn writable(
        &self,
        stream: &StreamKey,
        met: Option<&CodedError>,
    ) -> Result<(), StoreError> {
        use crate::v1::RuntimeCondition::{Stopping, Unwritable};
        let Some(conditions) = &self.conditions else {
            return Ok(());
        };
        let mut wait = None;
        loop {
            let seen = conditions.version();
            if !conditions.holds_for(Unwritable, self.store.name()) {
                return Ok(());
            }
            if conditions.holds(Stopping) {
                let cause = angzarr_ports::Cause::new(StoppedUnwritable.code(), []);
                return Err(StoreError::unwritable(cause));
            }
            let wait = wait.get_or_insert_with(|| self.waits.begin(stream, met));
            let changed = pin!(conditions.changed(seen));
            if let Either::Left(_) = select(pin!(wait.let_go()), changed).await {
                return Ok(());
            }
        }
    }

    /// What a call for `stream`'s events below `head` came to, that would wait for
    /// the store to take writes: one of `places` steps at once, or none, begins
    /// for it. Pending while nothing of it waits for that.
    ///
    /// The step's own failure answers it. One that waits untried is attempted
    /// first, by a test write ([`angzarr_ports::EventStore::probe`]): the handler
    /// is handed nothing while the disk is full. If it lands, the steps go on.
    pub(crate) async fn unsaved(
        &self,
        stream: &StreamKey,
        head: u64,
        places: usize,
    ) -> Called<Answered> {
        let since = self.waits.begun();
        let error = loop {
            let error = match self.waits.found(stream, places, since).await {
                Found::Failed(error) => error,
                Found::Untried => match self.store.probe().await {
                    Ok(()) => {
                        self.waits.let_go();
                        continue;
                    }
                    Err(error) => self.coded(&error),
                },
            };
            break error;
        };
        let turned = match self.positions.position(stream).await {
            Ok(next) if head <= next => Turned::To { next },
            _ => Turned::Away(error),
        };
        let answer = None;
        Called { turned, answer }
    }

    /// Whether the store's medium refused what a step met `error` at, and still
    /// does ([`Self::paused_by`]).
    fn refused(&self, error: &CodedError) -> bool {
        let unwritable = crate::v1::RuntimeCondition::Unwritable;
        let refuses =
            |conditions: &RuntimeConditions| conditions.holds_for(unwritable, self.store.name());
        error.key == AngzarrReason::StoreUnavailable.as_str_name()
            && self.conditions.as_ref().is_some_and(refuses)
    }

    /// The step on `page`, which its store's medium refused to save, made again
    /// with the first write that lands, whoever makes it, and not at its next
    /// delay. What was refused may have landed: the position says.
    async fn once_writable(
        &self,
        book: &Book,
        page: &EventPage,
        (error, tries): (CodedError, u32),
    ) -> Handled<Answered> {
        self.held(&book.stream, Some(page.plain_sequence()), &error, tries);
        match self.writable(&book.stream, Some(&error)).await {
            Ok(()) => Handled::Moved,
            Err(stopped) => Handled::Away(self.coded(&stopped), 1),
        }
    }

    /// Whether the handler begins `stream` after `page`, which it is not handed: the
    /// next turn finds it there ([`StartTime::passes`]).
    async fn passes(&self, stream: &StreamKey, page: &EventPage) -> Result<bool, StoreError> {
        match &self.start {
            Some(start) => start.passes(&*self.store, stream, page).await,
            None => Ok(false),
        }
    }

    /// The step on `page` of `book`'s stream, the handler's next, and its one
    /// write: its position past the event, or the event's dead letter.
    async fn stepped(&self, book: &Book, page: &EventPage) -> Handled<Answered> {
        let attempts = Attempts {
            kernel: &self.kernel,
            handler: self.name(),
            stream: book.stream.cover(),
            sequence: page.plain_sequence(),
            told: self.told.as_ref(),
        };
        let stepped = match &self.receives {
            Receives::Projector(projector) => {
                self.projected(projector, book, page, &attempts).await
            }
            Receives::Reacts(policy) => match self.reacted(policy, book, page, &attempts).await {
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
                    let answer = match tombstone::is(page) {
                        true => Answered::Deleted,
                        false => answer,
                    };
                    if answer == Answered::Projected {
                        self.told_projected(book.stream.cover(), page);
                    }
                    return Handled::To { next, answer };
                }
            },
        };
        match ended {
            Ended::Away(tried) => Handled::Away(coded(&tried.error), tried.tries.get()),
            Ended::Failed(tried) => self.given_up(book, page, (&attempts, *tried)).await,
        }
    }

    /// The synchronous calls that wait for what the projector makes of `stream`'s
    /// event `page` are told that it is done.
    fn told_projected(&self, stream: &Cover, page: &EventPage) {
        for call in (self.kernel.memory()).hearers(self.name(), stream, page) {
            call.hear(self.name(), page.plain_sequence(), Told::default());
        }
    }

    /// What `book` comes to while the call that left its event `page` a dead letter
    /// still runs: nothing is tried, and nothing is written.
    fn held_by_a_call(&self, book: &Book, page: &EventPage) -> Option<Handled<Answered>> {
        let watch = self.kernel.watch(self.name())?;
        let runs = watch.has_letter(book.stream.cover(), page.plain_sequence())?;
        Some(match book.mark(book.next()) {
            Some(_) => Handled::Stopped(runs),
            None => Handled::Moved,
        })
    }

    /// The position saved past `book`, with nothing else in the write: false
    /// where another instance moved it first, or `book`'s stream was deleted.
    async fn passed(&self, book: &Book) -> Result<bool, KernelError> {
        let Some(mark) = book.mark(book.next()) else {
            return Ok(false);
        };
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

    /// The event `stored`, `book`'s, its tries `tried` over: its dead letter, the
    /// position staying at it, the handler suspended if that is one too many,
    /// and the host told of each once.
    async fn given_up(
        &self,
        book: &Book,
        stored: &EventPage,
        (attempts, tried): (&Attempts<'_>, Tried),
    ) -> Handled<Answered> {
        // The hub was told that the event is deleted: the store refuses its dead letter,
        // which is logged as any write refused is.
        let mark = book.mark(book.next());
        let position = mark.map_or(attempts.sequence, |mark| match &self.start {
            Some(start) => start.expected(&mark),
            None => mark.expected,
        });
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
            passes: tried.passes,
        };
        let write = Write {
            failure: Some(failure),
            ..Write::by(self.name())
        };
        match self.store.write(write).await {
            Ok(written) => {
                if let Some(watch) = self.kernel.watch(self.name()) {
                    watch.letter_kept(attempts.stream, attempts.sequence);
                }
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
        stored: &EventPage,
        attempts: &Attempts<'_>,
    ) -> Result<Answered, Ended> {
        let catalog = self.kernel.registry().catalog();
        let project = || async move {
            let pages = vec![stored.clone()];
            let request = project_request(catalog, attempts.stream, pages, book.next()).await?;
            if (request.events.as_ref()).is_none_or(|book| book.pages.is_empty()) {
                return Ok(Answered::Nothing);
            }
            let service = Arc::clone(projector.service());
            let work = move || async move { service.project(&request, Deadline::NONE).await };
            let watch = self.kernel.watch(projector.name());
            let answered = watched(watch, attempts.stream, work).await;
            (answered.map(|_| Answered::Projected))
                .map_err(|error| KernelError::Router(route::from_handler(error)))
        };
        attempts.trying(project).await
    }

    /// `policy`'s step on `stored`, `book`'s, but for its write.
    async fn reacted(
        &self,
        policy: &PolicyEntry,
        book: &Book,
        stored: &EventPage,
        attempts: &Attempts<'_>,
    ) -> Result<Reacted, Ended> {
        let now = self.kernel.time().now();
        let at = (attempts.stream, stored);
        let step = (now, attempts, book.may_be_again());
        let step = (self.kernel).react_served(&*self.store, policy, at, step);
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
            if let Err(full) = self.writable(&book.stream, None).await {
                return Handled::Away(self.coded(&full), 1);
            }
            // One event a call.
            let Some(page) = book.pages.first() else {
                return Handled::Moved;
            };
            match self.passes(&book.stream, page).await {
                Ok(false) => {}
                Ok(true) => return Handled::Moved,
                Err(error) => return Handled::Away(self.coded(&error), 1),
            }
            book.begun();
            if let Some(held) = self.held_by_a_call(&book, page) {
                return held;
            }
            let stepped = self.stepped(&book, page).await;
            if !matches!(stepped, Handled::Away(..)) {
                (self.kernel.memory()).forget_tried(self.name(), book.stream.cover());
            }
            match stepped {
                Handled::Away(error, tries) if self.refused(&error) => {
                    self.once_writable(&book, page, (error, tries)).await
                }
                handled => handled,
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
        if let (StoreError::Damaged { cause }, Some(conditions)) = (error, &self.conditions) {
            if cause.code == LOST_EVENT {
                damaged(conditions, self.store.name(), error);
            }
        }
        coded(&KernelError::Store(error.clone()))
    }
}

/// The cause that the hub gives a store that lost an event ([`Handler::coded`]).
/// Every other damage is met by a call of the store's, which reports it.
const LOST_EVENT: &str = "angzarr-bus-predecessor-missing";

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

#[cfg(test)]
#[path = "event_handler.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "hangs.test.rs"]
mod hangs_tests;
