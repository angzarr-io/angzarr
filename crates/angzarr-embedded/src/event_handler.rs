//! An event handler as the hub runs it, on tasks of its own
//! ([`angzarr_bus::event_hub`]): a registered projector, policy, reactor or
//! process manager.
//!
//! The hub decides which events it gets, in what order, and what waits. What
//! is here is one step of it:
//!
//! - **A failure that may pass** (the business code's own retryable one, an
//!   upcaster or a store that is away) is tried again a few times at once
//!   ([`Settings::on_retryable`](crate::Settings::on_retryable)), and then is
//!   the hub's: the stream is held, marked, and tried again for as long as it
//!   takes. No letter is written.
//! - **Any other** is dead-lettered and follows the handler's failure setting
//!   ([`OnHandlerFailure`](crate::OnHandlerFailure)), an event that does not
//!   decode among them. Where that parks the stream, the letter, the park and
//!   the reason beside the position are one write.
//! - **A stream it is parked on, or any while it is halted**, is not handed
//!   to it. Both are read from the store at each turn.
//! - **While the store takes no writes** (`UNWRITABLE`) no step begins
//!   ([`EventHandler::paused_by`]).
//!
//! A projector that keeps its own position (decision 14.172) is asked for it
//! at each turn, and moves it in its own write; the store holds of it only
//! what it waits on.
//!
//! One event a call, whatever the handler declares.

use std::sync::Arc;

use angzarr_bus::event_hub::{positions_of, Book, Handled, Handler, Positions, StreamKey};
use angzarr_bus::{Anomaly, Failed, Fault, Outcome, Report};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{BoxFuture, Codec, Message, Opaque, Outbox, Page, Park, PositionKey, Write};
use angzarr_proto::v1::{angzarr_dead_letter::Payload, Cover, EventBook, EventPage};
use angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{code, Diagnostic};

use super::check::Sampled;
use super::dead_letter::{self, CallLetters, Cause, Component};
use super::driver::Driver;
use super::error::{class, fault_of, fault_of_kernel, Class, KernelError};
use super::handle::{Kernel, OutboxOwner, Subscribed};
use super::hatch::Projector;
use super::kept::{KeptPositions, OwnPositions};
use super::projector::project_request;
use super::route::Handed;
use super::store::{Stands, Store, StoreError};
use super::sync::guarded_dispatch;
use crate::DiagnosticToWire;

/// What a handler answered a book: a projector's answer, for the caller that
/// waits for it; none from any other handler, and where nothing was handed.
pub type Answered = Option<ProjectResponse>;

/// What an event handler tells its host of ([`EventHandler::telling`]):
/// [`Report::Failed`] and [`Report::Anomaly`].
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
    Reacts(Subscribed),
}

impl<S: Store + Outbox + 'static> EventHandler<S> {
    /// Every event handler `kernel`'s registry holds, over `store`: each to
    /// be started on a hub of its own, under its [`name`](Self::name), with
    /// its [`positions`](Self::positions).
    pub fn all(kernel: &Kernel, store: &Arc<S>) -> Vec<EventHandler<S>> {
        let registry = kernel.registry();
        let policies = registry.all_policies().cloned().map(Subscribed::Policy);
        let managers = registry.all_managers().cloned().map(Subscribed::Manager);
        let reacting = policies.chain(managers).map(|subscribed| {
            let sources = subscribed.owner().sources().to_vec();
            (Receives::Reacts(subscribed), sources)
        });
        let projecting = (registry.projectors().iter()).map(|entry| {
            let projector = Receives::Projector(entry.handler.clone());
            (projector, entry.sources.clone())
        });
        let all = reacting.chain(projecting);
        all.map(|(receives, sources)| EventHandler {
            kernel: kernel.clone(),
            store: Arc::clone(store),
            positions: receives.positions(store),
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

    /// The host told that the handler failed on `stream`, at `sequence`, for
    /// `why`, and `outcome`.
    fn failed(&self, (stream, sequence): (&StreamKey, Option<u64>), why: Fault, outcome: Outcome) {
        let Some(told) = &self.told else {
            return;
        };
        told(&Report::Failed(&Failed {
            subscription: self.name().to_string(),
            stream: stream.cover().clone(),
            sequence,
            cause: why.cause,
            status: why.status,
            outcome,
        }));
    }

    /// The host told that the projector answered `book` applied, and its
    /// position is `mark` still.
    fn unmoved(&self, book: &Book, mark: u64) {
        let Some(told) = &self.told else {
            return;
        };
        told(&Report::Anomaly(&Anomaly {
            subscription: self.name().to_string(),
            stream: book.stream.cover().clone(),
            sequence: book.next().saturating_sub(1),
            mark,
        }));
    }

    /// Its halt gauged as the park marks have it: a run that starts halted is
    /// told of by no letter.
    pub(crate) async fn gauge_halt(&self) -> Result<(), StoreError> {
        let none = CallLetters::new(self.kernel.settings().dead_letters(), None);
        let mut port = self.kernel.port(&*self.store, &none);
        let parked = port.held_streams(self.name(), &self.sources).await?;
        if !parked.is_empty() {
            let halted = self.kernel.halted(self.name(), parked.len());
            (self.kernel.measured_by()).handler_halted(self.name(), halted);
        }
        Ok(())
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

    /// `page` as its bytes, as the application's codec writes them.
    fn encoded(&self, page: &angzarr_ports::Page) -> Result<EventPage, CodedError> {
        let codec: &dyn Codec = self.kernel.registry().decoder().unwrap_or(&Opaque);
        let encoded = page.encoded(codec);
        encoded.map_err(|error| coded_report(&coded_diagnostic::Report::of(&error)))
    }

    /// The position saved past `book`, with nothing else in the write.
    async fn passed(&self, book: &Book, answer: Answered) -> Handled<Answered> {
        let next = book.next();
        self.landed(
            self.positions.save(&[book.mark(next)]).await,
            Handled::To { next, answer },
        )
    }

    /// What a write that came to `wrote` makes of a step that it completes to
    /// `how`.
    fn landed(&self, wrote: Result<(), StoreError>, how: Handled<Answered>) -> Handled<Answered> {
        match wrote {
            Ok(()) => how,
            Err(error) => match error.first() {
                StoreError::PositionMoved { .. } => Handled::Moved,
                _ => Handled::Failed(self.coded(&error)),
            },
        }
    }

    // ------------------------------------------------------- a projector's

    async fn projected(&self, projector: &Projector, book: &Book) -> Handled<Answered> {
        let stream = book.stream.cover();
        let mut pages = Vec::with_capacity(book.pages.len());
        for page in &book.pages {
            match self.encoded(page) {
                Ok(page) => pages.push(page),
                Err(error) => return Handled::Failed(error),
            }
        }
        let catalog = self.kernel.registry().catalog();
        let request = match project_request(catalog, stream, pages, book.next()).await {
            Ok(request) => request,
            Err(error) => return Handled::Failed(coded(&error)),
        };
        let events = request.events.clone().unwrap_or_default();
        // A framework page is handed to nobody, and its sequence counts.
        if events.pages.is_empty() {
            return self.passed(book, None).await;
        }
        let handed = (book.pages.first())
            .map(|page| handed(&events, page))
            .unwrap_or_default();
        if projector.keeper().is_some() {
            // Its business code saves the position itself.
            drop(book.mark(book.next()));
        }
        match self.shortly(projector, &request, (&handed, book)).await {
            Ok(answer) => self.applied(projector, book, answer).await,
            Err((error, true)) => Handled::Failed(error),
            Err((error, false)) => self.given_up(projector, book, (events, error)).await,
        }
    }

    /// `projector` handed `request`, and again after each backoff while it
    /// fails retryably, as often as the settings say: its answer, or its last
    /// failure and whether it may pass.
    async fn shortly(
        &self,
        projector: &Projector,
        request: &ProjectRequest,
        (handed, book): (&Handed, &Book),
    ) -> Result<ProjectResponse, (CodedError, bool)> {
        let retry = self.kernel.retryable();
        let mut retries = 0;
        loop {
            let service = projector.service();
            let at = (handed.clone(), book.left(self.kernel.time().now()));
            let answered = guarded_dispatch(self.name(), service, request, at);
            let error = match answered.await {
                Ok(answer) => return Ok(answer),
                Err(error) => error,
            };
            let may_pass = class(error.code as i32) == Class::BugRetryable;
            if !may_pass || retries >= retry.max_retries {
                return Err((error, may_pass));
            }
            self.kernel.time().backoff(&retry.backoff, retries).await;
            retries += 1;
        }
    }

    /// `projector` applied `book` and answered `answer`. One that keeps its
    /// own position has saved it: nothing is written for it but the end of
    /// its waiting mark, and one that says it applied the book and is not
    /// past it has failed.
    async fn applied(
        &self,
        projector: &Projector,
        book: &Book,
        answer: ProjectResponse,
    ) -> Handled<Answered> {
        if projector.keeper().is_none() {
            return self.passed(book, Some(answer)).await;
        }
        match self.positions.position(&book.stream).await {
            Err(error) => Handled::Failed(self.coded(&error)),
            Ok(at) if at.next < book.next() => {
                self.unmoved(book, at.next);
                Handled::Failed(CodedError::unhandled())
            }
            Ok(at) if at.waiting.is_none() => Handled::To {
                next: book.next(),
                answer: Some(answer),
            },
            Ok(_) => self.passed(book, Some(answer)).await,
        }
    }

    /// `projector`'s failure `error` on `events`, `book`'s, which will not
    /// pass: its letter, which parks the stream at them, and the mark that it
    /// waits there, in one write.
    async fn given_up(
        &self,
        projector: &Projector,
        book: &Book,
        (events, error): (EventBook, CodedError),
    ) -> Handled<Answered> {
        let name = self.name();
        let key = error.key.clone();
        let error = KernelError::Router(error);
        let now = Sampled::at(self.kernel.time()).now;
        let letters = CallLetters::new(self.kernel.settings().dead_letters(), Some(now));
        dead_letter::write(
            &letters,
            Payload::RejectedEvents(events),
            Component::projector(name),
            Cause::Kernel(&error),
        );
        let first = sequence_of(book).unwrap_or(book.next().saturating_sub(1));
        let letters = letters.place(Some((book.stream.cover(), first)));
        let parks: Vec<Park<'_>> = (0..letters.len())
            .map(|letter| Park {
                stream: book.stream.at(),
                letter,
            })
            .collect();
        // One that keeps its own position has no mark of the store's to share
        // its letter's write: the letter first, so that nothing is
        // parked without it.
        let keeps = projector.keeper().is_some();
        let own = [book.parked(&key)];
        let marks: &[_] = if keeps { &[] } else { &own };
        let write = Write {
            marks,
            dead_letters: &letters,
            parks: &parks,
            ..Write::by(name)
        };
        let mut wrote = self.store.write(write).await.map(drop);
        if wrote.is_ok() {
            let why = fault_of_kernel(&error);
            let at = (&book.stream, Some(first));
            self.failed(at, why, Outcome::DeadLettered);
        }
        if keeps && wrote.is_ok() {
            wrote = self.positions.save(&own).await;
        }
        if wrote.is_ok() {
            let none = CallLetters::new(self.kernel.settings().dead_letters(), None);
            let mut port = self.kernel.port(&*self.store, &none);
            self.kernel.alert_halted(&mut port, name).await;
        }
        self.landed(wrote, Handled::Parked)
    }

    // -------------------------------------- a policy's, a process manager's

    async fn reacted(&self, subscribed: &Subscribed, book: &Book) -> Handled<Answered> {
        let next = book.next();
        // One event a call: its parts, if a daemon split it, were stored as
        // one and are read as one.
        let Some(page) = book.pages.first() else {
            return self.passed(book, None).await;
        };
        // A purge's notice is no event a policy is called for.
        if page.is_tombstone() {
            return self.passed(book, None).await;
        }
        let bytes = match self.encoded(page) {
            Ok(bytes) => bytes,
            Err(error) => return Handled::Failed(error),
        };
        let mark = book.mark(next);
        let stands = Stands {
            next: mark.expected,
            unfinished: mark.waiting.is_some(),
        };
        let stream = book.stream.cover();
        let (at, page) = ((stream, stands), (&bytes, typed(page)));
        let step = (Sampled::at(self.kernel.time()), Driver::OnTasks);
        let store = &*self.store;
        let stepped = match subscribed {
            Subscribed::Policy(entry) => {
                (self.kernel.react_served(store, entry, at, page, step)).await
            }
            Subscribed::Manager(entry) => {
                (self.kernel.manage_served(store, entry, at, page, step)).await
            }
        };
        let Err(failure) = stepped else {
            return Handled::To { next, answer: None };
        };
        let why = fault_of(&failure);
        let error = coded_fault(&why);
        let (how, outcome) = match self.left(&book.stream, next).await {
            Ok(Some(Handled::Parked)) => (Handled::Parked, Outcome::DeadLettered),
            Ok(Some(past)) => (past, Outcome::Passed),
            // The hub tells of what it holds.
            Ok(None) => return Handled::Failed(error),
            Err(unread) => return Handled::Failed(self.coded(&unread)),
        };
        self.failed((&book.stream, sequence_of(book)), why, outcome);
        how
    }

    /// How a step that failed left `stream`, if it saved anything: past the
    /// event, the failure being an output's; or parked by its letter.
    async fn left(
        &self,
        stream: &StreamKey,
        next: u64,
    ) -> Result<Option<Handled<Answered>>, StoreError> {
        let (handler, stream) = (self.name(), stream.at());
        let at = self.store.position(PositionKey { handler, stream }).await?;
        if at.next >= next {
            return Ok(Some(Handled::To { next, answer: None }));
        }
        let Some(letters) = self.store.letter_reads() else {
            return Ok(None);
        };
        let parked = angzarr_ports::parked(letters, handler, stream).await?;
        Ok(parked.then_some(Handled::Parked))
    }

    /// Send what it left owed in the outbox before this run: a crash between
    /// a step's write and its outputs' delivery. A projector owes nothing.
    ///
    /// # Errors
    ///
    /// A store failure, or an upcaster that could not be reached: what needed
    /// it stays owed.
    pub async fn send_owed(&self) -> Result<(), KernelError> {
        match self.receives.owner() {
            Some(owner) => {
                let sampled = Sampled::at(self.kernel.time());
                self.kernel.relay_served(&*self.store, owner, sampled).await
            }
            None => Ok(()),
        }
    }
}

impl Receives {
    fn owner(&self) -> Option<OutboxOwner<'_>> {
        match self {
            Receives::Projector(_) => None,
            Receives::Reacts(subscribed) => Some(subscribed.owner()),
        }
    }

    fn name(&self) -> &str {
        match self {
            Receives::Projector(projector) => projector.name(),
            Receives::Reacts(subscribed) => subscribed.owner().name(),
        }
    }

    /// Where it stands: in `store`, or, for a projector that keeps its own
    /// position, with it.
    fn positions<S: Store + 'static>(&self, store: &Arc<S>) -> Arc<dyn Positions> {
        let kept = match self {
            Receives::Projector(projector) => KeptPositions::of(projector.clone()),
            Receives::Reacts(_) => None,
        };
        match kept {
            Some(kept) => Arc::new(OwnPositions::new(kept, Arc::clone(store))),
            None => positions_of(Arc::clone(store), self.name()),
        }
    }
}

impl<S: Store + Outbox + 'static> Handler for EventHandler<S> {
    type Answer = Answered;

    fn wants(&self, stream: &Cover) -> bool {
        self.sources.contains(&stream.aggregate)
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        // No letter is being replayed here, so where it stands is not asked.
        let stopped = (self.kernel).stopped(&*self.store, self.name(), stream.cover(), 0);
        Box::pin(stopped)
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<Answered>> {
        Box::pin(async move {
            if let Err(full) = self.writable().await {
                return Handled::Failed(self.coded(&full));
            }
            match &self.receives {
                Receives::Projector(projector) => self.projected(projector, &book).await,
                Receives::Reacts(subscribed) => self.reacted(subscribed, &book).await,
            }
        })
    }

    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError) {
        let why = fault_of_kernel(&KernelError::Router(error.clone()));
        self.failed((stream, next), why, Outcome::Held);
    }

    /// A projector declared to keep its position that has no call about it is
    /// a bug, naming the call: no database is away.
    fn coded(&self, error: &StoreError) -> CodedError {
        super::kept::missing_of(error).unwrap_or_else(|| coded(&KernelError::Store(error.clone())))
    }
}

/// The sequence of `book`'s first event.
fn sequence_of(book: &Book) -> Option<u64> {
    book.pages.first().map(|page| page.plain_sequence())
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

/// `error` as a coordinator answers it, else under its own code.
fn coded(error: &KernelError) -> CodedError {
    let own = || coded_fault(&fault_of_kernel(error));
    error.as_coded().unwrap_or_else(own)
}

/// `fault`, its reason under its status.
fn coded_fault(fault: &Fault) -> CodedError {
    let status = fault.status.unwrap_or(Code::Internal);
    CodedError::from_diagnostic(status, &fault.cause.to_wire())
}

/// `report`, no status of whose is known.
fn coded_report(report: &coded_diagnostic::Report) -> CodedError {
    CodedError::from_diagnostic(Code::Internal, &report.to_wire())
}

/// `page`'s event, if it is in memory: none where it is carried as its
/// bytes, which its handler decodes.
fn typed(page: &Page) -> Option<&Message> {
    page.event().filter(|event| event.as_opaque().is_none())
}

/// What of `book` (`page`, upcast) a projector is handed in memory: each
/// part of the page whose payload is still the type it was carried as.
fn handed(book: &EventBook, page: &Page) -> Handed {
    let mut handed = Handed::default();
    let Some(event) = typed(page) else {
        return handed;
    };
    for part in &book.pages {
        let at = part.sequence.unwrap_or_default();
        let same =
            angzarr_router::page_event(part).is_some_and(|any| any.type_url == event.type_url());
        if same && at.sequence == page.plain_sequence() {
            handed.push(&at, event.clone());
        }
    }
    handed
}

#[cfg(test)]
#[path = "event_handler.test.rs"]
pub(crate) mod tests;
