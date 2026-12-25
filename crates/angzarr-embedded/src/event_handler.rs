//! An event handler as the hub runs it, on tasks of its own
//! ([`angzarr_bus::event_hub`]): a registered projector, policy or
//! reactor.
//!
//! The hub decides which events it gets, in what order, and what waits. What
//! is here is one step of it:
//!
//! - **A failure that may pass** (the business code's own retryable one, an
//!   upcaster or a store that is away) is tried again a few times at once
//!   ([`Settings::on_retryable`](crate::Settings::on_retryable)), and then is
//!   the hub's: the stream is held, marked, and tried again for as long as it
//!   takes. No letter is written.
//! - **A message's target that does not answer it** is the hub's too, whatever
//!   its failure: nothing of the event counts as handled before every message
//!   it led to is answered, and the mark names the target.
//! - **Any other** is dead-lettered and follows the handler's failure setting
//!   ([`OnHandlerFailure`](crate::OnHandlerFailure)), an event that does not
//!   decode among them. Where that parks the stream, the letter, the park and
//!   the reason beside the position are one write.
//! - **A stream it is parked on, or any while it is halted**, is not handed
//!   to it. Both are read from the store at each turn.
//! - **While the store takes no writes** (`UNWRITABLE`) no step begins
//!   ([`EventHandler::paused_by`]).
//!
//! One event a call, whatever the handler declares.

use std::convert::Infallible;
use std::sync::Arc;

use angzarr_bus::event_hub::{positions_of, Book, Handled, Handler, Positions, StreamKey};
use angzarr_bus::{Failed, Fault, Outcome, Report};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{BoxFuture, Codec, Message, Opaque, Page, Park, PositionKey, Write};
use angzarr_proto::v1::{angzarr_dead_letter::Payload, Cover, EventBook, EventPage};
use angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_router::error::{Code, CodedError};
use coded_diagnostic::{code, Diagnostic};

use super::check::Sampled;
use super::dead_letter::{self, CallLetters, Cause, Component};
use super::driver::Driver;
use super::error::{class, fault_of, fault_of_kernel, Class, Failure, KernelError};
use super::handle::{Kernel, Weighed as _};
use super::hatch::Projector;
use super::projector::project_request;
use super::registry::PolicyEntry;
use super::route::Handed;
use super::store::{Stands, Store, StoreError};
use super::sync::guarded_dispatch;
use crate::DiagnosticToWire;

/// What a handler answered a book: a projector's answer, for the caller that
/// waits for it; none from any other handler, and where nothing was handed.
pub type Answered = Option<ProjectResponse>;

/// What an event handler tells its host of ([`EventHandler::telling`]):
/// [`Report::Failed`].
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

impl<S: Store + 'static> EventHandler<S> {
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
        match self.shortly(projector, &request, (&handed, book)).await {
            Ok(answer) => self.passed(book, Some(answer)).await,
            Err((error, true)) => Handled::Failed(error),
            Err((error, false)) => self.given_up(book, (events, error)).await,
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

    /// The projector's failure `error` on `events`, `book`'s, which will not
    /// pass: its letter, which parks the stream at them, and the mark that it
    /// waits there, in one write.
    async fn given_up(
        &self,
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
        let write = Write {
            marks: &[book.parked(&key)],
            dead_letters: &letters,
            parks: &parks,
            ..Write::by(name)
        };
        let wrote = self.store.write(write).await.map(drop);
        if wrote.is_ok() {
            let why = fault_of_kernel(&error);
            let at = (&book.stream, Some(first));
            self.failed(at, why, Outcome::DeadLettered);
            let none = CallLetters::new(self.kernel.settings().dead_letters(), None);
            let mut port = self.kernel.port(&*self.store, &none);
            self.kernel.alert_halted(&mut port, name).await;
        }
        self.landed(wrote, Handled::Parked)
    }

    // -------------------------------------------------------- a policy's

    async fn reacted(&self, policy: &PolicyEntry, book: &Book) -> Handled<Answered> {
        let next = book.next();
        // One event a call.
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
        let stepped = self
            .kernel
            .react_served(store, policy, at, page, step)
            .await;
        let Err(failure) = stepped else {
            return Handled::To { next, answer: None };
        };
        let why = fault_of(&failure);
        let error = coded_fault(&why);
        let (how, outcome) = match self.left(&book.stream, next).await {
            Ok(Some(Handled::Parked)) => (Handled::Parked, Outcome::DeadLettered),
            Ok(Some(past)) => (past, Outcome::Passed),
            // The hub tells of what it holds.
            Ok(None) => {
                return match target_of(&failure) {
                    Some(target) => Handled::TargetFailed { target, error },
                    None => Handled::Failed(error),
                }
            }
            Err(unread) => return Handled::Failed(self.coded(&unread)),
        };
        self.failed((&book.stream, sequence_of(book)), why, outcome);
        how
    }

    /// How a step that failed left `stream`, if it saved anything: past the
    /// event, moved by another instance; or parked by its letter.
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
}

impl Receives {
    fn name(&self) -> &str {
        match self {
            Receives::Projector(projector) => projector.name(),
            Receives::Reacts(policy) => policy.name(),
        }
    }
}

impl<S: Store + 'static> Handler for EventHandler<S> {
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

    fn coded(&self, error: &StoreError) -> CodedError {
        coded(&KernelError::Store(error.clone()))
    }
}

/// The aggregate whose failure `failure` is: the target of a message it did
/// not answer. None for the handler's own failure, and for the store's,
/// which is every aggregate's.
fn target_of(failure: &Failure<Infallible>) -> Option<String> {
    match failure {
        Failure::Downstream(downstream) if !failure.stored() => {
            let step = downstream.path.last()?;
            Some(step.stream.aggregate.clone())
        }
        _ => None,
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

/// What of `book` (`page`, upcast) a projector is handed in memory: the
/// page's payload where it is still the type it was carried as.
fn handed(book: &EventBook, page: &Page) -> Handed {
    let mut handed = Handed::default();
    let Some(event) = typed(page) else {
        return handed;
    };
    for upcast in &book.pages {
        let at = upcast.sequence.unwrap_or_default();
        let same =
            angzarr_router::page_event(upcast).is_some_and(|any| any.type_url == event.type_url());
        if same && at.sequence == page.plain_sequence() {
            handed.push(&at, event.clone());
        }
    }
    handed
}

#[cfg(test)]
#[path = "event_handler.test.rs"]
pub(crate) mod tests;
