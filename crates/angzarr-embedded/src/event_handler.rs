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
//! - **An event whose messages met streams that are over**, all else of it done, is a
//!   dead letter too, at once, and the handler goes on: the position moves past it in
//!   the same write, for there is no order left to keep (BUS-STUCK-008). Such a dead
//!   letter counts to no suspension. Only an operator has its event given again, alone
//!   ([`Book::is_behind`]), and however that fails holds nothing.
//! - **A handler stopped so on too many streams** is suspended by the write of
//!   that dead letter, and is handed nothing of any stream ([`super::suspension`]).
//!   The host is told of it apart, once.
//! - **What the event needs being away** (the store, the handler's logic, an upcaster,
//!   the target of a message) is no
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
//! - **Events that were open together when their program ended** lost no try
//!   ([`super::open_calls`]): the step of each gives it again until it was handled or
//!   is the dead letter, alone, and holds its stream meanwhile. Every other event of
//!   the handler waits for the last of them, or is asked for again, where a broker
//!   can take it to another copy.
//!
//! One event a call, whatever the handler declares.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_bus::event_hub::{
    positions_of, Book, Called, Handled, Handler, Missed, Positions, StreamKey, Turned,
};
use angzarr_bus::{Failed, Outcome, Report};
use angzarr_ports::buffer::Buffer;
use angzarr_ports::metrics::{DISCARDED, SKIPPED};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::trace::TraceContext;
use angzarr_ports::{
    tombstone, Backoff, BoxFuture, DeadLetterStore, Delete, DynEventRead, EventRead, FailedEvent,
    Letter, Mark, Pending, SignedDuration, StoredInstant as _, Time, Timestamp, Write,
};
use angzarr_proto::unreachable::Logic;
use angzarr_proto::v1::{AngzarrReason, ComponentKind, Cover, EventPage};
use angzarr_router::cpb::Delivery;
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{code, Diagnostic};

use futures_util::future::{select, Either};
use tracing::Span;

use super::attempts::{is_unmade, Attempts, Ended, Tried};
use super::buffered::{Buffered, OfLines};
use super::dead_letters;
use super::deliveries::Deliveries;
use super::disk_waits::{DiskWaits, Found};
use super::error::{ended_at, fault_of_kernel, on_write, unreadable, KernelError};
use super::handle::{Kernel, Known, Reacted};
use super::hatch::Projector;
use super::log;
use super::observed::damaged;
use super::on_heap::on_heap;
use super::open_calls::Step;
use super::projector::event_call;
use super::registry::PolicyEntry;
use super::route;
use super::sources::{readable, Sources};
use super::start_time::StartTime;
use super::starts::{at_work, is_at_work, Acting, Starts};
use super::store::{Store, StoreError};
use super::suspension;
use super::sync::Told;
use super::trace_steps::{self, AtHandler, Given};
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
    /// The handler went on past it and did not handle it: it met a stream that is over, or
    /// an operator threw its fact out.
    NotHandled,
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
    /// Where its events are read, or its facts.
    events: Arc<dyn DynEventRead>,
    positions: Arc<dyn Positions>,
    /// When this copy of it was started.
    began: Timestamp,
    /// Where it begins a stream that is new to it, if its host gave it a start time.
    start: Option<Arc<StartTime>>,
    conditions: Option<RuntimeConditions>,
    /// Its steps that wait for the store to take writes.
    waits: DiskWaits,
    deliveries: Deliveries,
    /// As of [`Self::unsure`].
    unsure: Mutex<HashMap<Cover, Arc<()>>>,
    told: Option<Telling>,
    /// The delays between the attempts on an event that is given alone, and the time
    /// that they are waited out on.
    alone: (Backoff, Arc<dyn Time>),
}

/// What it runs.
enum Receives {
    Projector(Projector),
    Reacts(PolicyEntry),
    /// Nothing: it is an ingester's facts that are handed on, each sent as it was handed
    /// in. The ingester is registered as this.
    Ingester(String),
}

impl<S: Store + Delete + DeadLetterStore + 'static> EventHandler<S> {
    /// Every event handler `kernel`'s registry holds, over `store`: each to
    /// be started on a hub of its own, under its [`name`](Self::name), with
    /// its [`positions`](Self::positions).
    pub fn all(kernel: &Kernel, store: &Arc<S>) -> Vec<EventHandler<S>>
    where
        S: Buffer,
    {
        let registry = kernel.registry();
        let reacting = registry.all_policies().map(|policy| {
            let sources = policy.sources().to_vec();
            (Receives::Reacts(policy.clone()), sources)
        });
        let projecting = (registry.projectors().iter()).map(|entry| {
            let projector = Receives::Projector(entry.handler.clone());
            (projector, entry.sources.clone())
        });
        let ingesting = registry.catalog().ingesters().into_iter();
        let ingesting = ingesting.map(|name| (Receives::Ingester(name.clone()), vec![name]));
        let all = reacting.chain(projecting).chain(ingesting);
        all.map(|(receives, sources)| {
            let kept = match &receives {
                Receives::Ingester(name) => Arc::new(OfLines {
                    store: Arc::clone(store),
                    name: name.clone(),
                }) as Arc<dyn Positions>,
                _ => positions_of(Arc::clone(store), receives.name()),
            };
            let events: Arc<dyn DynEventRead> = match &receives {
                Receives::Ingester(_) => Arc::new(Buffered(Arc::clone(store))),
                _ => Arc::new(Sources::new(Arc::clone(store), kernel)),
            };
            let from = match &receives {
                Receives::Projector(_) | Receives::Ingester(_) => None,
                Receives::Reacts(policy) => kernel.settings().start_time(policy.name()),
            };
            let start =
                from.map(|from| Arc::new(StartTime::new(from, receives.name(), Arc::clone(&kept))));
            EventHandler {
                kernel: kernel.clone(),
                store: Arc::clone(store),
                events,
                began: kernel.time().now(),
                positions: match &start {
                    Some(start) => Arc::clone(start) as Arc<dyn Positions>,
                    None => kept,
                },
                start,
                receives,
                sources,
                conditions: None,
                waits: DiskWaits::default(),
                deliveries: Deliveries::default(),
                unsure: Mutex::default(),
                told: None,
                alone: (
                    kernel.retryable().backoff,
                    Arc::clone(kernel.settings().time()),
                ),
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

    /// It, trying an event that is given alone again after `retry`'s delays, on
    /// `time`, for as long as its logic is away.
    pub(crate) fn waiting(self, retry: Backoff, time: Arc<dyn Time>) -> EventHandler<S> {
        EventHandler {
            alone: (retry, time),
            ..self
        }
    }

    /// Whether what it is handed is an ingester's facts, from the buffer.
    pub(crate) fn is_ingester(&self) -> bool {
        matches!(self.receives, Receives::Ingester(_))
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

    /// Each stream with a save that may still be landing, and what tells one such save
    /// from the next.
    pub(crate) fn unsure(&self) -> MutexGuard<'_, HashMap<Cover, Arc<()>>> {
        self.unsure.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Once a save that is in the store's hand on `stream` has ended, if one may be.
    async fn ended(&self, stream: &StreamKey) -> Result<(), StoreError> {
        let Some(met) = self.unsure().get(stream.cover()).cloned() else {
            return Ok(());
        };
        angzarr_ports::outbox::ended(&*self.store, self.name(), stream.at()).await?;
        let left = |of: &Cover, one: &mut Arc<()>| of != stream.cover() || !Arc::ptr_eq(one, &met);
        self.unsure().retain(left);
        Ok(())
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
            Some(start) => {
                let events = Sources::new(&*self.store, &self.kernel);
                start.passes((&events, &*self.store), stream, page).await
            }
            None => Ok(false),
        }
    }

    fn is_elsewhere(&self, stream: &StreamKey) -> bool {
        let registry = self.kernel.registry();
        registry.elsewhere(&stream.cover().aggregate).is_some()
    }

    /// Where `page`, the first of `book`, is a delete that another process made of
    /// events which this handler was not past: its position at the delete, which is to
    /// be saved before the delete is handed ([`Self::forgotten`]).
    fn mark_of_the_deleted<'a>(&self, book: &'a Book, page: &EventPage) -> Option<Mark<'a>> {
        if !tombstone::is(page) || !self.is_elsewhere(&book.stream) {
            return None;
        }
        let mark = book.mark(page.plain_sequence())?;
        mark.moves().then_some(mark)
    }

    /// `deleted` saved, the handler's position moved to a delete that another process
    /// made: its dead letter of an event before that goes with it, whatever becomes of
    /// the delete here. The process that deletes a stream of its own store wipes it
    /// there; this store hears of it by the event alone. A copy that is at such an
    /// event now can keep no dead letter of it any more: its write is refused.
    async fn forgotten(&self, deleted: Mark<'_>) -> Result<(), StoreError> {
        match self.positions.save(&[deleted]).await {
            // Another copy was here first, and the stream is looked at again.
            Err(error) if matches!(error.first(), StoreError::PositionMoved { .. }) => Ok(()),
            saved => saved,
        }
    }

    /// The step on `page` of `book`'s stream, the handler's next, and its one
    /// write: its position past the event, or the event's dead letter.
    async fn stepped(
        &self,
        (book, page): (&Book, &EventPage),
        (step, at): (&Step, &AtHandler<'_>),
        acting: Option<&Arc<Acting>>,
    ) -> Handled<Answered> {
        if tombstone::is(page) {
            if let Err(error) = self.erased(&book.stream, page.plain_sequence()).await {
                return Handled::Away(self.coded(&error), 1);
            }
        }
        let attempts = Attempts {
            kernel: &self.kernel,
            handler: self.name(),
            stream: book.stream.cover(),
            sequence: page.plain_sequence(),
            told: self.told.as_ref(),
            step,
            acting,
            at,
            has_waited: book.has_waited(),
            delivery: self.delivery(book, page),
        };
        if page.body.is_none() {
            return self.without_its_content(book, page, &attempts).await;
        }
        let stepped = match &self.receives {
            Receives::Projector(projector) => self.projected(projector, page, &attempts).await,
            Receives::Reacts(policy) => match self.reacted(policy, book, page, &attempts).await {
                Ok(Reacted::Deleted) => return Handled::Moved,
                Ok(Reacted::Sent) => Ok(Answered::Nothing),
                Err(ended) => Err(ended),
            },
            Receives::Ingester(_) => {
                let sent = self.kernel.send_fact(&*self.store, page, &attempts);
                Box::pin(sent).await.map(|()| Answered::Nothing)
            }
        };
        // The one thing left of the step that did all else.
        let ended = match stepped {
            Err(ended) => ended,
            Ok(answer) => match attempts.trying(|| self.passed(book)).await {
                Err(ended) => ended,
                Ok(false) => return Handled::Moved,
                Ok(true) => {
                    at.handled();
                    if answer == Answered::Projected && !tombstone::is(page) {
                        self.told_projected(book.stream.cover(), page);
                    }
                    return gone_past(book, page, answer);
                }
            },
        };
        self.not_stepped(book, page, (&attempts, ended)).await
    }

    /// The step on `page` ended in none of its writes.
    async fn not_stepped(
        &self,
        book: &Book,
        page: &EventPage,
        (attempts, ended): (&Attempts<'_>, Ended),
    ) -> Handled<Answered> {
        let failed = |tried: &Tried, away| {
            // Where it was a message that failed, the try is under way still.
            if !is_unmade(&tried.error) {
                attempts.at.failed(&tried.error, away);
            }
        };
        match ended {
            Ended::Moved(error) => {
                self.moved(&error, book);
                Handled::Moved
            }
            Ended::Away(tried) => {
                failed(&tried, true);
                attempts.at.kept();
                if tried.at_target {
                    attempts.step.outlived();
                }
                let (error, tries) = (coded(&tried.error), tried.tries.get());
                match tried.is_its_own_need() {
                    true => Handled::NeedAway(error, tries),
                    false => Handled::Away(error, tries),
                }
            }
            Ended::Failed(tried) if !book.is_behind() => {
                failed(&tried, false);
                self.given_up(book, page, (attempts, *tried)).await
            }
            Ended::Failed(tried) | Ended::Over(tried) => {
                failed(&tried, false);
                self.left(book, page, (attempts, *tried)).await
            }
        }
    }

    /// The step on `page`, whose content the process that has it could not give
    /// ([`Sources`]): the event's failure, for the reason that it is given there now,
    /// or no step, where it can be had after all.
    async fn without_its_content(
        &self,
        book: &Book,
        page: &EventPage,
        attempts: &Attempts<'_>,
    ) -> Handled<Answered> {
        let registry = self.kernel.registry();
        let events = registry.events_elsewhere(&attempts.stream.aggregate);
        let read = || async {
            let read = match events {
                Some(events) => readable(events, (&book.stream, page)).await,
                None => Ok(()),
            };
            read.map_err(|error| match error {
                // Damage to that one event, there: no wait mends it.
                error @ StoreError::Unreadable { .. } => unreadable(
                    attempts.stream,
                    attempts.sequence,
                    coded_diagnostic::Report::of(&error),
                ),
                error => KernelError::Store(error),
            })
        };
        match attempts.trying(read).await {
            Ok(()) => Handled::Moved,
            Err(ended) => self.not_stepped(book, page, (attempts, ended)).await,
        }
    }

    /// [`EventHandler::stepped`], under its start where it is a reactor's that only
    /// one copy at a time may act for ([`super::starts`]).
    async fn acted(
        &self,
        (book, page): (&Book, &EventPage),
        at: (&Step, &AtHandler<'_>),
    ) -> Handled<Answered> {
        let starts = match &self.receives {
            Receives::Reacts(policy) => {
                policy.acts_once() && (book.is_brokered() || self.store.is_shared())
            }
            Receives::Projector(_) | Receives::Ingester(_) => false,
        };
        if !starts {
            return on_heap(|| self.stepped((book, page), at, None)).await;
        }
        let starts = Starts {
            store: &*self.store,
            settings: self.kernel.settings(),
            handler: self.name(),
        };
        let begun = match self.stands(book).await {
            Ok(position) => starts.begin(book.stream.at(), position).await,
            Err(error) => Err(error),
        };
        let held = match begun {
            Ok(Ok(held)) => held,
            Ok(Err(left)) => return self.not_begun(book, left).await,
            Err(error) => return Handled::Away(self.coded(&error), 1),
        };
        // No position tells that another copy has handled an event left behind.
        if book.is_behind() {
            let handled = match self.letter_behind(&book.stream, sequence_of(book)).await {
                Ok(Some(_)) => None,
                Ok(None) => Some(Handled::Moved),
                Err(error) => Some(Handled::Away(self.coded(&error), 1)),
            };
            if let Some(handled) = handled {
                held.end().await;
                return handled;
            }
        }
        let work = on_heap(|| self.stepped((book, page), at, Some(held.acting())));
        let handled = match select(work, pin!(held.kept())).await {
            Either::Left((handled, _)) => handled,
            Either::Right((left, _)) => return self.not_begun(book, left).await,
        };
        if book.is_behind() || !matches!(handled, Handled::To { .. }) {
            held.end().await;
        }
        match handled {
            // It ran out before its effect was begun.
            Handled::Away(error, _) if is_at_work(&error) => {
                Handled::Elsewhere(error, SignedDuration::ZERO)
            }
            handled => handled,
        }
    }

    /// What `book` comes to where its reactor could not begin, or lost its start:
    /// another copy has handled the event, or is at work on it, for `left` at most.
    async fn not_begun(&self, book: &Book, left: SignedDuration) -> Handled<Answered> {
        match self.positions.position(&book.stream).await {
            Ok(next) if next != book.position() && !book.is_behind() => Handled::Moved,
            Ok(_) => Handled::Elsewhere(at_work(), left),
            Err(error) => Handled::Away(self.coded(&error), 1),
        }
    }

    /// Where the store has the handler on `book`'s stream.
    async fn stands(&self, book: &Book) -> Result<u64, StoreError> {
        let expected = match book.is_behind() {
            true => self.positions.position(&book.stream).await?,
            false => book.position(),
        };
        Ok(self.stood(book, expected))
    }

    /// Where the store has the handler that begins `book` at `expected`.
    fn stood(&self, book: &Book, expected: u64) -> u64 {
        self.saved(&Mark {
            stream: book.stream.at(),
            expected,
            next: book.next(),
        })
    }

    /// The position that the store has for a write that says `mark`.
    fn saved(&self, mark: &Mark<'_>) -> u64 {
        (self.start.as_ref()).map_or(mark.expected, |start| start.expected(mark))
    }

    /// The step on `book`'s event as its calls know it. Its dead letter, if it has one, is
    /// given again from now on; or it rests, and the step ends before it begins.
    async fn step(&self, book: &Book) -> Result<Step, Box<Handled<Answered>>> {
        let away = |error| Box::new(Handled::Away(self.coded(&error), 1));
        let letter = match book.may_be_again() {
            true => self.its_letter(book).await.map_err(away)?,
            false => None,
        };
        if let Some(rests) = letter.as_ref().filter(|letter| letter.again.is_none()) {
            if !self.is_given_again(book, rests).await.map_err(away)? {
                return Err(Box::new(Handled::Stopped(why(rests))));
            }
            let now = self.kernel.time().now();
            self.store.give_again(rests.id, now).await.map_err(away)?;
        }
        let ended_it = letter.is_some_and(|letter| ended_at(&letter.failure));
        let calls = self.kernel.registry().catalog().open_calls();
        Ok(calls.step((self.name(), book.stream.cover()), ended_it))
    }

    /// Whether the event of `book`, whose dead letter `rests`, is given again: an operator
    /// catches the handler up, or a later event of the stream was recorded after the dead
    /// letter was written, or waited then and this copy was started since. What is brought
    /// again of itself changes nothing.
    // @spec BUS-STUCK-009
    async fn is_given_again(&self, book: &Book, rests: &Letter) -> Result<bool, StoreError> {
        let last = book.end().saturating_sub(1);
        if book.is_caught_up() || last < book.next() {
            return Ok(book.is_caught_up());
        }
        let written = rests.failure.at;
        if written <= self.began {
            return Ok(true);
        }
        let (at, to) = (book.stream.at(), Some(book.end()));
        let last = EventRead::read(&*self.events, at, last, to).await?;
        let mut recorded = (last.pages.iter())
            .filter_map(|page| page.meta.as_ref()?.recorded_at.as_ref())
            .map(|recorded| recorded.nearest());
        Ok(recorded.any(|recorded| recorded >= written))
    }

    /// The dead letter that `book`'s event has, if it has one.
    async fn its_letter(&self, book: &Book) -> Result<Option<Letter>, StoreError> {
        let (sequence, behind) = (sequence_of(book), book.is_behind());
        let is_its = |one: &Letter| one.behind == behind && one.event.plain_sequence() == sequence;
        dead_letters::on(&*self.store, (self.name(), book.stream.at()), is_its).await
    }

    /// The step on `page`, once, and where it is a suspect ([`Step::is_suspect`]) or
    /// becomes one, again and again, for as long as its logic is away: each time in
    /// its turn, and after a delay where the logic was not reached. Where only the
    /// target of its message is away, the others need not wait for it.
    async fn given_alone(
        &self,
        (book, page): (&Book, &EventPage),
        (step, missed): (&Step, Span),
    ) -> Handled<Answered> {
        let mut waited = 0;
        let handler = (self.name(), self.receives.kind());
        let event = Given {
            stream: book.stream.cover(),
            page,
            trace: book.trace(page.plain_sequence()),
        };
        let at = AtHandler::new(&self.kernel, handler, event, missed);
        loop {
            if step.is_suspect() {
                step.calls().turn(step).await;
                if self.is_stopping() {
                    return not_now();
                }
                match self.is_given(book).await {
                    Ok(true) => {}
                    Ok(false) => return Handled::Moved,
                    Err(error) => return Handled::Away(self.coded(&error), 1),
                }
            }
            step.begins_again();
            let (error, tries) = match on_heap(|| self.acted((book, page), (step, &at))).await {
                Handled::Away(error, tries) | Handled::NeedAway(error, tries)
                    if self.refused(&error) =>
                {
                    match self.once_writable(book, page, (error, tries)).await {
                        // Elsewhere it would not be alone.
                        Handled::Moved if step.is_suspect() => continue,
                        handled => return handled,
                    }
                }
                // Another copy is at it. It is found to be a suspect again.
                Handled::Elsewhere(error, left) if step.is_known() => {
                    return Handled::Elsewhere(error, left);
                }
                Handled::Elsewhere(error, _) if step.is_suspect() => (error, 1),
                Handled::Away(error, tries) | Handled::NeedAway(error, tries)
                    if step.is_suspect() =>
                {
                    (error, tries)
                }
                handled => return handled,
            };
            if step.was_beside() {
                continue;
            }
            let failures = tries.saturating_add(waited);
            self.held(&book.stream, Some(page.plain_sequence()), &error, failures);
            if !self.waited(waited).await {
                return Handled::Away(error, tries);
            }
            waited = waited.saturating_add(1);
        }
    }

    /// What `page`, `book`'s event, is given in: with those after it, but for one that
    /// was left behind.
    fn delivery(&self, book: &Book, page: &EventPage) -> Delivery {
        match book.is_behind() {
            true => Delivery::default(),
            false => (self.deliveries).of(book.stream.cover(), (page.plain_sequence(), book.end())),
        }
    }

    /// Whether `book`'s event is still to be given: its stream is not deleted, and the
    /// handler is not suspended.
    async fn is_given(&self, book: &Book) -> Result<bool, StoreError> {
        Ok(!book.is_deleted() && !self.paused(&book.stream).await?)
    }

    /// Whether the runtime stops, as far as its host says ([`Self::paused_by`]).
    fn is_stopping(&self) -> bool {
        let stopping = crate::v1::RuntimeCondition::Stopping;
        (self.conditions.as_ref()).is_some_and(|conditions| conditions.holds(stopping))
    }

    /// The delay before attempt `attempt` (from 0) on an event that is given alone,
    /// waited out: false if the runtime stops first.
    async fn waited(&self, attempt: u32) -> bool {
        let (retry, time) = &self.alone;
        let delay = time.backoff(retry, attempt);
        let Some(conditions) = &self.conditions else {
            delay.await;
            return true;
        };
        let stopping = async {
            loop {
                let seen = conditions.version();
                if self.is_stopping() {
                    return;
                }
                conditions.changed(seen).await;
            }
        };
        matches!(select(delay, pin!(stopping)).await, Either::Left(_))
    }

    /// What `book` comes to while other events of the handler are given one by one:
    /// it is looked at again after the last of them, or, where a broker brought it,
    /// asked for again at once, so that another copy may take it.
    async fn after_the_suspects(&self, book: &Book, step: &Step) -> Handled<Answered> {
        if book.is_brokered() {
            return not_now();
        }
        step.calls().cleared(step).await;
        Handled::Moved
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
    /// where another instance moved it first, or `book`'s stream was deleted. Of an
    /// event left behind, its dead letter taken: false where it was gone.
    async fn passed(&self, book: &Book) -> Result<bool, KernelError> {
        if book.is_behind() {
            return self.forgiven(&book.stream, sequence_of(book)).await;
        }
        let Some(mark) = book.mark(book.next()) else {
            return Ok(false);
        };
        match self.positions.save(&[mark]).await {
            Ok(()) => Ok(true),
            Err(error) if self.moved(&error, book) => Ok(false),
            Err(error) => Err(on_write(
                Logic::Component(self.name()),
                book.stream.cover(),
                error,
            )),
        }
    }

    /// The dead letter of the event of `stream` at `sequence`, left behind and handled
    /// now, taken: false where it was gone.
    async fn forgiven(&self, stream: &StreamKey, sequence: u64) -> Result<bool, KernelError> {
        let failed = |error| on_write(Logic::Component(self.name()), stream.cover(), error);
        match self.letter_behind(stream, sequence).await {
            Ok(Some(letter)) => self.store.discard(letter.id, false).await.map_err(failed),
            Ok(None) => Ok(false),
            Err(error) => Err(failed(error)),
        }
    }

    /// The dead letter on `stream` that an operator throws out, of the event at `sequence` or,
    /// with none, of any, taken now that it is the stream's turn: whether it was there. None
    /// where nobody throws one out.
    async fn thrown_out(
        &self,
        stream: &StreamKey,
        sequence: Option<u64>,
    ) -> Option<Result<bool, CodedError>> {
        let asked = (self.kernel.memory()).thrown_out(self.name(), stream.cover())?;
        let letter = asked.letter();
        if sequence.is_some_and(|at| at != letter.event.plain_sequence()) {
            return None;
        }
        let gone = dead_letters::given_up(&*self.store, letter).await;
        asked.ends(gone.clone());
        (self.kernel.memory()).forget_tried(self.name(), stream.cover());
        Some(gone)
    }

    /// `stream` was deleted at `sequence`, by another program perhaps, and its events may
    /// be in another store: its state goes from memory, and every dead letter that the
    /// handler has of an event before that.
    // @spec STORE-DELETE-001
    async fn erased(&self, stream: &StreamKey, sequence: u64) -> Result<(), StoreError> {
        (self.kernel.port(&*self.store)).state_deleted(stream.cover());
        let on = (self.name(), stream.at());
        let is_before = |one: &Letter| one.event.plain_sequence() < sequence;
        while let Some(letter) = dead_letters::on(&*self.store, on, is_before).await? {
            self.store.discard(letter.id, false).await?;
        }
        Ok(())
    }

    /// The dead letter of the event of `stream` at `sequence`, which this went on past.
    async fn letter_behind(
        &self,
        stream: &StreamKey,
        sequence: u64,
    ) -> Result<Option<Letter>, StoreError> {
        let is_its = |one: &Letter| one.behind && one.event.plain_sequence() == sequence;
        dead_letters::on(&*self.store, (self.name(), stream.at()), is_its).await
    }

    /// Whether `error` says that another instance moved the position that the write for
    /// `book` expected, which is told; and measured, where that one handled its events too.
    fn moved(&self, error: &StoreError, book: &Book) -> bool {
        if !matches!(error.first(), StoreError::PositionMoved { .. }) {
            return false;
        }
        let lost = match error.covers_mark(book.next()) {
            true => log::Lost::Covered,
            false => log::Lost::Rerun,
        };
        log::contention(self.name(), error, lost);
        if lost == log::Lost::Covered {
            let events = book.pages.len() as u64;
            (self.kernel.measured_by()).duplicates(self.name(), DISCARDED, events);
        }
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
        // Where the hub was told that the event is deleted, the store refuses its dead
        // letter, which is logged as any write refused is; but only of its own streams.
        let mark = book.mark(book.next());
        if mark.is_none() && self.is_elsewhere(&book.stream) {
            return Handled::Moved;
        }
        let position = mark.map_or(attempts.sequence, |mark| self.saved(&mark));
        // Told of a delete, a handler that cannot forget the stream is not one
        // that cannot handle its events.
        let counts = tried.counts && !tombstone::is(stored);
        let failure = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: self.receives.kind(),
            event: stored,
            failure: &tried.failure,
            counts: counts.then(|| self.kernel.settings().suspended_after()),
            behind: false,
        };
        let write = Write {
            pending: self.receives.pending(),
            failure: Some(failure),
            ..Write::by(self.name())
        };
        match on_heap(|| self.store.write(write)).await {
            Ok(written) => {
                if let Some(watch) = self.kernel.watch(self.name()) {
                    watch.letter_kept(attempts.stream, attempts.sequence);
                }
                if written.dead_letter {
                    attempts.tell(&tried.error, Outcome::DeadLettered { behind: false });
                }
                if written.suspended {
                    self.kernel.measured_by().suspended(self.name(), true);
                }
                if let (true, Some(told)) = (written.suspended, &self.told) {
                    let subscription = self.name();
                    told(&Report::Suspended { subscription });
                }
                Handled::Stopped(coded(&tried.error))
            }
            Err(error) if self.moved(&error, book) => Handled::Moved,
            Err(error) => Handled::Away(self.coded(&error), tried.tries.get()),
        }
    }

    /// The event `stored`, `book`'s, for which `tried` says that its messages met streams
    /// that are over: its dead letter, and in the same write the position past it. Or,
    /// where it was left behind before, a new one in the place of that. It holds nothing and
    /// counts to no suspension.
    // @spec BUS-STUCK-008
    async fn left(
        &self,
        book: &Book,
        stored: &EventPage,
        (attempts, tried): (&Attempts<'_>, Tried),
    ) -> Handled<Answered> {
        // The hub was told that the event is deleted, and its dead letters with it.
        let Some(mark) = book.mark(book.next()) else {
            return Handled::Moved;
        };
        let expected = self.saved(&mark);
        let marks = [Mark { expected, ..mark }];
        let failure = FailedEvent {
            stream: book.stream.at(),
            position: attempts.sequence,
            handler_kind: self.receives.kind(),
            event: stored,
            failure: &tried.failure,
            counts: None,
            behind: true,
        };
        let write = Write {
            pending: self.receives.pending(),
            marks: if book.is_behind() { &[] } else { &marks },
            failure: Some(failure),
            ..Write::by(self.name())
        };
        match on_heap(|| self.store.write(write)).await {
            Ok(written) => {
                if written.dead_letter {
                    attempts.tell(&tried.error, Outcome::DeadLettered { behind: true });
                }
                match book.is_behind() {
                    true => Handled::Stopped(coded(&tried.error)),
                    false => gone_past(book, stored, Answered::NotHandled),
                }
            }
            Err(error) if self.moved(&error, book) => Handled::Moved,
            Err(error) => Handled::Away(self.coded(&error), tried.tries.get()),
        }
    }

    /// `projector` handed `stored`, tried a few times: its answer; none, it was
    /// not asked: a framework page is handed to nobody, and its sequence
    /// counts.
    async fn projected(
        &self,
        projector: &Projector,
        stored: &EventPage,
        attempts: &Attempts<'_>,
    ) -> Result<Answered, Ended> {
        let catalog = self.kernel.registry().catalog();
        let project = || async move {
            let of = (attempts.stream, attempts);
            let event = event_call(catalog, of, stored.clone()).await?;
            let Some(event) = event else {
                return Ok(Answered::Nothing);
            };
            let service = Arc::clone(projector.service());
            let work = move || async move { service.project(&event, Deadline::NONE).await };
            let answered = attempts.asked(work).await;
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
        let known = Known {
            again: book.may_be_again(),
            read: book.was_read(),
            stands: match book.is_behind() {
                true => None,
                false => Some(self.stood(book, book.position())),
            },
        };
        let step = (now, attempts, known);
        let step = on_heap(|| (self.kernel).react_served(&*self.store, policy, at, step));
        step.await
    }
}

impl Receives {
    fn name(&self) -> &str {
        match self {
            Receives::Projector(projector) => projector.name(),
            Receives::Reacts(policy) => policy.name(),
            Receives::Ingester(name) => name,
        }
    }

    fn kind(&self) -> ComponentKind {
        match self {
            Receives::Projector(_) => ComponentKind::Projector,
            Receives::Reacts(policy) => policy.kind,
            Receives::Ingester(_) => ComponentKind::Ingester,
        }
    }

    /// Where what waits for it is kept.
    fn pending(&self) -> Pending {
        match self {
            Receives::Projector(_) | Receives::Reacts(_) => Pending::Outbox,
            Receives::Ingester(_) => Pending::Buffer,
        }
    }
}

impl<S: Store + Delete + DeadLetterStore + 'static> Handler for EventHandler<S> {
    type Answer = Answered;

    fn wants(&self, stream: &Cover) -> bool {
        self.sources.contains(&stream.aggregate)
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            self.ended(stream).await?;
            let held = suspension::holds(&*self.store, self.name(), stream.at()).await?;
            if held {
                self.deliveries.over(stream.cover());
                self.kernel.measured_by().suspended(self.name(), true);
                // Nothing else is done in this turn.
                self.thrown_out(stream, None).await;
            }
            Ok(held)
        })
    }

    fn deleted<'a>(
        &'a self,
        stream: &'a StreamKey,
        (position, at): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let mark = Mark {
                stream: stream.at(),
                expected: position,
                next: at,
            };
            if mark.moves() && self.is_elsewhere(stream) {
                self.forgotten(mark).await?;
            }
            self.erased(stream, at).await
        })
    }

    fn left_behind<'a>(
        &'a self,
        stream: &'a StreamKey,
        sequence: u64,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move { Ok(self.letter_behind(stream, sequence).await?.is_some()) })
    }

    fn traces(&self) -> bool {
        self.kernel.settings().traced_by().is_on()
    }

    /// None of them where the handler begins the stream behind it: it had none of those.
    fn skipped(&self, stream: &StreamKey, sequences: &[u64]) {
        let begins = (self.start.as_ref()).map_or(0, |start| start.begins(stream));
        let events = sequences.iter().filter(|one| **one >= begins).count();
        if events > 0 {
            let measures = self.kernel.measured_by();
            measures.duplicates(self.name(), SKIPPED, events as u64);
        }
    }

    fn missed(&self, stream: &StreamKey, sequence: u64, trace: Option<&TraceContext>) -> Missed {
        let traces = &**self.kernel.settings().traced_by();
        let handler = (self.name(), self.receives.kind());
        trace_steps::missed(traces, handler, (stream, sequence), trace)
    }

    fn handle(&self, mut book: Book) -> BoxFuture<'_, Handled<Answered>> {
        Box::pin(async move {
            let missed = book.take_step();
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
            if let Some(deleted) = self.mark_of_the_deleted(&book, page) {
                return match self.forgotten(deleted).await {
                    Ok(()) => Handled::Moved,
                    Err(error) => Handled::Away(self.coded(&error), 1),
                };
            }
            book.begun();
            let at = Some(sequence_of(&book));
            if let Some(gone) = self.thrown_out(&book.stream, at).await {
                return match gone {
                    Ok(true) => Handled::To {
                        next: book.next(),
                        answer: Answered::NotHandled,
                    },
                    Ok(false) => Handled::Moved,
                    // Nobody asked for the fact to be tried.
                    Err(error) => Handled::Stopped(error),
                };
            }
            if let Some(held) = self.held_by_a_call(&book, page) {
                return held;
            }
            let handled = match self.step(&book).await {
                Ok(step) if step.calls().is_behind(&step) => {
                    return self.after_the_suspects(&book, &step).await;
                }
                Ok(step) => on_heap(|| self.given_alone((&book, page), (&step, missed))).await,
                Err(ended) => *ended,
            };
            match &handled {
                _ if book.is_behind() => {}
                Handled::To { next, .. } => self.deliveries.handled(book.stream.cover(), *next),
                _ => self.deliveries.over(book.stream.cover()),
            }
            if !matches!(
                handled,
                Handled::Away(..) | Handled::NeedAway(..) | Handled::Elsewhere(..)
            ) {
                (self.kernel.memory()).forget_tried(self.name(), book.stream.cover());
            }
            handled
        })
    }

    fn held(&self, stream: &StreamKey, next: Option<u64>, error: &CodedError, failures: u32) {
        self.deliveries.over(stream.cover());
        let Some(told) = &self.told else {
            return;
        };
        if error.key == GivenAlone.code() || is_at_work(error) {
            return;
        }
        // The few quick tries first.
        let alert = failures > self.kernel.retryable().max_retries;
        let failed = held(self.name(), (stream, next), error, alert);
        told(&Report::Failed(&failed));
    }

    fn nothing_waits(&self, stream: &StreamKey) {
        self.deliveries.over(stream.cover());
    }

    /// Its events are told to the copy that saved them, and by no broker: another may have
    /// saved one and be gone. An ingester's program hands in to one copy, whatever the store.
    fn is_looked_after(&self) -> bool {
        self.is_ingester() || self.store.is_shared()
    }

    fn waits_at<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>> {
        Box::pin(async move {
            // It is handed nothing until an operator resumes it.
            if suspension::holds(&*self.store, self.name(), stream.at()).await? {
                return Ok(None);
            }
            let on = (self.name(), stream.at());
            let rests = |one: &Letter| !one.behind && one.again.is_none();
            match dead_letters::on(&*self.store, on, rests).await? {
                Some(_) => Ok(None),
                None => self.positions.position(stream).await.map(Some),
            }
        })
    }

    /// Told once an outage, at the first.
    fn unlisted(&self, error: &StoreError, failures: u32) {
        if failures == 0 {
            log::start_waits(self.store.name(), self.name(), error);
        }
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        if let (StoreError::Damaged { cause }, Some(conditions)) = (error, &self.conditions) {
            if cause.code == LOST_EVENT {
                damaged(conditions, self.store.name(), error);
            }
        }
        // Another copy sent the fact that was to be read ([`super::buffered`]).
        let moved = matches!(error.first(), StoreError::PositionMoved { .. });
        if moved && self.is_ingester() {
            return at_work();
        }
        coded(&KernelError::Store(error.clone()))
    }
}

/// What the host is told as `handler` waits for what is away, for `error`, `next` its
/// place on `stream`.
pub(crate) fn held(
    handler: &str,
    (stream, next): (&StreamKey, Option<u64>),
    error: &CodedError,
    alert: bool,
) -> Failed {
    let why = fault_of_kernel(&KernelError::Router(error.clone()));
    Failed {
        subscription: handler.to_string(),
        stream: stream.cover().clone(),
        sequence: next,
        cause: why.cause,
        status: why.status,
        outcome: Outcome::Held { alert },
    }
}

/// The cause that the hub gives a store that lost an event ([`Handler::coded`]).
/// Every other damage is met by a call of the store's, which reports it.
const LOST_EVENT: &str = "angzarr-bus-predecessor-missing";

/// Why the event of `letter` failed, for whoever asked for what waits behind it.
fn why(letter: &Letter) -> CodedError {
    let reason = (letter.failure.reasons.items.first()).cloned();
    let reason = reason.unwrap_or_default();
    let key = AngzarrReason::from_str_name(&reason.code);
    let code = key.and_then(|key| key.surface()?.status());
    CodedError::from_diagnostic(code.unwrap_or(Code::Internal), &reason)
}

/// The sequence of `book`'s one event.
fn sequence_of(book: &Book) -> u64 {
    book.next().saturating_sub(1)
}

/// `book`'s event `page` is done with, `answer`ed so.
fn gone_past(book: &Book, page: &EventPage, answer: Answered) -> Handled<Answered> {
    let answer = match tombstone::is(page) {
        true => Answered::Deleted,
        false => answer,
    };
    let next = book.next();
    Handled::To { next, answer }
}

/// The answer for an event that is not given now ([`GivenAlone`]).
fn not_now() -> Handled<Answered> {
    let error = CodedError::from_diagnostic(Code::Unavailable, &GivenAlone.to_wire());
    Handled::Away(error, 1)
}

/// Why an event is not given now: others of its handler were open together when
/// their program ended, and are given one by one. No failure, and told to nobody.
#[derive(Debug)]
pub(crate) struct GivenAlone;

impl std::fmt::Display for GivenAlone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for GivenAlone {
    fn code(&self) -> &str {
        code!("others-given-alone")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        Vec::new()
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

#[cfg(test)]
#[path = "event_handler.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "hangs.test.rs"]
mod hangs_tests;

#[cfg(test)]
#[path = "given_alone.test.rs"]
mod given_alone_tests;

#[cfg(test)]
#[path = "duplicates.test.rs"]
mod duplicates_tests;
