//! A broker in memory, as JetStream is one: it keeps every message until it is done,
//! gives one that has had no answer for 30 seconds to whoever asks, and waits as long
//! again for one that it is told is worked on. It gives its copies their messages in
//! turn. A [`Flaw`] has it get one thing wrong.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_bus::contract::Broker;
use angzarr_bus::event_hub::{Answer, Brought, Feed, Notice, Prefetch, StreamKey, Unreadable};
use angzarr_bus::{format, Scope, Time};
use angzarr_ports::trace::{taken, TraceContext};
use angzarr_ports::{BoxFuture, SignedDuration, StoreError, Timestamp};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::{Cover, EventPage};
use tokio::sync::Notify;
use tokio::time::Instant;

/// How long it waits for an answer.
const ACK_WAIT: Duration = Duration::from_secs(30);

/// What a broker or its driver gets wrong: one thing each.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Flaw {
    /// A message does not carry its event, or loses it when it comes again.
    Hollow,
    HollowAgain,
    /// A message loses its trace, or has it no more when it comes again.
    Traceless,
    TracelessAgain,
    /// A message that comes again says that it is the first time, or one says so of none.
    SaysFirst,
    SaysAgain,
    /// A message asks for no answer.
    NoTicket,
    /// What is asked for again comes at once, or never.
    TooSoon,
    NeverAgain,
    /// What a copy leaves waits as if it had failed.
    LeftWaits,
    /// What a copy had is forgotten once it was sent to it.
    SentIsDone,
    /// What is done comes again, or counts as with its copy.
    DoneIsKept,
    DoneIsHeld,
    /// Each copy is given every message, or one of them all.
    Broadcast,
    OneHasAll,
    /// Nobody tells it that a message is worked on.
    KeepsNothing,
    /// A damaged copy is dropped, told as a sound one with no event, or does not say
    /// whose it is.
    DropsDamaged,
    DamagedAsNotice,
    DamagedIsNameless,
    /// An event loses the name of its format, or is told as sound though the message names
    /// another.
    Formatless,
    AnyFormat,
    /// An event that is announced is told as if it came whole.
    AnnouncedAsWhole,
    /// It lets no more than a thousand messages wait.
    SmallWindow,
    /// It drops a message at its twentieth delivery.
    LimitedDeliveries,
    /// A copy is sent all there is, or what it gave back counts as with it.
    NoPrefetch,
    GivenBackIsHeld,
    /// A copy that waits hears nothing of an answer that made room.
    NotWoken,
    /// Its consumer has what the first copy reads, whatever a later one does.
    KeepsItsScope,
}

/// One message.
struct Message {
    stream: StreamKey,
    sequence: u64,
    /// None where it is damaged, or names another format than its message.
    page: Option<EventPage>,
    trace: Option<Arc<TraceContext>>,
    /// The copy that has it.
    with: Option<u64>,
    deliveries: u32,
    /// The copy that gave it back last.
    given_back: Option<u64>,
    /// When it may be given to who asks; none, it was given to nobody yet.
    from: Option<Instant>,
}

#[derive(Default)]
struct State {
    /// How many there have been: each its number.
    sent: u64,
    messages: BTreeMap<u64, Message>,
    copies: Vec<u64>,
    /// What the consumer has.
    scope: Option<Scope>,
    /// How many copies there have been.
    opened: u64,
    /// The copy that is given the next message.
    turn: usize,
}

struct Shared {
    flaw: Option<Flaw>,
    state: Mutex<State>,
    changed: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn has(&self, flaw: Flaw) -> bool {
        self.flaw == Some(flaw)
    }

    fn put(&self, stream: &Cover, sequence: u64, page: Option<EventPage>, format: Option<&str>) {
        let says = |page: &EventPage| self.has(Flaw::AnyFormat) || format::is_said(page, format);
        let mut page = page.filter(says);
        if let Some(page) = page.as_mut().filter(|_| self.has(Flaw::Formatless)) {
            page.serialization = None;
        }
        let trace = taken();
        let mut state = self.state();
        let copies = match self.has(Flaw::Broadcast) {
            true => state.copies.iter().copied().map(Some).collect(),
            false => vec![None],
        };
        for with in copies {
            state.sent += 1;
            let number = state.sent;
            let message = Message {
                stream: StreamKey::try_from(stream).expect("a stream"),
                sequence,
                page: page.clone(),
                trace: trace.clone(),
                with,
                deliveries: 0,
                given_back: None,
                from: None,
            };
            state.messages.insert(number, message);
        }
        drop(state);
        self.changed.notify_waiters();
    }
}

/// See the module.
pub struct Model(Arc<Shared>);

impl Model {
    pub fn sound() -> Model {
        Model::with(None)
    }

    pub fn flawed(flaw: Flaw) -> Model {
        Model::with(Some(flaw))
    }

    fn with(flaw: Option<Flaw>) -> Model {
        Model(Arc::new(Shared {
            flaw,
            state: Mutex::default(),
            changed: Notify::new(),
        }))
    }
}

impl Broker for Model {
    type Feed = Copy;

    async fn made(&mut self, _: SignedDuration) {}

    async fn copy(&self, scope: &Scope, prefetch: Prefetch) -> Copy {
        let mut state = self.0.state();
        if state.scope.is_none() || !self.0.has(Flaw::KeepsItsScope) {
            state.scope = Some(scope.clone());
        }
        state.opened += 1;
        let copy = state.opened;
        state.copies.push(copy);
        Copy {
            copy,
            prefetch: match self.0.has(Flaw::NoPrefetch) {
                true => usize::MAX,
                false => prefetch.0.get(),
            },
            broker: Arc::clone(&self.0),
        }
    }

    async fn publish(&self, stream: &Cover, event: &EventPage) {
        let page = Some(event.clone());
        let format = Some(format::of(event));
        self.0.put(stream, event.plain_sequence(), page, format);
    }

    async fn publish_named(&self, stream: &Cover, event: &EventPage, name: Option<&str>) {
        let page = Some(event.clone());
        self.0.put(stream, event.plain_sequence(), page, name);
    }

    async fn publish_damaged(&self, stream: &Cover, sequence: u64) {
        self.0.put(stream, sequence, None, None);
    }

    fn time(&self) -> Arc<dyn Time> {
        Arc::new(Clock)
    }
}

/// A copy's feed.
pub struct Copy {
    copy: u64,
    prefetch: usize,
    broker: Arc<Shared>,
}

impl Drop for Copy {
    fn drop(&mut self) {
        self.broker.state().copies.retain(|copy| *copy != self.copy);
        self.broker.changed.notify_waiters();
    }
}

impl Copy {
    /// Whether this copy holds all that it may.
    fn is_full(&self, state: &State) -> bool {
        let me = Some(self.copy);
        let back = self.broker.has(Flaw::GivenBackIsHeld);
        let held = state.messages.values().filter(|one| {
            let with = one.with == me && one.from.is_some();
            with || (back && one.given_back == me)
        });
        held.count() >= self.prefetch
    }

    /// Whether the consumer has `message`.
    fn has(state: &State, message: &Message) -> bool {
        let scope = state.scope.as_ref().expect("a copy was opened");
        scope
            .aggregates()
            .contains(&message.stream.cover().aggregate)
    }

    /// The copy that is given the next message.
    fn next_in_turn(&self, state: &State) -> Option<u64> {
        let copies = &state.copies;
        let first = match self.broker.has(Flaw::OneHasAll) {
            true => 0,
            false => state.turn,
        };
        copies.get(first % copies.len()).copied()
    }

    /// The number of the message that this copy is given now, if it is given one; or
    /// when there is one again.
    fn given(&self, state: &mut State) -> Result<u64, Option<Instant>> {
        let now = Instant::now();
        let broadcast = self.broker.has(Flaw::Broadcast);
        if self.is_full(state) {
            // It passes its turn on.
            if self.next_in_turn(state) == Some(self.copy) && state.copies.len() > 1 {
                state.turn += 1;
                self.broker.changed.notify_waiters();
            }
            return Err(None);
        }
        // One is the copy's whose turn it is, new or sent again.
        let mine = broadcast || self.next_in_turn(state) == Some(self.copy);
        let waiting = state.messages.values().filter(|one| one.from.is_some());
        let full = self.broker.has(Flaw::SmallWindow) && waiting.count() >= 1_000;
        let mut next = None;
        for (number, message) in &state.messages {
            let others = broadcast && message.with != Some(self.copy);
            if others || !Copy::has(state, message) {
                continue;
            }
            match message.from {
                None if !full && mine => return Ok(*number),
                Some(from) if from <= now && mine => return Ok(*number),
                None => {}
                Some(from) if from <= now => {}
                Some(from) => next = Some(next.map_or(from, |next: Instant| next.min(from))),
            }
        }
        Err(next)
    }

    /// The message `number` as this copy is sent it.
    fn sent(&self, state: &mut State, number: u64) -> Option<Brought<u64>> {
        let has = |flaw| self.broker.has(flaw);
        let message = state.messages.get_mut(&number).expect("it was given");
        let first = message.from.is_none();
        message.from = Some(Instant::now() + ACK_WAIT);
        message.with = Some(self.copy);
        message.given_back = None;
        message.deliveries += 1;
        let dropped = has(Flaw::LimitedDeliveries) && message.deliveries >= 20;
        let hollow = has(Flaw::Hollow) || (has(Flaw::HollowAgain) && !first);
        let (stream, sequence) = (message.stream.clone(), message.sequence);
        let page = message.page.clone();
        let loses = has(Flaw::Traceless) || (has(Flaw::TracelessAgain) && !first);
        let trace = message.trace.clone().filter(|_| !loses);
        let redelivered = has(Flaw::SaysAgain) || (!first && !has(Flaw::SaysFirst));
        state.turn += 1;
        if has(Flaw::SentIsDone) || dropped {
            state.messages.remove(&number);
        }
        let notice = |pages| {
            Brought::Notice(Notice {
                stream: stream.clone(),
                head: sequence + 1,
                pages,
                trace: trace.clone(),
                redelivered,
                ticket: (!has(Flaw::NoTicket)).then_some(number),
            })
        };
        match page {
            Some(_) if hollow => Some(notice(Vec::new())),
            Some(page) if page.body.is_none() && !has(Flaw::AnnouncedAsWhole) => {
                Some(notice(Vec::new()))
            }
            Some(page) => Some(notice(vec![page])),
            None if has(Flaw::DropsDamaged) => {
                state.messages.remove(&number);
                None
            }
            None if has(Flaw::DamagedAsNotice) => Some(notice(Vec::new())),
            None => Some(Brought::Unreadable(Unreadable {
                event: (!has(Flaw::DamagedIsNameless)).then(|| (stream.clone(), sequence)),
                ticket: number,
            })),
        }
    }
}

impl Feed for Copy {
    type Ticket = u64;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<u64>, StoreError> {
        loop {
            let mut changed = std::pin::pin!(self.broker.changed.notified());
            changed.as_mut().enable();
            let until = {
                let mut state = self.broker.state();
                match self.given(&mut state) {
                    Ok(number) => {
                        let sent = self.sent(&mut state, number);
                        drop(state);
                        self.broker.changed.notify_waiters();
                        if let Some(brought) = sent {
                            return Ok(brought);
                        }
                        continue;
                    }
                    Err(until) => until,
                }
            };
            match until {
                Some(until) => drop(tokio::time::timeout_at(until, changed).await),
                None => changed.await,
            }
        }
    }

    async fn answer(&self, ticket: u64, answer: Answer) -> Result<(), StoreError> {
        let has = |flaw| self.broker.has(flaw);
        let mut state = self.broker.state();
        let forgotten = match answer {
            Answer::Done => !has(Flaw::DoneIsKept) && !has(Flaw::DoneIsHeld),
            Answer::Again(_) => has(Flaw::NeverAgain),
            Answer::Left => false,
        };
        if forgotten {
            state.messages.remove(&ticket);
        }
        if answer == Answer::Done && has(Flaw::DoneIsHeld) {
            return Ok(());
        }
        let after = match answer {
            Answer::Again(after) if !has(Flaw::TooSoon) => TimeLimit::from(after).into(),
            Answer::Left if has(Flaw::LeftWaits) => Duration::from_secs(3600),
            _ => Duration::ZERO,
        };
        if let Some(message) = state.messages.get_mut(&ticket) {
            message.from = Some(Instant::now() + after);
            message.given_back = Some(self.copy);
            // It waits with nobody.
            message.with = message.with.filter(|_| has(Flaw::Broadcast));
        }
        drop(state);
        if !has(Flaw::NotWoken) {
            self.broker.changed.notify_waiters();
        }
        Ok(())
    }

    async fn keep(&self) -> Result<Infallible, StoreError> {
        if self.broker.has(Flaw::KeepsNothing) {
            return std::future::pending().await;
        }
        loop {
            tokio::time::sleep(ACK_WAIT / 3).await;
            for message in self.broker.state().messages.values_mut() {
                if message.with == Some(self.copy) {
                    message.from = Some(Instant::now() + ACK_WAIT);
                }
            }
        }
    }
}

/// The host's time: tokio's, which a test pauses.
struct Clock;

impl Time for Clock {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        thread_local! {
            static STARTED: Instant = Instant::now();
        }
        STARTED.with(Instant::elapsed)
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
