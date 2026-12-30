//! What one stream of `CommandHandlerService` hands business logic, whole.
//!
//! Over gRPC a command or a fact goes out in parts, one event in a message,
//! the input last (handler-contract.md section 9). [`HandleCall`] and
//! [`RecordCall`] are those parts gathered: what the service's trait takes, so
//! logic in this process is called with it and nothing is taken apart, and
//! what the generated gRPC client and server make parts of and gather again
//! ([`Parts`]).
//!
//! A policy and a projector get the events of one delivery in one stream, each
//! answered before the next is sent (section 9.1). [`EventCall`] is one of them, so
//! the trait's method is called once for each event wherever the logic runs, and
//! [`Delivery`] is what the gRPC client keeps from one call to the next: the stream.

use std::any::Any;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::{CommandBook, Cover, EventPage, ReferenceBook, Sequence, Snapshot};
use prost_types::Timestamp;

use crate::v1::{
    handle_request, project_request, react_request, record_request, CommandToDecide, FactToRecord,
    HandleRequest, ProjectRequest, ProjectResponse, ReactRequest, ReactResponse, RecordRequest,
    UpcastRequest,
};

/// What an aggregate's logic is given of its stream: the state it starts from, if
/// one is offered, and every event after that.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct History {
    /// The stream.
    pub cover: Option<Cover>,
    /// The starting state.
    pub snapshot: Option<Snapshot>,
    /// The events after it, in sequence order.
    pub pages: Vec<EventPage>,
}

impl History {
    /// The sequence that the stream's next event takes: one past its last event,
    /// past its snapshot where no event follows, else 0 (handler-contract.md
    /// section 5).
    pub fn head(&self) -> u64 {
        head(self.snapshot.as_ref(), &self.pages)
    }
}

/// One event for a policy or a projector to handle, and the delivery that it is of.
#[derive(Clone, Debug, Default)]
pub struct EventCall {
    /// The event's stream.
    pub cover: Cover,
    /// The event, upcast.
    pub event: EventPage,
    /// The delivery that it is of; by default, one of this event alone.
    pub delivery: Delivery,
}

/// What a client of logic elsewhere keeps between the events of one delivery: its
/// open stream. A clone is of the same one, and the last to be dropped ends it.
/// Logic in this process has no use for it.
#[derive(Clone, Default)]
pub struct Delivery {
    kept: Arc<Mutex<Option<Kept>>>,
    goes_on: bool,
}

type Kept = Box<dyn Any + Send>;

impl std::fmt::Debug for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = f.debug_struct("Delivery");
        shown
            .field("goes_on", &self.goes_on)
            .finish_non_exhaustive()
    }
}

impl Delivery {
    /// It, for its next event: another comes after that one, if it `goes_on`.
    pub fn at(&self, goes_on: bool) -> Delivery {
        let kept = Arc::clone(&self.kept);
        Delivery { kept, goes_on }
    }

    /// Whether another event comes after this one.
    pub fn goes_on(&self) -> bool {
        self.goes_on
    }

    /// Keeps `open` for the next event.
    pub fn keep<T: Send + 'static>(&self, open: T) {
        *self.kept() = Some(Box::new(open));
    }

    /// What was kept, once.
    pub fn take<T: 'static>(&self) -> Option<T> {
        let kept = self.kept().take()?;
        kept.downcast().ok().map(|kept| *kept)
    }

    fn kept(&self) -> MutexGuard<'_, Option<Kept>> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A command and the stream it addresses: one stream of `Handle`, gathered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HandleCall {
    /// The stream: its starting state, if one is offered, and every event
    /// after it.
    pub history: History,
    /// An AGGREGATE_HANDLES command's window (`HandleRequest.window`).
    pub window: Vec<EventPage>,
    /// The command as the coordinator holds it.
    pub command: CommandBook,
    /// When the command was accepted.
    pub recorded_at: Option<Timestamp>,
}

/// A fact and the stream it addresses: one stream of `Record`, gathered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordCall {
    /// As [`HandleCall::history`].
    pub history: History,
    /// The fact as the coordinator holds it.
    pub fact: ReferenceBook,
    /// When the fact was accepted.
    pub recorded_at: Option<Timestamp>,
}

/// The payloads of one load that are to be upcast, or the one lone payload:
/// one stream of `Upcast`, gathered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpcastCall {
    /// Each payload, an event in the order of its stream.
    pub payloads: Vec<UpcastRequest>,
}

/// What a stream's parts are of: taken apart as it is sent, and gathered as
/// it comes.
pub trait Parts<Part>: Sized {
    /// Its parts, in the order that they are sent in.
    fn parts(&self) -> Vec<Part>;

    /// `parts`, in the order that they came in, whole again; `None` where the
    /// part that says that the rest is whole is not the last, once, or a part
    /// is out of its place: a history's snapshot, at most one, comes before its
    /// events, those before the window, and each event's sequence is past the
    /// one before it.
    fn gathered(parts: Vec<Part>) -> Option<Self>;
}

impl Parts<HandleRequest> for HandleCall {
    fn parts(&self) -> Vec<HandleRequest> {
        use handle_request::Part;
        let decide = CommandToDecide {
            command: Some(self.command.clone()),
            recorded_at: self.recorded_at,
        };
        let snapshot = self.history.snapshot.iter().cloned().map(Part::Snapshot);
        snapshot
            .chain(self.history.pages.iter().cloned().map(Part::Event))
            .chain(self.window.iter().cloned().map(Part::Window))
            .chain([Part::Command(decide)])
            .map(|part| HandleRequest { part: Some(part) })
            .collect()
    }

    fn gathered(parts: Vec<HandleRequest>) -> Option<HandleCall> {
        use handle_request::Part;
        let mut call = HandleCall::default();
        let mut parts = parts.into_iter();
        while let Some(part) = parts.next() {
            match part.part? {
                Part::Snapshot(_) | Part::Event(_) if !call.window.is_empty() => return None,
                Part::Snapshot(snapshot) => starts(&mut call.history, snapshot)?,
                Part::Event(page) => goes_on(&mut call.history, page)?,
                Part::Window(page) if page.plain_sequence() < head(None, &call.window) => {
                    return None;
                }
                Part::Window(page) => call.window.push(page),
                Part::Command(CommandToDecide {
                    command,
                    recorded_at,
                }) => {
                    let (command, recorded_at) = (command?, recorded_at);
                    let cover = command.cover.clone();
                    let history = History {
                        cover,
                        ..call.history
                    };
                    return parts.next().is_none().then_some(HandleCall {
                        history,
                        command,
                        recorded_at,
                        ..call
                    });
                }
            }
        }
        None
    }
}

impl Parts<RecordRequest> for RecordCall {
    fn parts(&self) -> Vec<RecordRequest> {
        use record_request::Part;
        let record = FactToRecord {
            fact: Some(self.fact.clone()),
            recorded_at: self.recorded_at,
        };
        let snapshot = self.history.snapshot.iter().cloned().map(Part::Snapshot);
        snapshot
            .chain(self.history.pages.iter().cloned().map(Part::Event))
            .chain([Part::Fact(record)])
            .map(|part| RecordRequest { part: Some(part) })
            .collect()
    }

    fn gathered(parts: Vec<RecordRequest>) -> Option<RecordCall> {
        use record_request::Part;
        let mut call = RecordCall::default();
        let mut parts = parts.into_iter();
        while let Some(part) = parts.next() {
            match part.part? {
                Part::Snapshot(snapshot) => starts(&mut call.history, snapshot)?,
                Part::Event(page) => goes_on(&mut call.history, page)?,
                Part::Fact(FactToRecord { fact, recorded_at }) => {
                    let (fact, recorded_at) = (fact?, recorded_at);
                    let cover = fact.cover.clone();
                    let history = History {
                        cover,
                        ..call.history
                    };
                    return parts.next().is_none().then_some(RecordCall {
                        history,
                        fact,
                        recorded_at,
                    });
                }
            }
        }
        None
    }
}

/// Its close alone says that a load is whole, and one of nothing is one.
impl Parts<UpcastRequest> for UpcastCall {
    fn parts(&self) -> Vec<UpcastRequest> {
        self.payloads.clone()
    }

    fn gathered(payloads: Vec<UpcastRequest>) -> Option<UpcastCall> {
        Some(UpcastCall { payloads })
    }
}

/// One part of a stream of [`EventCall`]s, and what each is answered with.
pub trait EventPart: Sized {
    /// What answers one event.
    type Answer;

    /// The parts that open a stream: the event stream's name, and the first event.
    fn opening(call: &EventCall) -> [Self; 2] {
        [Self::cover(call.cover.clone()), Self::event(call)]
    }

    /// The part that says whose events follow.
    fn cover(cover: Cover) -> Self;

    /// The part of `call`'s event.
    fn event(call: &EventCall) -> Self;

    /// What `self`, the next part of a stream of `cover`'s events, brings: its cover,
    /// kept there, or an event. An error, where it is out of its place: the cover
    /// comes first, and once.
    fn taken(self, cover: &mut Option<Cover>) -> Result<Option<EventCall>, OutOfPlace>;

    /// Which event `answer` answers.
    fn answers(answer: &mut Self::Answer) -> &mut Option<Sequence>;
}

/// A part of a stream that is not where it belongs, or empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutOfPlace;

macro_rules! event_part {
    ($request:ident, $module:ident, $answer:ident) => {
        impl EventPart for $request {
            type Answer = $answer;

            fn cover(cover: Cover) -> $request {
                let part = Some($module::Part::Cover(cover));
                $request { part }
            }

            fn event(call: &EventCall) -> $request {
                let part = Some($module::Part::Event(call.event.clone()));
                $request { part }
            }

            fn taken(self, cover: &mut Option<Cover>) -> Result<Option<EventCall>, OutOfPlace> {
                match (self.part, &cover) {
                    (Some($module::Part::Cover(first)), None) => {
                        *cover = Some(first);
                        Ok(None)
                    }
                    (Some($module::Part::Event(event)), Some(cover)) => Ok(Some(EventCall {
                        cover: cover.clone(),
                        event,
                        delivery: Delivery::default(),
                    })),
                    _ => Err(OutOfPlace),
                }
            }

            fn answers(answer: &mut $answer) -> &mut Option<Sequence> {
                &mut answer.sequence
            }
        }
    };
}

event_part!(ProjectRequest, project_request, ProjectResponse);
event_part!(ReactRequest, react_request, ReactResponse);

/// `history` starts at `snapshot`, unless it has started.
fn starts(history: &mut History, snapshot: Snapshot) -> Option<()> {
    let started = history.snapshot.is_some() || !history.pages.is_empty();
    (!started).then(|| history.snapshot = Some(snapshot))
}

/// `history` goes on with `page`, unless it holds one of that sequence or a later one.
fn goes_on(history: &mut History, page: EventPage) -> Option<()> {
    let follows = page.plain_sequence() >= head(history.snapshot.as_ref(), &history.pages);
    follows.then(|| history.pages.push(page))
}

fn head(snapshot: Option<&Snapshot>, pages: &[EventPage]) -> u64 {
    let last = pages.last().map(EventPage::plain_sequence);
    last.or(snapshot.map(Snapshot::plain_sequence))
        .map_or(0, |last| last.saturating_add(1))
}

#[cfg(test)]
#[path = "calls.test.rs"]
mod tests;
