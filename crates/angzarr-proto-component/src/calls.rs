//! What one stream of `CommandHandlerService` hands business logic, whole.
//!
//! Over gRPC a command or a fact goes out in parts, one event in a message,
//! the input last (handler-contract.md section 9). [`HandleCall`] and
//! [`RecordCall`] are those parts gathered: what the service's trait takes, so
//! logic in this process is called with it and nothing is taken apart, and
//! what the generated gRPC client and server make parts of and gather again
//! ([`Parts`]).

use angzarr_proto::v1::{
    CommandBook, Cover, EventBook, EventPage, ReferenceBook, Sequence, Snapshot,
};
use prost_types::Timestamp;

use crate::v1::{
    handle_request, record_request, CommandToDecide, FactToRecord, HandleRequest, RecordRequest,
    UpcastRequest,
};

/// A command and the stream it addresses: one stream of `Handle`, gathered.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HandleCall {
    /// The stream: its starting state, if one is offered, and every event
    /// after it.
    pub history: EventBook,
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
    pub history: EventBook,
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
                    let history = history(call.history, command.cover.clone());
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
                    let history = history(call.history, fact.cover.clone());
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

/// `history` starts at `snapshot`, unless it has started.
fn starts(history: &mut EventBook, snapshot: Snapshot) -> Option<()> {
    let started = history.snapshot.is_some() || !history.pages.is_empty();
    (!started).then(|| history.snapshot = Some(snapshot))
}

/// `history` goes on with `page`, unless it holds one of that sequence or a later one.
fn goes_on(history: &mut EventBook, page: EventPage) -> Option<()> {
    let follows = page.plain_sequence() >= head(history.snapshot.as_ref(), &history.pages);
    follows.then(|| history.pages.push(page))
}

/// `sent`, a history as it came, on `cover`'s stream, and its head
/// (`EventBook.next_sequence`): one past its last event, past its snapshot
/// where no event follows, else 0 (handler-contract.md section 5).
fn history(sent: EventBook, cover: Option<Cover>) -> EventBook {
    let next_sequence = Some(Sequence::at(head(sent.snapshot.as_ref(), &sent.pages)));
    EventBook {
        cover,
        next_sequence,
        ..sent
    }
}

fn head(snapshot: Option<&Snapshot>, pages: &[EventPage]) -> u64 {
    let last = pages.last().map(EventPage::plain_sequence);
    last.or(snapshot.map(Snapshot::plain_sequence))
        .map_or(0, |last| last.saturating_add(1))
}

#[cfg(test)]
#[path = "calls.test.rs"]
mod tests;
