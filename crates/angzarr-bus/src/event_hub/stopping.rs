//! [`Stopping`]: what a stopped handler still owes, saved last.

use std::collections::HashMap;
use std::future::Future as _;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use angzarr_ports::{Mark, StoreError, Touched, Waiting};
use angzarr_proto::CodedError;

use super::reader::{locked, Mail, Reply};
use super::{Answer, Handler, Positions, StreamKey};
use crate::component::Stopped;

/// How many marks one write of a stop holds.
pub(super) const PIECE: usize = 256;

/// A handler that has stopped, and has yet to save what it owes.
pub struct Stopping<H> {
    pub(super) handler: Arc<H>,
    pub(super) positions: Arc<dyn Positions>,
    pub(super) mail: Arc<Mail>,
    pub(super) stopped: Stopped,
}

/// One stream a stopped handler still owes something.
#[derive(Clone, Debug, PartialEq)]
pub struct Unhandled {
    /// The stream.
    pub stream: StreamKey,
    /// The handler's position there; none where it could not be read.
    pub from: Option<u64>,
    /// The stream's head, as far as the hub was told.
    pub head: u64,
    /// The failure that holds it; none where it only waited its turn.
    pub held: Option<CodedError>,
    /// Whether the next start goes on with it.
    pub saved: Saved,
}

/// Whether a stream's waiting mark is in the handler's store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Saved {
    /// It was there before the stop: readiness has been naming it.
    Before,
    /// The stop saved it.
    Now,
    /// It could not be saved. The stream waits for its next event, for its
    /// feed to bring the message again, or for a person.
    Not,
}

/// The messages that wait on one stream.
type Tickets = Vec<Box<dyn Reply>>;

/// What was told of a stream, and why it is held.
type Told = HashMap<StreamKey, (u64, Option<CodedError>)>;

impl<H: Handler> Stopping<H> {
    /// How many of the handler's tasks the host's executor dropped before
    /// their end.
    pub fn lost(&self) -> usize {
        self.stopped.lost
    }

    /// Save what is owed: once nothing commits any more, and before the
    /// stores close. Every stream told of and not read to its end is given
    /// its waiting mark, those committed since the handler stopped among
    /// them, in one write; the messages of the streams saved are answered;
    /// and what is left is named, in no order.
    ///
    /// A stream another process moved meanwhile is left out: it is handled
    /// there.
    pub async fn mark(mut self) -> Vec<Unhandled> {
        let mut tickets: HashMap<StreamKey, Tickets> = HashMap::new();
        let mut told = self.told();
        for (stream, head, ticket) in locked(&self.mail).take() {
            tell(&mut told, stream.clone(), head, None);
            tickets.entry(stream).or_default().push(ticket);
        }
        let mut done = |stream: &StreamKey| {
            let tickets = tickets.remove(stream).unwrap_or_default();
            (tickets.into_iter()).for_each(|ticket| ticket.give(Answer::Done));
        };
        let mut left = Vec::with_capacity(told.len().min(PIECE));
        for (stream, (head, held)) in told {
            match self.owed(stream.clone(), head, held).await {
                Some(owed) => left.push(owed),
                None => done(&stream),
            }
        }
        self.save(&mut left).await;
        let saved = left.iter().filter(|one| one.saved != Saved::Not);
        saved.for_each(|one| done(&one.stream));
        left
    }

    /// The streams the component left, and those committed since it ended.
    fn told(&mut self) -> Told {
        let mut told = Told::new();
        for behind in std::mem::take(&mut self.stopped.unhandled) {
            if let Ok(stream) = StreamKey::try_from(&behind.stream) {
                let held = behind.hold.map(|hold| hold.error);
                tell(&mut told, stream, behind.head, held);
            }
        }
        let since = pin!(self.stopped.events.next());
        let since = match since.poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(since) => since,
            Poll::Pending => Vec::new(),
        };
        for Touched { stream, head } in since {
            match StreamKey::try_from(&stream) {
                Ok(key) if self.handler.wants(&stream) => tell(&mut told, key, head, None),
                _ => {}
            }
        }
        told
    }

    /// What is owed on `stream`, if anything; none of it saved yet but a mark
    /// that already stands.
    async fn owed(
        &self,
        stream: StreamKey,
        head: u64,
        held: Option<CodedError>,
    ) -> Option<Unhandled> {
        let position = self.positions.position(&stream).await.ok();
        let marked = position.as_ref().is_some_and(|at| at.waiting.is_some());
        let from = position.map(|at| at.next);
        if !marked && from.is_some_and(|from| from >= head) {
            return None;
        }
        Some(Unhandled {
            stream,
            from,
            head: head.max(from.unwrap_or_default()),
            held,
            saved: if marked { Saved::Before } else { Saved::Not },
        })
    }

    /// Mark those of `left` that are not, in one write, again without any
    /// that has moved since it was read. That one goes from `left`.
    async fn save(&self, left: &mut Vec<Unhandled>) {
        loop {
            let marks: Vec<Mark<'_>> = left.iter().filter_map(mark_of).collect();
            if marks.is_empty() {
                return;
            }
            let Err(error) = self.positions.save(&marks).await else {
                let marked = left.iter_mut().filter(|one| mark_of(one).is_some());
                marked.for_each(|one| one.saved = Saved::Now);
                return;
            };
            let StoreError::PositionMoved { stream, .. } = error.first() else {
                return;
            };
            let before = left.len();
            left.retain(|one| one.stream.cover() != &**stream);
            if left.len() == before {
                return;
            }
        }
    }
}

/// `stream` told of at `head`, the highest kept, held by `held`.
fn tell(told: &mut Told, stream: StreamKey, head: u64, held: Option<CodedError>) {
    let (at, why) = told.entry(stream).or_default();
    *at = (*at).max(head);
    *why = why.take().or(held);
}

/// The mark `one` is to be given: none where one stands, or its position is
/// not known.
fn mark_of(one: &Unhandled) -> Option<Mark<'_>> {
    let from = one.from.filter(|_| one.saved == Saved::Not)?;
    let held = one.held.as_ref();
    Some(Mark {
        stream: one.stream.at(),
        expected: from,
        next: from,
        waiting: Some(held.map_or(Waiting::Unfinished, |error| {
            Waiting::Failed(error.key.clone())
        })),
    })
}
