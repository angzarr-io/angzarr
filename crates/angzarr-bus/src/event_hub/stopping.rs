//! [`Stopping`]: what a stopped handler still owes, saved last.

use std::collections::{HashMap, HashSet};
use std::future::Future as _;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use angzarr_ports::{Mark, StoreError, Touched, Waiting};

use super::reader::{locked, Mail};
use super::roots::Roots;
use super::{Answer, Handler, Positions, StreamKey};
use crate::component::{Hold, Stopped};

/// How many marks one write of a stop holds: a disk nearly full refuses a
/// large write where a small one lands, a store is held for as long as one
/// takes, and one refused costs its own streams alone.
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
    pub held: Option<Hold>,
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

/// What was told of a stream, and why it is held.
type Told = HashMap<StreamKey, (u64, Option<Hold>)>;

impl<H: Handler> Stopping<H> {
    /// How many of the handler's tasks the host's executor dropped before
    /// their end.
    pub fn lost(&self) -> usize {
        self.stopped.lost
    }

    /// Save what is owed: once nothing commits any more, and before the
    /// stores close. Every stream told of and not read to its end is given
    /// its waiting mark, those committed since the handler stopped among
    /// them; the messages of every stream not left unsaved are answered; and
    /// what is left is named, in no order.
    ///
    /// The marks are written in pieces. A piece that is refused is tried once
    /// more, and then its streams are [`Saved::Not`]. A stream another process
    /// moved meanwhile is marked from where it stands now, if anything is
    /// still owed there.
    pub async fn mark(mut self) -> Vec<Unhandled> {
        let mut told = self.told();
        // Its callers are woken as it goes: outside the lock.
        let roots = std::mem::replace(&mut *locked(&self.mail), Roots::new());
        let waiting = roots.into_waiting();
        for (stream, head, _) in &waiting {
            tell(&mut told, stream.clone(), *head, None);
        }
        let mut left = Vec::new();
        for (stream, (head, held)) in told {
            left.extend(self.owed(stream, head, held).await);
        }
        let mut owed = left.into_iter();
        let mut left = Vec::new();
        while owed.len() > 0 {
            let piece = owed.by_ref().take(PIECE).collect();
            left.extend(self.saved(piece).await);
        }
        let unsaved = left.iter().filter(|one| one.saved == Saved::Not);
        let unsaved: HashSet<&StreamKey> = unsaved.map(|one| &one.stream).collect();
        for (stream, _, ticket) in waiting {
            if !unsaved.contains(&stream) {
                ticket.give(Answer::Done);
            }
        }
        left
    }

    /// The streams the component left, and those committed since it ended.
    fn told(&mut self) -> Told {
        let mut told = Told::new();
        for behind in std::mem::take(&mut self.stopped.unhandled) {
            if let Ok(stream) = StreamKey::try_from(&behind.stream) {
                tell(&mut told, stream, behind.head, behind.hold);
            }
        }
        let since = pin!(self.stopped.events.next());
        let since = match since.poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(since) => since,
            Poll::Pending => Vec::new(),
        };
        for Touched { stream, head, .. } in since {
            match StreamKey::try_from(&stream) {
                Ok(key) if self.handler.wants(&stream) => tell(&mut told, key, head, None),
                _ => {}
            }
        }
        told
    }

    /// What is owed on `stream`, if anything; none of it saved yet but a mark
    /// that already stands.
    async fn owed(&self, stream: StreamKey, head: u64, held: Option<Hold>) -> Option<Unhandled> {
        let position = self.positions.position(&stream).await.ok();
        if position.is_none() {
            return Some(self.unread(stream, head, held).await);
        }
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

    /// `stream`, the handler's position on which could not be read, marked in a
    /// write of its own: the mark may be kept elsewhere than the position, and
    /// a refusal costs no other stream.
    async fn unread(&self, stream: StreamKey, head: u64, held: Option<Hold>) -> Unhandled {
        let mut one = Unhandled {
            stream,
            from: None,
            head,
            held,
            saved: Saved::Not,
        };
        if self.positions.save(&[mark_at(&one, 0)]).await.is_ok() {
            one.saved = Saved::Now;
        }
        one
    }

    /// `piece` with those not marked yet marked, in one write; without those
    /// another process has handled since they were read.
    async fn saved(&self, mut piece: Vec<Unhandled>) -> Vec<Unhandled> {
        let mut refused = false;
        loop {
            let marks: Vec<Mark<'_>> = piece.iter().filter_map(mark_of).collect();
            if marks.is_empty() {
                return piece;
            }
            let Err(error) = self.positions.save(&marks).await else {
                let marked = piece.iter_mut().filter(|one| mark_of(one).is_some());
                marked.for_each(|one| one.saved = Saved::Now);
                return piece;
            };
            if self.moved(&mut piece, &error).await {
                continue;
            }
            if refused {
                return piece;
            }
            refused = true;
        }
    }

    /// Whether `error` says that a stream of `piece` has moved since it was
    /// read, and it has: that one is read again, and goes if nothing is owed.
    async fn moved(&self, piece: &mut Vec<Unhandled>, error: &StoreError) -> bool {
        let StoreError::PositionMoved { stream, .. } = error.first() else {
            return false;
        };
        let at = (piece.iter()).position(|one| one.stream.cover() == &**stream);
        let Some(one) = at.map(|at| piece.swap_remove(at)) else {
            return false;
        };
        let from = one.from;
        let owed = self.owed(one.stream, one.head, one.held).await;
        // One that says it moved and did not would be asked again for ever.
        let moved = (owed.as_ref()).is_none_or(|one| one.from != from || one.saved != Saved::Not);
        piece.extend(owed);
        moved
    }
}

/// `stream` told of at `head`, the highest kept, held by `held`.
fn tell(told: &mut Told, stream: StreamKey, head: u64, held: Option<Hold>) {
    let (at, why) = told.entry(stream).or_default();
    *at = (*at).max(head);
    *why = why.take().or(held);
}

/// The mark `one` is to be given: none where one stands, or its position is
/// not known.
fn mark_of(one: &Unhandled) -> Option<Mark<'_>> {
    let from = one.from.filter(|_| one.saved == Saved::Not)?;
    Some(mark_at(one, from))
}

/// What says that `one` waits, the handler at `from` on it.
fn mark_at(one: &Unhandled, from: u64) -> Mark<'_> {
    let held = one.held.as_ref();
    Mark {
        stream: one.stream.at(),
        expected: from,
        next: from,
        waiting: Some(held.map_or(Waiting::Unfinished, |hold| {
            Waiting::of(&hold.error.key, hold.target.as_deref())
        })),
    }
}
