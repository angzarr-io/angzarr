//! A round: streams that are given one turn each, and somebody who waits for the last
//! of these turns. So whoever has more streams than a component is to be told of at once
//! ([`Opening`]) tells of the next once these have made room.

use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_ports::{MaybeSend, Touched};
use angzarr_proto::v1::Cover;
use futures_channel::oneshot;

use super::local::{Message, Reach};
use super::Outcome;

/// Streams with more to do than their turn did, each with how far it goes.
pub type More = Vec<(Cover, u64)>;

/// The round that runs, as the dispatcher has it, and whether another may come.
#[derive(Default)]
pub(super) struct Rounds {
    /// As of [`Opening`].
    pub(super) open: bool,
    round: Option<Round>,
}

struct Round {
    /// Those that had no turn yet.
    left: HashSet<Cover>,
    more: More,
    done: oneshot::Sender<More>,
}

impl Rounds {
    /// A round of `streams`, which are waiting by now; at an end, if there is none.
    pub(super) fn begin(&mut self, streams: HashSet<Cover>, done: oneshot::Sender<More>) {
        self.round = Some(Round {
            left: streams,
            more: More::new(),
            done,
        });
        self.end_if_over();
    }

    /// Somebody else told of `stream`: it is not the round's any more, and what it has to
    /// do stays among what waits here. So a new event waits neither for the round's other
    /// turns nor for who waits for the round, and its stream keeps no other from a place.
    pub(super) fn told(&mut self, stream: &Cover) {
        if let Some(round) = &mut self.round {
            round.left.remove(stream);
        }
        self.end_if_over();
    }

    /// `stream` had a turn, which came to `how`: what the component does about it. A
    /// stream of the round with more to do goes back to who waits for the round, and not
    /// among those waiting here, where it would go before the round's next ones.
    pub(super) fn had_turn(&mut self, stream: &Cover, how: Outcome) -> Outcome {
        let Some(round) = &mut self.round else {
            return how;
        };
        if !round.left.remove(stream) {
            return how;
        }
        let how = match how {
            Outcome::At { next, end } if next < end => {
                round.more.push((stream.clone(), end));
                Outcome::At { next, end: next }
            }
            how => how,
        };
        self.end_if_over();
        how
    }

    /// Nobody waits for a round any more.
    pub(super) fn close(&mut self) {
        *self = Rounds::default();
    }

    fn end_if_over(&mut self) {
        if let Some(round) = self.round.take_if(|round| round.left.is_empty()) {
            // Refused only when who waits has left.
            let _ = round.done.send(round.more);
        }
    }
}

/// Tells a component of streams round by round ([`Running::opening`]). The component is
/// not quiet while there is one ([`Running::quiet`]): only who holds it knows whether more
/// comes.
///
/// Dropped before its [`end`](Self::end), it counts as a task that the host's executor
/// dropped ([`Running::lost`]).
///
/// [`Running::opening`]: super::Running::opening
/// [`Running::quiet`]: super::Running::quiet
/// [`Running::lost`]: super::Running::lost
pub struct Opening<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
    lost: Arc<AtomicUsize>,
    ended: bool,
}

impl<Req: MaybeSend + 'static, Resp: MaybeSend + 'static> Opening<Req, Resp> {
    pub(super) fn new(reach: Arc<Reach<Req, Resp>>, lost: Arc<AtomicUsize>) -> Self {
        reach.send_any(Message::Open(true));
        Opening {
            reach,
            lost,
            ended: false,
        }
    }

    /// `streams` told of, as [`Notices::tell`](super::Notices::tell) does, and each given
    /// a turn behind those that wait already. The future ends once each had one, however
    /// that came out, a stream that is held or let go among them, with those that have
    /// more to do: they are owed nothing here until they are told of again. None, once the
    /// component stops. One round at a time.
    ///
    /// A stream that waits here already, or that a commit tells of before its turn has
    /// ended, is not the round's: it has its turns here until nothing is left of it.
    pub fn round(
        &self,
        streams: Vec<Touched>,
    ) -> impl Future<Output = Option<More>> + MaybeSend + 'static {
        let (done, over) = oneshot::channel();
        self.reach.send_any(Message::Round { streams, done });
        async move { over.await.ok() }
    }

    /// No round comes after the last.
    pub fn end(mut self) {
        self.ended = true;
    }
}

impl<Req, Resp> Drop for Opening<Req, Resp> {
    fn drop(&mut self) {
        if !self.ended {
            self.lost.fetch_add(1, Ordering::AcqRel);
        }
        self.reach.send_any(Message::Open(false));
    }
}

#[cfg(test)]
#[path = "rounds.test.rs"]
mod tests;
