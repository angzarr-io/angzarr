//! The second look: what a copy left that is gone for good, on a stream on which nothing more
//! is recorded, is sent by another copy, without a lock and without a sign of life.
//!
//! Every ten seconds of the host's time each copy reads which streams wait, 256 of them. It
//! looks at these twice, and goes on with the next 256 behind them; behind the last it begins
//! anew. So each stream has its turn, however many wait that cannot be sent, and no more than
//! 256 are remembered. It takes up one only if the lowest event that waits there is the one that it saw at its last
//! look: where a copy is sending, that is another. A stream that this copy is sweeping, or is to
//! sweep after a pause, is left alone. They are taken in random order, for two copies that went
//! through them in the same would send the same events side by side. While the broker is away
//! nothing is looked for, and what was seen is forgotten: once it is back, whoever waited for it
//! goes first. Away it is only while it cannot be reached, and a stream here still waits for it:
//! one that is full, or refuses an event, is there, for the queue of one handler may be full alone.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{EventStore, MaybeSend, StoreError, Time, Touched};
use angzarr_proto::v1::Cover;
use futures_channel::oneshot;

use super::sweep::Sweeper;
use crate::component::Notices;
use crate::event_hub::opening::{until, Waits as _, STREAMS};
use crate::event_hub::StreamKey;
use crate::{Publish, Stop};

const EVERY: Duration = Duration::from_secs(10);

/// See the module.
pub(super) struct SecondLook<B, S> {
    pub(super) sweeper: Arc<Sweeper<B, S>>,
    pub(super) time: Arc<dyn Time>,
    pub(super) notices: Notices<Infallible, Infallible>,
}

/// The lowest event that waited on each stream at the last look.
type Seen = HashMap<StreamKey, u64>;

/// Where the looks are.
#[derive(Default)]
struct Place {
    /// They read what follows this stream; none, from the first.
    after: Option<StreamKey>,
    /// They have looked at what is there once.
    again: bool,
    /// The last of the streams that were there then; none, if none follows them.
    end: Option<StreamKey>,
    seen: Seen,
}

impl Place {
    /// Where the next look is, as this one saw `seen`, the last stream of a full page being
    /// `end`.
    fn next(self, seen: Seen, end: Option<StreamKey>) -> Place {
        // All that wait are on this page, which stays: each look is another's second.
        let is_all = self.after.is_none() && end.is_none();
        if is_all || !self.again {
            return Place {
                after: self.after,
                again: true,
                end,
                seen,
            };
        }
        Place {
            after: self.end,
            ..Place::default()
        }
    }
}

impl<B, S> SecondLook<B, S>
where
    B: Publish + 'static,
    S: EventStore + 'static,
{
    /// Its task, until `stop`. What is given beside it ends with it, and it has let go of
    /// the store by then.
    pub(super) fn run(
        self,
        stop: Stop,
    ) -> (
        impl Future<Output = ()> + MaybeSend + 'static,
        oneshot::Receiver<()>,
    ) {
        let (ends, ended) = oneshot::channel();
        let task = async move {
            until(stop, self.looks()).await;
            drop(self);
            // Refused only when nobody waits for the stop.
            let _ = ends.send(());
        };
        (task, ended)
    }

    /// One look after another; none on a time that does not pass, which would have it look
    /// without end.
    async fn looks(&self) {
        let mut place = Place::default();
        loop {
            let before = self.time.steady();
            self.time.sleep(EVERY).await;
            if self.time.steady() == before {
                return;
            }
            let away = self.sweeper.mail().is_away();
            place = match away {
                true => Place::default(),
                false => self.look(place).await,
            };
        }
    }

    /// The look at `place`, and where the next is: what waited there at the last one too is
    /// told of.
    async fn look(&self, place: Place) -> Place {
        match self.page(&place).await {
            Ok((seen, end)) => place.next(seen, end),
            // A store that does not answer has its own readers say so.
            Err(_) => Place {
                after: place.after,
                ..Place::default()
            },
        }
    }

    /// What waits at `place`, and the last stream there, if more may follow.
    async fn page(&self, place: &Place) -> Result<(Seen, Option<StreamKey>), StoreError> {
        let mut now = Seen::new();
        let page = self.sweeper.open(place.after.as_ref(), STREAMS).await?;
        let end = page.last().filter(|_| page.len() >= STREAMS);
        let end = end.map(|(last, _)| StreamKey::try_from(last)).transpose()?;
        let mut left: Vec<(f64, Cover, u64)> = Vec::new();
        for (stream, head) in page {
            let key = StreamKey::try_from(&stream)?;
            if self.sweeper.mail().has(&key) {
                continue;
            }
            let Some(lowest) = self.sweeper.waiting(&key, 0, 1).await?.first().copied() else {
                continue;
            };
            if place.seen.get(&key) == Some(&lowest) {
                left.push((self.time.draw(), stream, head));
            }
            now.insert(key, lowest);
        }
        left.sort_by(|(one, ..), (other, ..)| one.total_cmp(other));
        for (_, stream, head) in left {
            // Refused only by one that stops.
            let _ = self.notices.tell(Touched::at(stream, head));
        }
        Ok((now, end))
    }
}
