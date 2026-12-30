//! The second look: what a copy left that is gone for good, on a stream on which nothing more
//! is recorded, is sent or handled by another copy, without a lock and without a sign of life.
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
//!
//! A publisher has it, and a handler whose events nobody tells the other copies of
//! ([`Handler::is_looked_after`]). Its stream may be in hand here: told of once more, it is
//! handed nothing twice, and what holds it goes on.
//!
//! One stream that cannot be read is passed over, or a damaged row would keep every other from
//! its turn. Whoever waits is told of it as it is seen so first, and again once the looks come
//! round to it. A store that is away ends the look.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, StoreError, Time, Touched};
use angzarr_proto::v1::Cover;
use futures_channel::oneshot;

use crate::component::Notices;
use crate::event_hub::opening::{until, OfHandler, Waits, STREAMS};
use crate::event_hub::{Handler, StreamKey};
use crate::Stop;

const EVERY: Duration = Duration::from_secs(10);

/// One whose streams are looked at.
pub(super) trait Looked: Waits {
    /// What takes its events is away, so nothing is looked for.
    fn is_away(&self) -> bool;

    /// `stream` is in hand here, or is to be after a pause.
    fn has(&self, stream: &StreamKey) -> bool;

    /// The lowest event that waits on `stream`.
    fn lowest<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>>;

    /// `stream` was passed over, for `error`: what waits there cannot be read. A sweep reads
    /// the same and says so itself.
    fn passed_over(&self, stream: &StreamKey, error: &StoreError) {
        let _ = (stream, error);
    }
}

/// Whether the store that answered `error` is of no use to any other read now.
fn is_gone(error: &StoreError) -> bool {
    matches!(
        error.first(),
        StoreError::Unavailable { .. } | StoreError::Lost { .. } | StoreError::FormatChanged
    )
}

impl<H: Handler> Looked for OfHandler<H> {
    /// What is away is so for an event or two, whose streams are held.
    fn is_away(&self) -> bool {
        false
    }

    fn has(&self, _: &StreamKey) -> bool {
        false
    }

    fn lowest<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>> {
        self.handler.waits_at(stream)
    }

    /// No wait mends it, so nobody need see it fail again first.
    fn passed_over(&self, stream: &StreamKey, error: &StoreError) {
        let error = self.handler.coded(error);
        self.handler.held(stream, None, &error, u32::MAX);
    }
}

/// See the module.
pub(super) struct SecondLook<W, Req, Resp> {
    pub(super) looked: Arc<W>,
    pub(super) time: Arc<dyn Time>,
    pub(super) notices: Notices<Req, Resp>,
}

/// The lowest event that waited on each stream at the last look; none, it could not be read.
type Seen = HashMap<StreamKey, Option<u64>>;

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

impl<W, Req, Resp> SecondLook<W, Req, Resp>
where
    W: Looked,
    Req: MaybeSend + 'static,
    Resp: MaybeSend + 'static,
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
            let away = self.looked.is_away();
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
        let page = self.looked.open(place.after.as_ref(), STREAMS).await?;
        let end = page.last().filter(|_| page.len() >= STREAMS);
        let end = end.map(|(last, _)| StreamKey::try_from(last)).transpose()?;
        let mut left: Vec<(f64, Cover, u64)> = Vec::new();
        for (stream, head) in page {
            let key = StreamKey::try_from(&stream)?;
            if self.looked.has(&key) {
                continue;
            }
            let before = place.seen.get(&key);
            let lowest = match self.looked.lowest(&key).await {
                Ok(Some(lowest)) => Some(lowest),
                Ok(None) => continue,
                Err(error) if is_gone(&error) => return Err(error),
                Err(error) => {
                    if before != Some(&None) {
                        self.looked.passed_over(&key, &error);
                    }
                    None
                }
            };
            if lowest.is_some() && before == Some(&lowest) {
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
