//! The second look: what a copy left that is gone for good, on a stream on which nothing more
//! is recorded, is sent by another copy, without a lock and without a sign of life.
//!
//! Every ten seconds of the host's time each copy reads which streams wait, the first 256. It
//! takes up one only if the lowest event that waits there is the one that it saw at its last
//! look: where a copy is sending, that is another. A stream that this copy is sweeping, or is to
//! sweep after a pause, is left alone. They are taken in random order, for two copies that went
//! through them in the same would send the same events side by side. While the broker is away
//! nothing is looked for, and what was seen is forgotten: once it is back, whoever waited for it
//! goes first.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{EventStore, MaybeSend, StoreError, Time, Touched};
use angzarr_proto::v1::Cover;
use coded_diagnostic::Diagnostic;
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

impl<B, S> SecondLook<B, S>
where
    B: Publish + 'static,
    B::Error: Diagnostic,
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
        let mut seen = Seen::new();
        loop {
            let before = self.time.steady();
            self.time.sleep(EVERY).await;
            if self.time.steady() == before {
                return;
            }
            let away = self.sweeper.mail().is_away();
            // A store that does not answer has its own readers say so.
            seen = match away {
                true => Seen::new(),
                false => self.look(&seen).await.unwrap_or_default(),
            };
        }
    }

    /// What waits now. What waited at the last look too is told of.
    async fn look(&self, seen: &Seen) -> Result<Seen, StoreError> {
        let mut now = Seen::new();
        let mut left: Vec<(f64, Cover, u64)> = Vec::new();
        for (stream, head) in self.sweeper.open(None, STREAMS).await? {
            let key = StreamKey::try_from(&stream)?;
            if self.sweeper.mail().has(&key) {
                continue;
            }
            let Some(lowest) = self.sweeper.waiting(&key, 0, 1).await?.first().copied() else {
                continue;
            };
            if seen.get(&key) == Some(&lowest) {
                left.push((self.time.draw(), stream, head));
            }
            now.insert(key, lowest);
        }
        left.sort_by(|(one, ..), (other, ..)| one.total_cmp(other));
        for (_, stream, head) in left {
            // Refused only by one that stops.
            let _ = self.notices.tell(Touched::at(stream, head));
        }
        Ok(now)
    }
}
