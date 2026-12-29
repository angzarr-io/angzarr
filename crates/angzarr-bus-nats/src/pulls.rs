//! What a feed asks its consumer for: never more than the feed has room for
//! ([`Pulls`]).
//!
//! Not the client's own endless stream of messages: that asks again as soon as half of
//! what it asked for has come, answered or not, so a copy that is slow is sent the whole
//! backlog.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::event_hub::Prefetch;
use angzarr_bus::Time;
use async_nats::jetstream::consumer::pull::{Batch, BatchError};
use async_nats::jetstream::{self, consumer::PullConsumer};
use async_nats::Statistics;
use futures_util::future::{select, BoxFuture, Either};
use futures_util::StreamExt as _;

use crate::durable::Held;

/// How long the server keeps a request that it has too little for, at most: each is kept
/// for between half of this and all of it, by chance. One is always there, so that the
/// server sees that the consumer is in use. A feed that is let go waits for the end of the
/// last one ([`Pulls::rest`]).
///
/// By chance, as the server gives a message to the copy whose request it has had longest.
/// Copies that asked for the same time each would ask in the same order for ever, and a
/// message that one gives back for another to take would come to that one each time.
const STANDS: Duration = Duration::from_secs(1);

/// How often a feed that is brought nothing looks whether its connection is a new one:
/// the server of the new one knows nothing of what was asked over the old.
const LOOKS: Duration = Duration::from_secs(1);

/// Where the one request is that is made at a time. It is kept between two calls of
/// [`Pulls::next`]: a caller that stops waiting loses no message.
enum Asked {
    Nothing,
    Asking(BoxFuture<'static, Result<Batch, BatchError>>),
    Open(Box<Batch>),
}

pub(crate) struct Pulls {
    consumer: PullConsumer,
    prefetch: Prefetch,
    statistics: Arc<Statistics>,
    time: Arc<dyn Time>,
    asked: Asked,
    /// How many connections there had been when it was asked.
    connects: u64,
}

impl Pulls {
    pub(crate) fn of(
        consumer: PullConsumer,
        prefetch: Prefetch,
        statistics: Arc<Statistics>,
        time: Arc<dyn Time>,
    ) -> Pulls {
        Pulls {
            consumer,
            prefetch,
            statistics,
            time,
            asked: Asked::Nothing,
            connects: 0,
        }
    }

    fn connects(&self) -> u64 {
        self.statistics.connects.load(Ordering::Relaxed)
    }

    /// Ask again, if the connection it was asked over is no more.
    fn look(&mut self) {
        if self.connects() != self.connects {
            self.asked = Asked::Nothing;
        }
    }

    /// How long the next request is kept.
    fn stands(&self) -> Duration {
        STANDS.mul_f64((1.0 + self.time.draw()) / 2.0)
    }

    /// The next message; while `held` has the prefetch, none until one is answered. The
    /// error is why there will be no more: the client's own words.
    pub(crate) async fn next(&mut self, held: &Held) -> Result<jetstream::Message, String> {
        loop {
            if let Asked::Nothing = self.asked {
                let room = held.room(self.prefetch).await;
                self.connects = self.connects();
                self.asked =
                    Asked::Asking(Box::pin(ask(self.consumer.clone(), room, self.stands())));
            }
            if let Some(message) = self.asked().await? {
                return Ok(message);
            }
        }
    }

    /// The messages of the last request that nobody has taken, once the server is done
    /// with it; and no other is made. Let go of before, it could be sent one more, which
    /// would wait for its answer with nobody. A server that does not say so by then is out
    /// of reach.
    pub(crate) async fn rest(&mut self) -> Vec<jetstream::Message> {
        let mut rest = Vec::new();
        let time = Arc::clone(&self.time);
        let mut waited = time.sleep(STANDS * 2);
        while !matches!(self.asked, Asked::Nothing) {
            match select(Box::pin(self.asked()), &mut waited).await {
                Either::Left((Ok(brought), _)) => rest.extend(brought),
                Either::Left((Err(_), _)) | Either::Right(_) => break,
            }
        }
        self.asked = Asked::Nothing;
        rest
    }

    /// What the one request brings next; none, where that is no message.
    async fn asked(&mut self) -> Result<Option<jetstream::Message>, String> {
        match &mut self.asked {
            Asked::Nothing => {}
            Asked::Asking(asking) => {
                let asked = asking.await;
                self.asked = Asked::Nothing;
                let batch = asked.map_err(|error| error.to_string())?;
                self.asked = Asked::Open(Box::new(batch));
            }
            Asked::Open(batch) => {
                let brought = match select(batch.next(), self.time.sleep(LOOKS)).await {
                    Either::Left((brought, _)) => Some(brought),
                    Either::Right(_) => None,
                };
                match brought {
                    Some(Some(Ok(message))) => return Ok(Some(message)),
                    Some(ended) => {
                        self.asked = Asked::Nothing;
                        ended.map_or(Ok(()), |last| goes_on(last.map(drop)))?;
                    }
                    None => self.look(),
                }
            }
        }
        Ok(None)
    }
}

async fn ask(consumer: PullConsumer, room: usize, stands: Duration) -> Result<Batch, BatchError> {
    let batch = consumer.batch().max_messages(room).expires(stands);
    batch.messages().await
}

/// Whether another request may be answered, after one that ended so: the server lets
/// go of all it has when it goes away, or when another is to lead the consumer. What else
/// it ends one for, it would end the next for.
fn goes_on(ended: Result<(), async_nats::Error>) -> Result<(), String> {
    let Err(error) = ended else {
        return Ok(());
    };
    let text = error.to_string();
    let passing = ["Leadership Change", "Server Shutdown"];
    match passing.iter().any(|why| text.contains(why)) {
        true => Ok(()),
        false => Err(text),
    }
}

#[cfg(test)]
#[path = "pulls.test.rs"]
mod tests;
