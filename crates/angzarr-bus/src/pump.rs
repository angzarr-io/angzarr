//! The pump: a pull-shaped transport served as the push contract. It asks
//! its feed for a delivery only while a slot is free (the credit's
//! instances), calls the sink with it, and settles it by the call's
//! answer. Nothing waits in a queue: an unsettled delivery is held only by
//! its own call, so the buffer is the credit and never a copy of the store.
//!
//! The pump ends when its [`Stop`] fires, and drains: no more is asked of
//! the feed, each call in progress finishes and settles, and the feed is
//! closed ([`Feed::close`]). It never waits for the feed to say it has
//! nothing: no broker does.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

use angzarr_ports::BoxFuture;

use super::stop::Stop;
use super::transport::{Feed, Opening, PullTransport, Sink, Transport};

/// A [`PullTransport`] as a [`Transport`]. See the module.
pub struct Pumped<P> {
    pull: P,
}

impl<P> Pumped<P> {
    /// `pull`, pumped.
    pub fn new(pull: P) -> Pumped<P> {
        Pumped { pull }
    }

    /// The pull transport.
    pub fn inner(&self) -> &P {
        &self.pull
    }

    /// The pull transport, no longer pumped: to be built on further.
    pub fn into_inner(self) -> P {
        self.pull
    }
}

impl<P: PullTransport> Transport for Pumped<P>
where
    P::Error: Send,
    P::Token: Send,
{
    type Error = P::Error;

    fn ack_wait(&self) -> Option<std::time::Duration> {
        self.pull.ack_wait()
    }

    /// Opens the feed and says the run is attached ([`Sink::attached`]): an
    /// opened feed delivers what is published from then on. Then pumps
    /// until `stop` fires, and drains: the feed is asked for nothing
    /// more (the ask in progress is dropped, which a feed's `next` allows),
    /// every call in progress finishes and settles, and the feed is closed.
    /// A stop fired before the feed is opened opens nothing.
    async fn run<'a, K: Sink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> Result<(), P::Error> {
        if stop.is_fired() {
            return Ok(());
        }
        let slots = opening.credit.instances().get();
        let feed = self.pull.open(opening).await?;
        // Opened is attached: a feed delivers what is published from then.
        sink.attached();
        pump(&feed, sink, slots, &stop).await?;
        feed.close().await
    }
}

/// How many deliveries one poll of the pump may take before it yields: a
/// feed that is always ready (a held delivery with no delay, redelivered at
/// once) must not keep the runtime from its other work.
const BURST: usize = 32;

/// A feed's next answer, being awaited.
type Asked<'f, F> = BoxFuture<
    'f,
    Result<(<F as Feed>::Token, Box<super::transport::Delivery>), <F as Feed>::Error>,
>;

/// The pump's state between polls.
struct Pump<'f, F: Feed> {
    /// The calls in progress: a delivery to the sink, then its settlement.
    calls: Vec<BoxFuture<'f, Result<(), F::Error>>>,
    /// The feed's next answer, while one is awaited.
    next: Option<Asked<'f, F>>,
    /// The stop fired: nothing more is asked, and the calls are awaited.
    draining: bool,
}

impl<'f, F> Pump<'f, F>
where
    F: Feed,
    F::Token: Send,
    F::Error: Send,
{
    /// Poll every call, dropping those done: the first failure, if any.
    fn poll_calls(&mut self, cx: &mut std::task::Context<'_>) -> Option<F::Error> {
        let mut failed = None;
        self.calls.retain_mut(|call| match call.as_mut().poll(cx) {
            Poll::Ready(Ok(())) => false,
            Poll::Ready(Err(error)) => {
                failed.get_or_insert(error);
                false
            }
            Poll::Pending => true,
        });
        failed
    }

    /// Start a call for what the feed handed, settling by the sink's answer.
    fn call<K: Sink>(
        &mut self,
        (feed, sink): (&'f F, &'f K),
        token: F::Token,
        delivery: Box<super::transport::Delivery>,
    ) {
        self.calls.push(Box::pin(async move {
            let settle = sink.deliver(*delivery).await;
            feed.settle(token, settle).await
        }));
    }
}

/// Pump `feed` into `sink` with `slots` calls at most, until `stop` fires
/// and what is in flight has settled.
async fn pump<F, K>(feed: &F, sink: &K, slots: usize, stop: &Stop) -> Result<(), F::Error>
where
    F: Feed,
    F::Token: Send,
    F::Error: Send,
    K: Sink,
{
    let mut pump: Pump<'_, F> = Pump {
        calls: Vec::new(),
        next: None,
        draining: false,
    };
    let mut fired = stop.fired();
    poll_fn(|cx| {
        let mut taken = 0;
        loop {
            taken += 1;
            if taken > BURST {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if let Some(error) = pump.poll_calls(cx) {
                return Poll::Ready(Err(error));
            }
            if !pump.draining && Pin::new(&mut fired).poll(cx).is_ready() {
                pump.draining = true;
                pump.next = None;
            }
            if pump.draining {
                return match pump.calls.is_empty() {
                    true => Poll::Ready(Ok(())),
                    false => Poll::Pending,
                };
            }
            if pump.next.is_none() && pump.calls.len() < slots {
                pump.next = Some(Box::pin(feed.next()));
            }
            let Some(asked) = pump.next.as_mut() else {
                return Poll::Pending;
            };
            match asked.as_mut().poll(cx) {
                Poll::Ready(Ok((token, delivery))) => {
                    pump.next = None;
                    pump.call((feed, sink), token, delivery);
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

#[cfg(test)]
#[path = "pump.test.rs"]
mod tests;
