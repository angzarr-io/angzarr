//! The broker-like mode: what the suites run every transport and bus under,
//! beside their exact run, so that nothing in the contract rests on a
//! guarantee only the in-process bus gives.
//!
//! The bus contract may assume only what every broker honours (RabbitMQ
//! queues and streams, Kafka, NATS JetStream, SQS: at-least-once delivery,
//! a positive settle, a bound on what is in flight, a way to stop consuming,
//! order within one key). So a transport run [`Carry::Broker`]:
//!
//! - **redelivers**: a delivery settled handled comes again, as a
//!   broker's does when its ack is lost in flight (a Kafka consumer
//!   restarted before its commit, an SQS standard queue's duplicates,
//!   <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html>,
//!   RabbitMQ's redelivery after a channel closes
//!   <https://www.rabbitmq.com/docs/confirms>);
//! - **never says idle**: there is nothing in the contract to say it with,
//!   so every check must end on what was handled, a probe or a deadline;
//! - **has no global order**: each stream's deliveries lag by their own
//!   amount, so two streams interleave as a broker's partitions do, and
//!   only a stream's own order holds;
//! - **is slow**: the consumer holds each delivery for a while before it
//!   takes it and again before it settles, so what is in flight stays in
//!   flight (a slow consumer, `prefetch` full).
//!
//! [`Brokerish`] is the one decorator: it wraps any [`Transport`] (a push
//! transport, or a pull one pumped), and in [`Carry::Exact`] passes it
//! through unchanged.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::stop::Stop;
use crate::transport::{Delivery, Opening, Settle, Sink, Transport};

/// How a transport carries deliveries to its sink.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Carry {
    /// As it does: nothing added.
    Exact,
    /// As a broker may: duplicates, no global order, a slow consumer. See
    /// the module.
    Broker,
}

/// A transport, carried as [`Carry`] says. See the module.
pub struct Brokerish<T> {
    inner: T,
    carry: Carry,
}

impl<T> Brokerish<T> {
    /// `inner`, carried as `carry` says.
    pub fn new(inner: T, carry: Carry) -> Brokerish<T> {
        Brokerish { inner, carry }
    }

    /// The transport under it.
    pub fn inner(&self) -> &T {
        &self.inner
    }
}

impl<T: Transport> Transport for Brokerish<T> {
    type Error = T::Error;

    fn ack_wait(&self) -> Option<std::time::Duration> {
        self.inner.ack_wait()
    }

    async fn run<'a, K: Sink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> Result<(), T::Error> {
        match self.carry {
            Carry::Exact => self.inner.run(opening, sink, stop).await,
            Carry::Broker => {
                let carried = Carried { inner: sink };
                self.inner.run(opening, &carried, stop).await
            }
        }
    }
}

/// The sink a broker-like transport delivers into.
struct Carried<'a, K> {
    inner: &'a K,
}

/// How many times a stream's deliveries yield before and after the sink:
/// each stream its own, from its key, so streams do not move in step.
fn lag(delivery: &Delivery) -> usize {
    let sum: usize = (delivery.key.as_str().bytes()).map(usize::from).sum();
    1 + sum % 5
}

impl<K: Sink> Sink for Carried<'_, K> {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let lag = lag(&delivery);
        yields(lag).await;
        let settle = self.inner.deliver(delivery.clone()).await;
        yields(lag).await;
        if settle == Settle::Handled {
            // The ack was lost: it is delivered again, and the bus answers
            // it without its handler. That answer is the broker's to
            // discard: the delivery was settled once.
            self.inner.deliver(delivery).await;
        }
        settle
    }

    fn attached(&self) {
        self.inner.attached();
    }
}

/// Pending `times` times, waking itself, so what is polled beside it runs.
async fn yields(times: usize) {
    for _ in 0..times {
        Yield(false).await;
    }
}

struct Yield(bool);

impl Future for Yield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
