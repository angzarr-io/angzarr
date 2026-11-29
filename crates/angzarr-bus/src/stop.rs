//! The stop signal: how a caller ends a [`Bus::serve`](crate::Bus::serve).
//!
//! Every broker has a way to stop consuming and leave cleanly (RabbitMQ
//! `basic.cancel`, then closing the channel, which requeues what is
//! unacknowledged: <https://www.rabbitmq.com/docs/consumers>; Kafka
//! `consumer.close()` after committing:
//! <https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html>;
//! a JetStream `drain`: <https://docs.nats.io/using-nats/developer/receiving/drain>;
//! SQS, stop polling and let the visibility timeout return what was not
//! deleted: <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html>).
//! None of them can say when a consumer is "caught up" (a push consumer is
//! given no empty signal, a Kafka `poll` just returns nothing, SQS counts
//! are eventually consistent), so the contract has no idle: a serve ends
//! when its caller says so.
//!
//! [`stop`] makes the pair: the [`StopHandle`] the caller fires (from any
//! task, and from inside a report callback), and the [`Stop`] a serve is
//! given and hands on to each transport. Firing is one way and once; it
//! needs no runtime (a waker list under a lock), so it serves wasm and
//! native alike.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

/// What the handle and every stop share.
#[derive(Default)]
struct Shared {
    fired: bool,
    next_waiter: u64,
    waiting: BTreeMap<u64, Waker>,
}

fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    // Nothing panics under the lock with the state half-changed.
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A new stop: the handle that fires it, and the stop a serve takes.
pub fn stop() -> (StopHandle, Stop) {
    let shared = Arc::new(Mutex::new(Shared::default()));
    (
        StopHandle {
            shared: shared.clone(),
        },
        Stop { shared },
    )
}

/// What fires a [`Stop`]: cloneable, any task, any number of times (the
/// first fires it).
#[derive(Clone)]
pub struct StopHandle {
    shared: Arc<Mutex<Shared>>,
}

impl StopHandle {
    /// Tell the serve holding this stop to drain: take no new delivery,
    /// settle what is in flight, record the positions, close its transports,
    /// and return.
    pub fn fire(&self) {
        let waiting = {
            let mut shared = lock(&self.shared);
            shared.fired = true;
            std::mem::take(&mut shared.waiting)
        };
        // Woken outside the lock: a waker may run what it wakes inline.
        waiting.into_values().for_each(Waker::wake);
    }
}

/// A serve's stop. Cloned to each transport it runs.
#[derive(Clone)]
pub struct Stop {
    shared: Arc<Mutex<Shared>>,
}

impl Stop {
    /// Whether the handle has fired.
    pub fn is_fired(&self) -> bool {
        lock(&self.shared).fired
    }

    /// Resolves once the handle fires (at once, if it already has).
    pub fn fired(&self) -> Fired {
        Fired {
            shared: self.shared.clone(),
            waiter: None,
        }
    }
}

/// [`Stop::fired`]'s future.
pub struct Fired {
    shared: Arc<Mutex<Shared>>,
    /// Its place among the waiting, once polled and found not fired.
    waiter: Option<u64>,
}

impl Future for Fired {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut shared = lock(&this.shared);
        if shared.fired {
            this.waiter = None;
            return Poll::Ready(());
        }
        let waiter = match this.waiter {
            Some(waiter) => waiter,
            None => {
                let waiter = shared.next_waiter;
                shared.next_waiter = waiter.wrapping_add(1);
                this.waiter = Some(waiter);
                waiter
            }
        };
        shared.waiting.insert(waiter, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Fired {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter {
            lock(&self.shared).waiting.remove(&waiter);
        }
    }
}

#[cfg(test)]
#[path = "stop.test.rs"]
mod tests;
