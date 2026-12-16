//! Retry scheduling: the bus's retry policy gives a held delivery its delay
//! and says when it is the last; [`Delayed`] holds what a transport without
//! broker-side delay redelivers when due. [`Patience`] is the other waiting
//! the bus does: how long it retries its own problems (a store that fails)
//! in place, before the delivery is let go.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::jitter::jittered;
use angzarr_ports::BoxFuture;

use super::transport::Timer;

/// How a held delivery is retried: `cap` attempts (none: never given up),
/// the `n`th retry waiting `initial` times `multiplier` to the `n`, at most
/// `max`, then moved at random either side by up to `jitter` (0 to 1) of
/// it ([`jittered`]).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RetryPolicy {
    /// Retries before it is given up (dead-lettered); `None`: never.
    pub cap: Option<u32>,
    /// The first retry's delay.
    pub initial: Duration,
    /// Each retry's delay over the one before.
    pub multiplier: f64,
    /// The longest delay before its jitter.
    pub max: Duration,
    /// How far each delay is moved at random either side, as a fraction
    /// of it, 0 to 1.
    pub jitter: f64,
}

impl Default for RetryPolicy {
    /// Never given up, held again after a second, then two, four and so on
    /// to a minute, each delay moved up to a fifth of it either side at
    /// random.
    ///
    /// A hold that comes back at once is a busy loop at the broker's speed
    /// (JetStream redelivers a `nak` with no delay immediately, an SQS
    /// message with visibility 0 is visible again at once), and a failure
    /// worth retrying is one that something outside the handler may mend
    /// (a downstream that is unavailable), which takes seconds, not
    /// microseconds. A second keeps a poison event to one delivery a second
    /// at first; the minute, jittered to at most 72 seconds, stays well
    /// inside what every broker can delay (SQS caps a delay at 15 minutes,
    /// a visibility timeout at 12 hours), so the delay never has to be cut
    /// by a transport.
    fn default() -> Self {
        RetryPolicy {
            cap: None,
            initial: Duration::from_secs(1),
            multiplier: 2.0,
            max: Duration::from_secs(60),
            jitter: 0.2,
        }
    }
}

impl RetryPolicy {
    /// Whether attempt `attempt` (0 the first) is the last: failing, it is
    /// given up.
    pub fn last(&self, attempt: u32) -> bool {
        self.cap.is_some_and(|cap| attempt >= cap)
    }

    /// The shortest delay a hold ever has, whatever the policy says: a hold
    /// is never immediate (see [`RetryPolicy::default`]). A transport whose
    /// broker counts in whole seconds (SQS) rounds it up.
    pub const MIN_DELAY: Duration = Duration::from_millis(1);

    /// The delay before the retry after attempt `attempt`, `draw` uniform
    /// in `[0, 1)`: the base delay, at most `max`, moved either side by up
    /// to `jitter` of it ([`jittered`]: a draw of 0 the least, 0.5 none),
    /// at least [`RetryPolicy::MIN_DELAY`]. A NaN `jitter` or `draw` moves
    /// nothing, and a NaN `multiplier` is `max`.
    pub fn after(&self, attempt: u32, draw: f64) -> Duration {
        let exponent = i32::try_from(attempt).unwrap_or(i32::MAX);
        let base = self.initial.as_secs_f64() * self.multiplier.powi(exponent);
        let base = at_most(base.min(self.max.as_secs_f64()).max(0.0), self.max);
        jittered(base, self.jitter, draw).max(Self::MIN_DELAY)
    }
}

/// `x` as a fraction, 0 to 1: NaN is none.
fn fraction(x: f64) -> f64 {
    match x.is_nan() {
        true => 0.0,
        false => x.clamp(0.0, 1.0),
    }
}

/// `secs` (not negative) seconds, at most `max`: more than a `Duration`
/// holds is `max`.
fn at_most(secs: f64, max: Duration) -> Duration {
    Duration::try_from_secs_f64(secs).map_or(max, |wait| wait.min(max))
}

/// How long the bus retries a problem of its own in place, with the
/// delivery it is for still unsettled: a read of the authoritative store
/// that fails (the `GetEvents` call of a remote setup), a position that
/// cannot be read or written. None of these is the handler's failure, so
/// none is handed back to the broker as a redelivery: it would count against
/// the broker's delivery limit (JetStream `MaxDeliver`, RabbitMQ quorum
/// `delivery-limit`, SQS `maxReceiveCount`) for an event no handler failed.
///
/// The `n`th wait is `initial` times `multiplier` to the `n`, at most `max`.
/// The waits of one stream add up to at most `share` of the transport's
/// declared ack wait ([`Transport::ack_wait`](crate::Transport::ack_wait)):
/// past that the broker redelivers on its own, so the delivery is let go
/// (held for the retry policy's first delay) rather than left to expire. A
/// transport with no ack wait is retried until the serve is stopped.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Patience {
    /// The first wait.
    pub initial: Duration,
    /// Each wait over the one before.
    pub multiplier: f64,
    /// The longest wait.
    pub max: Duration,
    /// How much of the ack wait the waits of one stream may use, 0 to 1.
    pub share: f64,
}

impl Default for Patience {
    /// A tenth of a second, doubling to five, half the ack wait.
    ///
    /// A store that hiccups (a gRPC reconnect, a lock wait) is mended in
    /// tens to hundreds of milliseconds, so the first retry is soon; the
    /// five-second ceiling leaves several tries inside the shortest default
    /// ack wait of the brokers (JetStream `AckWait` 30 s,
    /// <https://docs.nats.io/learn/jetstream/acknowledgment>; an SQS
    /// visibility timeout 30 s,
    /// <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html>;
    /// a RabbitMQ consumer timeout 30 minutes,
    /// <https://www.rabbitmq.com/docs/consumers>). Half is left for the
    /// handler and the settlement that follow the fill.
    fn default() -> Self {
        Patience {
            initial: Duration::from_millis(100),
            multiplier: 2.0,
            max: Duration::from_secs(5),
            share: 0.5,
        }
    }
}

impl Patience {
    /// The `n`th wait (from 0). A NaN `multiplier` is `max`.
    pub fn wait(&self, n: u32) -> Duration {
        let exponent = i32::try_from(n).unwrap_or(i32::MAX);
        let wait = self.initial.as_secs_f64() * self.multiplier.powi(exponent);
        let longest = self.max.as_secs_f64();
        at_most(wait.min(longest).max(0.0), self.max)
    }

    /// What the waits of one stream may add up to, given a transport's
    /// `ack_wait`: `None` is no bound. A NaN `share` is none of it.
    pub fn budget(&self, ack_wait: Option<Duration>) -> Option<Duration> {
        ack_wait.map(|ack_wait| at_most(ack_wait.as_secs_f64() * fraction(self.share), ack_wait))
    }
}

/// Keys held until a delay passes on a timer.
pub struct Delayed<'t, K> {
    held: Vec<(K, BoxFuture<'t, ()>)>,
}

impl<K> Default for Delayed<'_, K> {
    fn default() -> Self {
        Delayed { held: Vec::new() }
    }
}

impl<'t, K> Delayed<'t, K> {
    /// Hold `key` for `after` on `timer`.
    pub fn hold<W: Timer + ?Sized>(&mut self, key: K, after: Duration, timer: &'t W) {
        self.held.push((key, timer.after(after)));
    }

    /// Whether anything is held.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// The keys whose delay has passed, taken out; the rest wake `cx` when
    /// theirs does.
    pub fn due(&mut self, cx: &mut Context<'_>) -> Vec<K> {
        let mut due = Vec::new();
        let mut kept = Vec::with_capacity(self.held.len());
        for (key, mut wait) in std::mem::take(&mut self.held) {
            match Pin::new(&mut wait).poll(cx) {
                Poll::Ready(()) => due.push(key),
                Poll::Pending => kept.push((key, wait)),
            }
        }
        self.held = kept;
        due
    }
}

#[cfg(test)]
#[path = "retry.test.rs"]
mod tests;
