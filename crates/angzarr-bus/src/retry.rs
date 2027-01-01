//! When what failed is tried again ([`RetryPolicy`]): a [retry] with a growing wait.
//!
//! [retry]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#retry

use std::time::Duration;

use angzarr_ports::{Backoff, SignedDuration};

/// How what failed is tried again: for as long as it takes, each delay on its
/// `backoff` curve ([`Backoff::delay`]), at least [`RetryPolicy::MIN_DELAY`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct RetryPolicy {
    /// The delays between attempts.
    pub(crate) backoff: Backoff,
}

impl Default for RetryPolicy {
    /// After a second, then two, four and so on to a minute, each delay less
    /// up to a fifth of it at random: a failure worth retrying is
    /// one that something outside may mend, which takes seconds, not
    /// microseconds.
    fn default() -> Self {
        RetryPolicy {
            backoff: Backoff {
                initial: SignedDuration::from_secs(1),
                multiplier: 2.0,
                max: SignedDuration::from_secs(60),
                jitter: 0.2,
            },
        }
    }
}

impl RetryPolicy {
    /// The shortest delay there ever is, whatever the policy says: a retry at
    /// once is a busy loop.
    pub(crate) const MIN_DELAY: SignedDuration = SignedDuration::from_millis(1);

    /// The delay after attempt `attempt` (0 the first), `draw` uniform
    /// in `[0, 1)`: its backoff's, less up to its jitter's fraction of it (0 takes off
    /// the most, near 1 nothing), so none is longer than the curve's longest; at least
    /// [`RetryPolicy::MIN_DELAY`].
    pub(crate) fn after(&self, attempt: u32, draw: f64) -> SignedDuration {
        self.backoff.delay(attempt, draw / 2.0).max(Self::MIN_DELAY)
    }

    /// The delay that would follow the attempt after `attempt`, with nothing taken off: what
    /// a broker is asked for. So it brings nothing before the stream's next try is due, and
    /// what it brings another copy, this one being gone, comes soon after that.
    pub(crate) fn past(&self, attempt: u32) -> SignedDuration {
        let delay = self.backoff.base(attempt.saturating_add(1));
        delay.max(Self::MIN_DELAY)
    }

    /// The curve's longest delay: what a broker is asked for where no try is due.
    pub(crate) fn longest(&self) -> SignedDuration {
        self.backoff.base(u32::MAX).max(Self::MIN_DELAY)
    }
}

/// The tries in a row that failed, of one stream.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Failures {
    /// So many, each after a pause.
    pub(crate) row: u32,
    /// When the pause after the last is over, by [`Time::steady`](angzarr_ports::Time::steady).
    pub(crate) due: Duration,
}

impl Failures {
    /// A try failed at `now`, after which one that failed so many times in a row waits for as
    /// long as `pause` says. One that a new event began before a pause was over is no further
    /// failure, and leaves the pause its end: else many events in a short outage would have
    /// the stream wait long after it.
    pub(crate) fn and_at(self, now: Duration, pause: impl FnOnce(u32) -> Duration) -> Failures {
        match self.due > now {
            true => self,
            false => Failures {
                row: self.row.saturating_add(1),
                due: now.saturating_add(pause(self.row)),
            },
        }
    }
}

#[cfg(test)]
#[path = "retry.test.rs"]
mod tests;
