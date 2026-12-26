//! A clock a test moves itself: the host's time a supervisor runs on in a
//! test ([`Host::launcher`](crate::Host::launcher), through
//! [`Hooks::clock`](crate::hooks::Hooks)), so a check interval, a check's
//! deadline, an unhealthy child's grace and a restart delay pass when the
//! test says, never by waiting for them.
//!
//! Time starts at the epoch and stands still. A sleep ends once the clock
//! has reached its end, counted from when the sleep was made; what the clock
//! reads can be set besides ([`ManualClock::set_ahead`]), as an operator or
//! NTP sets a computer's, which ends no sleep.
//! A starting child takes a real process's time, so the pause between two
//! looks at one ([`START_POLL`]) passes by itself, and moves the clock by
//! nothing.
//! [`ManualClock::advance`] moves the clock on, but only once something
//! sleeps past now, so a test that advances is never ahead of the
//! supervisor it drives. Its draw is the one it was made with.

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// How long [`ManualClock::advance`] waits for a sleeper before it fails
/// the test: a safety net for a supervisor that never sleeps again, never
/// the way a test passes.
const SAFETY_NET: Duration = Duration::from_secs(20);

/// The pause between two looks at a starting child that no test sets
/// ([`Supervision::start_poll_ms`](crate::config::Supervision)).
const START_POLL: Duration = Duration::from_millis(20);

pub(crate) struct ManualClock {
    now: tokio::sync::watch::Sender<Duration>,
    /// What the clock reads more than what has passed on it.
    ahead: Mutex<Duration>,
    /// What every draw is.
    draw: f64,
    /// The end of every sleep not yet over, by its id.
    sleepers: Mutex<Vec<(u64, Duration)>>,
    slept: Condvar,
    next_id: std::sync::atomic::AtomicU64,
}

impl ManualClock {
    /// A clock drawing the middle of every range: a backoff's delay as
    /// its curve has it.
    pub(crate) fn new() -> Arc<ManualClock> {
        ManualClock::drawing(0.5)
    }

    /// A clock drawing `draw` every time.
    pub(crate) fn drawing(draw: f64) -> Arc<ManualClock> {
        Arc::new(ManualClock {
            now: tokio::sync::watch::channel(Duration::ZERO).0,
            ahead: Mutex::default(),
            draw,
            sleepers: Mutex::new(Vec::new()),
            slept: Condvar::new(),
            next_id: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// The time since the clock started.
    pub(crate) fn elapsed(&self) -> Duration {
        *self.now.borrow()
    }

    /// When each that sleeps past now wakes, the first first.
    pub(crate) fn wakes(&self) -> Vec<Duration> {
        let now = self.elapsed();
        let ends = self.lock().iter().map(|(_, end)| *end).collect::<Vec<_>>();
        let mut wakes: Vec<_> = ends.into_iter().filter(|end| *end > now).collect();
        wakes.sort();
        wakes
    }

    /// Sets what the clock reads to `ahead` of what has passed on it: forward,
    /// or, less than before, back.
    pub(crate) fn set_ahead(&self, ahead: Duration) {
        *self.ahead.lock().unwrap() = ahead;
    }

    /// Ends once the clock has reached `end`.
    async fn until(&self, end: Duration) {
        let id = (self.next_id).fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.lock().push((id, end));
        self.slept.notify_all();
        let _awake = Awake { clock: self, id };
        let mut now = self.now.subscribe();
        let _ = now.wait_for(|now| *now >= end).await;
    }

    /// Moves the clock `by` on, once something sleeps past now.
    pub(crate) fn advance(&self, by: Duration) {
        self.advance_past(by, Duration::MAX);
    }

    /// [`ManualClock::advance`], once there is a sleep that it ends: where
    /// something else sleeps longer, a call that waits out its timeout.
    pub(crate) fn advance_ending(&self, by: Duration) {
        self.advance_past(by, self.elapsed() + by);
    }

    /// Moves the clock `by` on, once something sleeps past now and to `last`
    /// at most.
    fn advance_past(&self, by: Duration, last: Duration) {
        let now = self.elapsed();
        let (sleepers, waited) = self
            .slept
            .wait_timeout_while(self.lock(), SAFETY_NET, |sleepers| {
                !sleepers.iter().any(|(_, end)| *end > now && *end <= last)
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            !waited.timed_out(),
            "nothing sleeps on the clock past {now:?}"
        );
        drop(sleepers);
        self.now.send_modify(|now| *now += by);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<(u64, Duration)>> {
        (self.sleepers)
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A sleep's place among the sleepers, given up when it ends or is
/// dropped unfinished (a check answered before its deadline).
struct Awake<'a> {
    clock: &'a ManualClock,
    id: u64,
}

impl angzarr_embedded::Time for ManualClock {
    /// Ends once the clock has moved `after` on from now, when it is made.
    fn sleep(&self, after: Duration) -> angzarr_embedded::angzarr_ports::BoxFuture<'_, ()> {
        let end = self.elapsed().saturating_add(after);
        Box::pin(async move {
            tokio::select! {
                () = self.until(end) => {}
                () = tokio::time::sleep(START_POLL), if after == START_POLL => {}
            }
        })
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::from_since_epoch(self.elapsed() + *self.ahead.lock().unwrap())
    }

    fn steady(&self) -> Duration {
        self.elapsed()
    }

    fn draw(&self) -> f64 {
        self.draw
    }
}

impl Drop for Awake<'_> {
    fn drop(&mut self) {
        self.clock.lock().retain(|(id, _)| *id != self.id);
    }
}
