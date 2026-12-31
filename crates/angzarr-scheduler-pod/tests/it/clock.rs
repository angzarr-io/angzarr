//! A clock that nothing but the test moves, and that knows what is at work: a step of
//! an alarm's way that is under way has a limit on the pod's clock, and is given up if
//! the clock is moved past it, however short the step in truth was.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::manual_time::ManualTime;
use angzarr_embedded::{BoxFuture, Time, Timestamp};

/// How long the pod gives a step, its call elsewhere included. Nothing else that it waits
/// for is as long to the millisecond ([`AT_ONCE`]).
const LIMIT: Duration = Duration::from_secs(30);

/// How far time is moved at once: well within the limit of a step that begins just then,
/// and no whole number of seconds, so that what is left until an alarm, which is set for
/// one, is never [`LIMIT`].
const AT_ONCE: Duration = Duration::from_millis(9_973);

/// [`ManualTime`], with how many steps are under way on it.
#[derive(Default)]
pub struct Clock {
    time: ManualTime,
    under_way: Arc<AtomicUsize>,
}

/// One step under way, until it is over.
struct Step(Arc<AtomicUsize>);

impl Drop for Step {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Clock {
    /// `span` passes, even if a step is under way.
    pub fn pass(&self, span: Duration) {
        self.time.pass(span);
    }

    /// Some ten seconds pass, unless a step is under way: it goes by real time, and is let end.
    pub fn passes_between_steps(&self) {
        if self.under_way.load(Ordering::SeqCst) == 0 {
            self.time.pass(AT_ONCE);
        }
    }

    /// Whether any step has begun.
    pub fn had_a_step(&self) -> bool {
        self.asked().contains(&LIMIT)
    }

    /// The spans slept for, in order.
    pub fn asked(&self) -> Vec<Duration> {
        self.time.asked()
    }
}

impl Time for Clock {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let step = (after == LIMIT).then(|| {
            self.under_way.fetch_add(1, Ordering::SeqCst);
            Step(Arc::clone(&self.under_way))
        });
        let sleep = self.time.sleep(after);
        Box::pin(async move {
            let _step = step;
            sleep.await;
        })
    }

    fn now(&self) -> Timestamp {
        self.time.now()
    }

    fn steady(&self) -> Duration {
        self.time.steady()
    }

    fn draw(&self) -> f64 {
        self.time.draw()
    }
}
