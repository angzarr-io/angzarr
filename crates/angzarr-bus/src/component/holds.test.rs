use angzarr_proto::time::TimeLimit;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use angzarr_ports::{BoxFuture, Time, Timestamp};

use super::super::fixture::ledger;
use super::Holds;

/// A time that never passes, and whose sleeps each keep a share of it.
#[derive(Clone)]
struct Kept(Arc<()>);

impl Time for Kept {
    fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
        let share = Arc::clone(&self.0);
        Box::pin(async move {
            std::future::pending::<()>().await;
            drop(share);
        })
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// Why: a hold can last minutes, and a call may end it at once. Its sleep is
/// a timer of the host's; kept to its end, a busy component would pile up
/// timers nobody waits for.
#[test]
fn a_hold_that_is_ended_or_replaced_gives_its_sleep_back() {
    let time = Kept(Arc::default());
    let mut holds = Holds::new(Arc::new(time.clone()));
    let sleeping = |holds: &mut Holds| {
        let cx = &mut Context::from_waker(Waker::noop());
        assert!(holds.over(cx).is_empty());
        // The test's share and the one of the time the holds have.
        Arc::strong_count(&time.0) - 2
    };
    let minute = Duration::from_secs(60);

    holds.hold(ledger(1), TimeLimit::from(minute).into());
    holds.hold(ledger(2), TimeLimit::from(minute).into());
    assert_eq!(sleeping(&mut holds), 2);
    holds.hold(ledger(1), TimeLimit::from(minute).into());
    assert_eq!(sleeping(&mut holds), 2);
    holds.end(&ledger(1));
    assert_eq!(sleeping(&mut holds), 1);
}
