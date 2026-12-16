//! The wedge bound: a write of this process holding the store's write
//! lock past it takes liveness down, and its end brings it back.

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::WriteLockHook;
use angzarr_proto::v1::RuntimeCondition;

use super::*;

/// Why: decision 14.164 (`health.md` §4): a write of this process holding
/// the write lock past the bound is WRITER_WEDGED, liveness, so a
/// supervisor restarts what a restart mends; it clears when the write
/// ends. Forced by ticking by hand: a write held across two ticks (at
/// least one bound) is wedged, one held across a single tick is not.
#[test]
fn a_write_held_across_two_ticks_is_wedged_until_it_ends() {
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone());
    let write = watch.taken();
    watch.tick();
    assert!(
        !conditions.holds(RuntimeCondition::WriterWedged),
        "under a bound"
    );
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::WriterWedged));
    assert!(
        !conditions.statuses().liveness,
        "liveness, not only readiness"
    );
    watch.released(write);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
    assert!(conditions.statuses().liveness);
}

/// Why: a write that ends between ticks is never wedged, however many
/// writes come and go; and with two wedged, the condition holds until the
/// last of them ends.
#[test]
fn only_a_write_still_held_keeps_the_runtime_wedged() {
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone());
    for _ in 0..3 {
        let quick = watch.taken();
        watch.tick();
        watch.released(quick);
    }
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
    let first = watch.taken();
    let second = watch.taken();
    watch.tick();
    watch.tick();
    watch.released(first);
    assert!(
        conditions.holds(RuntimeCondition::WriterWedged),
        "one still held"
    );
    watch.released(second);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
}

/// Why: the bound is k lock waits (decision 14.164: by default 3, at least
/// 2), so a store with long writes widens it by its factor.
#[test]
fn the_bound_is_the_factor_times_the_lock_wait() {
    let lock_wait = std::time::Duration::from_secs(5);
    assert_eq!(
        wedge_bound(lock_wait, DEFAULT_WEDGED_WRITE_FACTOR),
        std::time::Duration::from_secs(15)
    );
    assert_eq!(LEAST_WEDGED_WRITE_FACTOR, 2);
}

/// A timer that waits for nothing, counting each wait it is asked for: a
/// host's (or a test's) whose time passes at once.
struct AtOnce(std::sync::atomic::AtomicUsize);

impl crate::Wait for AtOnce {
    fn wait(&self, _: std::time::Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// Why: the watch runs on the host's spawner, maybe on one thread beside
/// every other task, and on the host's timer, maybe one whose time passes
/// at once. With no write holding the lock it asks the timer for nothing
/// (nothing can wedge, so it ticks for nothing); with one held, it yields
/// between ticks, so the write it watches still runs to its end. The
/// failure mode: a watch ticking in a loop that never yields, starving
/// every task on its thread, the write it watches included.
#[tokio::test(flavor = "current_thread")]
async fn the_watch_waits_only_while_a_write_is_held_and_never_starves_its_thread() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    let conditions = RuntimeConditions::new();
    let watch = Arc::new(WriteWatch::new(conditions.clone()));
    let timer = Arc::new(AtOnce(std::sync::atomic::AtomicUsize::new(0)));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let watching = tokio::spawn({
        let (watch, timer) = (Arc::clone(&watch), Arc::clone(&timer));
        async move {
            let stopped = async {
                let _ = stopped.await;
            };
            watch
                .watch(&*timer, std::time::Duration::from_secs(1), stopped)
                .await;
        }
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(timer.0.load(Ordering::SeqCst), 0, "idle: no wait asked");
    let write = watch.taken();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(timer.0.load(Ordering::SeqCst) >= 2, "held: it ticks");
    assert!(conditions.holds(RuntimeCondition::WriterWedged));
    watch.released(write);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
    let _ = stop.send(());
    watching.await.expect("the watch ends when stopped");
}
