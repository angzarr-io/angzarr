//! The wedge bound: a write of this process holding the store's write
//! lock past it takes liveness down, and its end brings it back.

use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::WriteLockHook;
use angzarr_proto::time::SignedDuration;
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
    let watch = WriteWatch::new(conditions.clone(), "store");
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
    let watch = WriteWatch::new(conditions.clone(), "store");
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
        SignedDuration::from_secs(15)
    );
    assert_eq!(LEAST_WEDGED_WRITE_FACTOR, 2);
}

/// A timer that waits for nothing, counting each wait it is asked for: a
/// host's (or a test's) whose time passes at once.
struct AtOnce(std::sync::atomic::AtomicUsize);

impl Time for AtOnce {
    fn sleep(&self, _: std::time::Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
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
    let watch = WriteWatch::new(conditions.clone(), "store");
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

/// Contention, as a store answers it: the transient class.
fn busy() -> angzarr_ports::StoreError {
    angzarr_ports::StoreError::transient(angzarr_ports::Cause::new("x-busy", []))
}

/// Why: decision 14.164 (`health.md` section 4): this process's writes
/// answered contention without a break for longer than the bound, while no
/// write of this process holds the lock, is STORE_LOCKED: another process
/// holds the lock, which a restart of this one does not mend, so it is
/// reported and takes no status down (C-2294). It clears when a write commits. Forced by ticking
/// by hand: contention across two ticks (at least one bound) sets it, with
/// the last contention as its failure; across one tick it does not.
#[test]
fn contention_across_two_ticks_with_no_write_held_is_store_locked_until_a_commit() {
    use crate::DiagnosticToWire;
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone(), "store");
    watch.contended(&busy());
    watch.tick();
    watch.contended(&busy());
    assert!(
        !conditions.holds(RuntimeCondition::StoreLocked),
        "under a bound"
    );
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
    assert_eq!(
        conditions.readiness().failures[0].cause,
        Some(busy().to_wire()),
        "the contention its failure"
    );
    assert!(conditions.statuses().readiness, "never drained for it");
    assert!(conditions.statuses().liveness, "never restarted for it");
    watch.committed();
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
    watch.tick();
    watch.tick();
    assert!(
        !conditions.holds(RuntimeCondition::StoreLocked),
        "the commit broke the run"
    );
}

/// Why: contention while a write of this process holds the lock is that
/// write's (WRITER_WEDGED, if it lasts), never another process's lock: no
/// STORE_LOCKED while one is held, however long the contention lasts; and
/// a write that ends however (here, refused for a race the store is sure
/// of) breaks the run, so contention resumed after it counts afresh.
#[test]
fn contention_behind_a_write_of_this_process_or_broken_by_one_is_not_store_locked() {
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone(), "store");
    let held = watch.taken();
    watch.contended(&busy());
    watch.tick();
    watch.tick();
    assert!(
        !conditions.holds(RuntimeCondition::StoreLocked),
        "ours holds it"
    );
    watch.released(held);
    watch.answered();
    watch.contended(&busy());
    watch.tick();
    assert!(
        !conditions.holds(RuntimeCondition::StoreLocked),
        "a run begun again"
    );
}

/// Why: the watch must tick while contention lasts, though no write of
/// this process holds the lock (contention is a write that never took it),
/// or STORE_LOCKED could never be judged; and stop asking the timer once a
/// write commits.
#[tokio::test(flavor = "current_thread")]
async fn the_watch_ticks_while_contention_lasts() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone(), "store");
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
    tokio::task::yield_now().await;
    watch.contended(&busy());
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(conditions.holds(RuntimeCondition::StoreLocked), "ticked");
    watch.committed();
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let asked = timer.0.load(Ordering::SeqCst);
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(timer.0.load(Ordering::SeqCst), asked, "idle again");
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
    let _ = stop.send(());
    watching.await.expect("the watch ends when stopped");
}

/// The failure WRITER_WEDGED holds in `conditions`: its code and the
/// store it names, which is the store it holds for.
fn wedged_failure(conditions: &RuntimeConditions) -> Option<(String, Vec<String>)> {
    let readiness = conditions.readiness();
    let failure = (readiness.failures.iter())
        .find(|f| f.condition == RuntimeCondition::WriterWedged as i32)?;
    let cause = failure.cause.as_ref()?;
    let named = (cause.typed_args.iter())
        .filter(|arg| arg.name == "store")
        .filter_map(|arg| match &arg.value {
            Some(angzarr_proto::v1::diagnostic_arg::Value::Text(text)) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(named, [&*failure.store]);
    Some((cause.code.clone(), named))
}

/// Why: the owner's ruling (decision 14.164): every store
/// has its own wedge watch, and readiness names the store whose write is
/// wedged. Two stores' watches over one runtime's conditions: a write
/// wedged in one sets WRITER_WEDGED naming that store; the other's writes
/// coming and going never clear it; it clears when the wedged write ends.
#[test]
fn each_stores_watch_wedges_the_runtime_naming_its_store() {
    let conditions = RuntimeConditions::new();
    let watches = WriteWatches::new(conditions.clone());
    let (tenants, billing) = (watches.watch_of("tenants"), watches.watch_of("billing"));
    assert_eq!(billing.store(), "billing");
    let stuck = billing.taken();
    billing.tick();
    tenants.tick();
    billing.tick();
    assert_eq!(
        wedged_failure(&conditions),
        Some((
            "angzarr-embedded-writer-wedged".to_string(),
            vec!["billing".to_string()]
        ))
    );
    let quick = tenants.taken();
    tenants.tick();
    tenants.released(quick);
    assert!(
        conditions.holds(RuntimeCondition::WriterWedged),
        "another store's write ending clears nothing"
    );
    billing.released(stuck);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
}

/// Why: with two stores wedged, the condition holds until both writes
/// end, and names each store that is wedged.
#[test]
fn the_runtime_stays_wedged_while_any_store_is() {
    let conditions = RuntimeConditions::new();
    let watches = WriteWatches::new(conditions.clone());
    let (a, b) = (watches.watch_of("a"), watches.watch_of("b"));
    let (held_a, held_b) = (a.taken(), b.taken());
    for _ in 0..2 {
        a.tick();
        b.tick();
    }
    let failures = conditions.readiness().failures;
    assert!(failures
        .iter()
        .map(|failure| &*failure.store)
        .eq(["a", "b"]));
    a.released(held_a);
    assert_eq!(
        wedged_failure(&conditions).map(|(_, named)| named),
        Some(vec!["b".to_string()])
    );
    b.released(held_b);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));
}

/// What `logged` holds of a store in trouble, at error: its name and what is said.
fn alerts(logged: &crate::testing::Logged) -> Vec<(String, String)> {
    let told = logged.of(crate::log::STORE).into_iter();
    told.filter(|line| line.level == tracing::Level::ERROR)
        .map(|line| {
            let named = |name| line.field(name).unwrap_or_default().to_string();
            (named(crate::log::STORE_NAME), named("message"))
        })
        .collect()
}

/// Why (C-2268): a write that hangs answers nobody, so an operator is told as it
/// is found out: which store, who holds it, and whether a restart helps, which
/// it does only where this application holds it. Once for each time that it is
/// so: the ticks go on for as long, and each would raise another.
#[test]
fn a_store_found_wedged_or_locked_is_alerted_once_until_it_is_so_again() {
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let watches = WriteWatches::new(RuntimeConditions::new());
    let (a, b) = (watches.watch_of("a"), watches.watch_of("b"));
    let ours = "a write to the store hangs, which another write of this application holds: \
                a restart is needed";
    let theirs = "a write to the store hangs, which another process holds: \
                  no restart of this one helps";
    let told = |store: &str, said: &str| (store.to_string(), said.to_string());

    for _ in 0..2 {
        let held = a.taken();
        (0..4).for_each(|_| a.tick());
        a.released(held);
    }
    assert_eq!(alerts(&logged), [told("a", ours), told("a", ours)]);

    b.contended(&busy());
    (0..4).for_each(|_| b.tick());
    assert_eq!(alerts(&logged)[2..], [told("b", theirs)]);
    b.committed();
    b.contended(&busy());
    (0..4).for_each(|_| b.tick());
    assert_eq!(alerts(&logged).len(), 4);
}

/// `tick` of `watch` on a thread of its own, kept from saying what it found until
/// `ends`, on another, has begun: what was alerted.
fn ticked_while(watch: &std::sync::Arc<WriteWatch>, ends: fn(&WriteWatch)) -> usize {
    let logged = crate::testing::Logged::new();
    std::thread::scope(|scope| {
        let judged = watch.watches.judging();
        let before = watch.held().ticks;
        scope.spawn(|| tracing::dispatcher::with_default(&logged.dispatch(), || watch.tick()));
        while watch.held().ticks == before {
            std::thread::yield_now();
        }
        scope.spawn(|| ends(watch));
        while watch.held().judging() {
            std::thread::yield_now();
        }
        drop(judged);
    });
    alerts(&logged).len()
}

/// Why: a write that ends while the watch is at finding that it hangs would be
/// alerted when nothing hangs, and the runtime would ask for a restart until the
/// store's next write ends; and so with a store that is free again.
#[test]
fn a_write_that_ends_as_it_is_judged_raises_no_alert() {
    let conditions = RuntimeConditions::new();
    let watch = WriteWatch::new(conditions.clone(), "store");
    assert_eq!(watch.taken(), 0);
    watch.tick();
    assert_eq!(ticked_while(&watch, |watch| watch.released(0)), 0);
    assert!(!conditions.holds(RuntimeCondition::WriterWedged));

    watch.contended(&busy());
    watch.tick();
    assert_eq!(ticked_while(&watch, WriteWatch::committed), 0);
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
}

/// Why: STORE_LOCKED is judged per store too: one store's commit says
/// nothing of another store's lock, so it clears only the committing
/// store's.
#[test]
fn a_commit_clears_only_its_own_stores_lock() {
    let conditions = RuntimeConditions::new();
    let watches = WriteWatches::new(conditions.clone());
    let (a, b) = (watches.watch_of("a"), watches.watch_of("b"));
    let busy = StoreError::transient(angzarr_ports::Cause::new("x-busy", []));
    a.contended(&busy);
    a.tick();
    a.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
    b.committed();
    assert!(
        conditions.holds(RuntimeCondition::StoreLocked),
        "b's commit is no word on a's lock"
    );
    a.committed();
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
}
