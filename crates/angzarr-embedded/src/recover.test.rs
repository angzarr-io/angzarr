//! The test writes a runtime makes while its store's medium refuses writes
//! ([`Observed::recover`]): when each is made, on the host's time, and what
//! ends them. Every wait here is held until the test lets it go, so each
//! step between two waits is seen, and nothing sleeps.

use angzarr_proto::time::SignedDuration;
use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::time::Backoff;
use angzarr_ports::{BoxFuture, Cause, EventStore, StoreError, Time, Timestamp, Write};
use angzarr_proto::v1::RuntimeCondition;

use crate::{DiagnosticToWire, Observed, WriteWatches};

type Faulty = FaultyStore<MemoryStore>;

/// gRPC's connection backoff, what `health.md` section 4 names, with a
/// draw of a half: no jitter moves a wait.
const BACKOFF: Backoff = Backoff {
    initial: SignedDuration::from_secs(1),
    multiplier: 1.6,
    max: SignedDuration::from_secs(120),
    jitter: 0.2,
};

/// A host's time whose every wait is recorded, and over once the test lets
/// it go.
#[derive(Clone, Default)]
struct Stepped {
    waits: Arc<Mutex<Vec<Duration>>>,
    /// How many waits are over.
    over: Arc<Mutex<usize>>,
}

impl Stepped {
    /// The waits asked for, in milliseconds.
    fn waits(&self) -> Vec<u128> {
        let waits = self.waits.lock().unwrap();
        waits.iter().map(Duration::as_millis).collect()
    }

    /// Every wait asked for so far is over.
    fn go(&self) {
        *self.over.lock().unwrap() = self.waits.lock().unwrap().len();
    }
}

impl Time for Stepped {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let mut waits = self.waits.lock().unwrap();
        let nth = waits.len();
        waits.push(after);
        Box::pin(std::future::poll_fn(move |_| {
            match *self.over.lock().unwrap() > nth {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }

    fn now(&self) -> Timestamp {
        Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// `running` run until it waits on something the test holds: a store in
/// memory answers at once, so a few polls, each past one yield, reach it.
/// Whether it ended.
fn run<F: Future<Output = ()>>(running: &mut Pin<&mut F>) -> bool {
    let mut cx = Context::from_waker(Waker::noop());
    (0..8).any(|_| running.as_mut().poll(&mut cx).is_ready())
}

/// A disk with no room.
fn full() -> StoreError {
    StoreError::unwritable(Cause::new("x-disk-full", []))
}

/// The store named `name` of the runtime of `watches`, observed for
/// `conditions`.
fn store_of(
    watches: &Arc<WriteWatches>,
    conditions: &RuntimeConditions,
    name: &str,
) -> Observed<Faulty> {
    Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone())
        .watched(watches.watch_of(name))
}

/// A runtime of one store.
fn runtime() -> (Observed<Faulty>, RuntimeConditions) {
    let conditions = RuntimeConditions::new();
    let watches = WriteWatches::new(conditions.clone());
    let store = store_of(&watches, &conditions, "store");
    (store, conditions)
}

/// One event appended after `expected` through `store`: a write that
/// carries work.
async fn append(store: &Observed<Faulty>, expected: u64) -> Result<(), StoreError> {
    let pages = [page(expected, 1)];
    let write = Write::append("orders", main_stream("orders", 1), expected, &pages);
    store.write(write).await.map(drop)
}

/// Why: a write refused is answered as it failed and is made again only by
/// its caller, who may send none, and the handlers pause meanwhile. Without
/// test writes they would stay paused on a disk that has room again. The first is
/// made one wait after the refusal, never at once, and each later one after
/// a longer wait; the first that lands clears UNWRITABLE, and after it
/// nothing more is asked of the disk or the timer.
#[tokio::test]
async fn a_full_disk_is_tested_until_a_test_write_lands() {
    let (store, conditions) = runtime();
    let time = Stepped::default();
    let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
    assert!(!run(&mut recovering));
    assert_eq!(
        time.waits(),
        [0; 0],
        "a disk that takes writes is not tested"
    );

    store.inner().refuse_writes(Some(full()));
    assert_eq!(append(&store, 0).await, Err(full()));
    run(&mut recovering);
    assert_eq!((time.waits(), store.inner().probes()), (vec![1000], 0));
    time.go();
    run(&mut recovering);
    assert_eq!(
        (time.waits(), store.inner().probes()),
        (vec![1000, 1600], 1)
    );
    assert!(conditions.holds(RuntimeCondition::Unwritable), "still full");

    store.inner().refuse_writes(None);
    time.go();
    run(&mut recovering);
    assert_eq!(store.inner().probes(), 2);
    assert!(conditions.readiness().conditions.is_empty(), "room again");
    time.go();
    run(&mut recovering);
    assert_eq!((time.waits().len(), store.inner().probes()), (2, 2));
}

/// Why: a test write is small, and may land where the next piece of work
/// does not. Were the wait to start again from its least at each that
/// landed, a runtime on a nearly full disk would go on and pause in
/// turn once a second for good. Only work that lands says the disk is well.
#[tokio::test]
async fn a_probe_that_lands_does_not_reset_the_backoff() {
    let (store, conditions) = runtime();
    let time = Stepped::default();
    let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
    for waited in [1000, 1600, 2560] {
        // The medium refuses the work and takes the test write.
        store.inner().fail([Fault::Error(full())]);
        assert_eq!(append(&store, 0).await, Err(full()));
        run(&mut recovering);
        assert_eq!(time.waits().last(), Some(&waited));
        time.go();
        run(&mut recovering);
        assert!(!conditions.holds(RuntimeCondition::Unwritable), "it landed");
    }
    append(&store, 0).await.expect("work lands");
    store.inner().fail([Fault::Error(full())]);
    assert_eq!(append(&store, 1).await, Err(full()));
    run(&mut recovering);
    assert_eq!(
        time.waits().last(),
        Some(&1000),
        "and the wait starts again"
    );
}

/// Why: work that lands is a better answer than a test write: the wait for
/// the next test, minutes long by then, ends with it, so a disk that fills
/// again soon after is tested one short wait later and not at the end of
/// the old one; and a disk known to take writes is not tested.
#[tokio::test]
async fn work_that_lands_ends_the_wait_and_no_probe_is_made() {
    let (store, conditions) = runtime();
    let time = Stepped::default();
    let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
    store.inner().fail([Fault::Error(full())]);
    assert_eq!(append(&store, 0).await, Err(full()));
    run(&mut recovering);
    append(&store, 0).await.expect("room again");
    assert!(!conditions.holds(RuntimeCondition::Unwritable));
    store.inner().fail([Fault::Error(full())]);
    assert_eq!(append(&store, 1).await, Err(full()));
    run(&mut recovering);
    assert_eq!(time.waits(), [1000, 1000], "a new wait, the old one ended");
    assert_eq!(store.inner().probes(), 0);
}

/// Why: only a restart mends a store that is lost (`health.md` section 5). Its test
/// writes would go on for ever, and one landing in a file that is not the store's any
/// more would report it writable.
#[tokio::test]
async fn a_store_found_lost_is_tested_no_more() {
    let lost = StoreError::Lost {
        cause: Cause::new("x-moved", []),
    };
    let (store, conditions) = runtime();
    let time = Stepped::default();
    let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
    store.inner().refuse_writes(Some(full()));
    assert_eq!(append(&store, 0).await, Err(full()));
    run(&mut recovering);
    store.inner().refuse_writes(Some(lost));
    time.go();
    assert!(run(&mut recovering), "it ends");
    assert!(conditions.holds(RuntimeCondition::StoreLost), "it found so");
    assert!(conditions.holds(RuntimeCondition::Unwritable));
    assert_eq!(store.inner().probes(), 1);
}

/// Why (`health.md` sections 3 and 5): damage asks for no restart, and UNWRITABLE
/// clears by itself with the next write that lands. A damaged store whose disk was
/// full, whichever was found first, would otherwise keep its handlers waiting for
/// ever for a disk that has room. The damage is reported all the same.
#[tokio::test]
async fn a_damaged_store_whose_disk_was_full_finds_that_it_has_room() {
    let damaged = || StoreError::Damaged {
        cause: Cause::new("x-corrupt", []),
    };
    for first in [damaged(), full()] {
        let (store, conditions) = runtime();
        let time = Stepped::default();
        let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
        store.inner().fail([Fault::Error(first.clone())]);
        assert_eq!(append(&store, 0).await, Err(first.clone()));
        assert!(!run(&mut recovering), "{first:?}: it goes on");
        for met in [damaged(), full()] {
            store.inner().refuse_writes(Some(met.clone()));
            assert_eq!(append(&store, 0).await, Err(met));
        }
        run(&mut recovering);
        assert!(conditions.holds(RuntimeCondition::Unwritable));

        store.inner().refuse_writes(None);
        time.go();
        assert!(!run(&mut recovering), "{first:?}: it goes on");
        assert_eq!(store.inner().probes(), 1);
        let held = conditions.readiness().conditions;
        assert_eq!(held, [RuntimeCondition::StoreDamaged as i32], "{first:?}");
    }
}

/// Why: UNWRITABLE is held for each of a runtime's stores. One store's test write landing says nothing of another's disk: were it to
/// clear the condition, the runtime would send work to a disk still full.
#[tokio::test]
async fn one_stores_probe_never_clears_anothers_full_disk() {
    let conditions = RuntimeConditions::new();
    let watches = WriteWatches::new(conditions.clone());
    let a = store_of(&watches, &conditions, "a");
    let b = store_of(&watches, &conditions, "b");
    let named = |which: &'static str| StoreError::unwritable(Cause::new(which, []));
    a.inner().refuse_writes(Some(named("x-a")));
    b.inner().refuse_writes(Some(named("x-b")));
    assert!(append(&a, 0).await.is_err());
    assert!(append(&b, 0).await.is_err());

    b.inner().refuse_writes(None);
    assert_eq!(b.probe().await, Ok(()));
    let held = conditions.readiness();
    assert_eq!(held.conditions, [RuntimeCondition::Unwritable as i32]);
    assert_eq!(
        held.failures[0].cause,
        Some(named("x-a").to_wire()),
        "of the store still refusing"
    );
    a.inner().refuse_writes(None);
    assert_eq!(a.probe().await, Ok(()));
    assert!(conditions.readiness().conditions.is_empty());
}

/// Why: another process holding the store's lock says nothing of its disk.
/// A test write that met it leaves UNWRITABLE as it stood, and the next is
/// made.
#[tokio::test]
async fn a_probe_that_meets_contention_leaves_the_condition_and_is_made_again() {
    let (store, conditions) = runtime();
    let time = Stepped::default();
    let mut recovering = pin!(store.recover(&time, BACKOFF, std::future::pending()));
    store.inner().refuse_writes(Some(full()));
    assert_eq!(append(&store, 0).await, Err(full()));
    run(&mut recovering);
    let busy = StoreError::transient(Cause::new("x-busy", []));
    store.inner().refuse_writes(Some(busy));
    time.go();
    run(&mut recovering);
    let held = conditions.readiness();
    assert_eq!(held.conditions, [RuntimeCondition::Unwritable as i32]);
    assert_eq!(held.failures[0].cause, Some(full().to_wire()));
    assert_eq!(time.waits(), [1000, 1600]);
}

/// Why: a host stops its runtime while its disk is full as at any other
/// time. The stop ends the wait for the next test, up to two minutes long,
/// at once, and no test write is made on a store about to be closed.
#[tokio::test]
async fn a_stop_ends_it_waiting_for_a_refusal_or_for_the_next_probe() {
    for refused in [false, true] {
        let (store, _) = runtime();
        let time = Stepped::default();
        let stopped = Mutex::new(false);
        let stop = std::future::poll_fn(|_| match *stopped.lock().unwrap() {
            true => Poll::Ready(()),
            false => Poll::Pending,
        });
        let mut recovering = pin!(store.recover(&time, BACKOFF, stop));
        if refused {
            store.inner().refuse_writes(Some(full()));
            assert_eq!(append(&store, 0).await, Err(full()));
        }
        assert!(!run(&mut recovering));
        *stopped.lock().unwrap() = true;
        assert!(run(&mut recovering), "refused: {refused}");
        assert_eq!(store.inner().probes(), 0);
    }
}
