//! A catch-up follows the store's change feed: what one commit costs a
//! step is the streams it moved, never the store's whole history. Each test
//! counts what a step reads through [`Counting`], a store that records
//! every call a catch-up can make of it.

use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::{At, FaultyStore};
use angzarr_ports::Uuid;
use angzarr_proto::v1::{EventPage, Snapshot};

use super::*;
use crate::Caught;
use crate::{
    ChangeToken, EventStore, PositionKey, PositionStore, ReadStore, ReadUnit, Slice, SnapshotStore,
    StoreError, StreamRef, Watch, Write, Written,
};
use angzarr_ports::{ChangeCursor, Changed, Changes};

/// What a step asked of a [`Counting`] store since the last look.
#[derive(Clone, Default, PartialEq, Debug)]
struct Calls {
    /// Change-feed queries (a cursor asked for, or the changes since one).
    feed: u32,
    /// Of those, the answers that were an overflow.
    overflows: u32,
    /// Change tokens asked for.
    tokens: u32,
    /// Read units begun.
    units: u32,
    /// Domain-wide listings (`covers`), the store's or a unit's.
    covers: u32,
    /// Every stream read, its head read or its position read, in order.
    streams: Vec<Cover>,
}

impl Calls {
    /// The streams read, each once, in the order first read.
    fn distinct_streams(&self) -> Vec<Cover> {
        let mut seen = Vec::new();
        for stream in &self.streams {
            if !seen.contains(stream) {
                seen.push(stream.clone());
            }
        }
        seen
    }
}

/// What a [`Counting`] store shares between its clones and its units.
#[derive(Default)]
struct Ledger {
    calls: Calls,
    /// The `n`th unit read from now (1: the next) fails.
    failing_unit_read: Option<u32>,
}

/// A store over a [`FaultyStore`] of a [`MemoryStore`], counting every call
/// a catch-up can make. Writes go to the memory store underneath.
#[derive(Clone, Default)]
struct Counting {
    inner: FaultyStore<MemoryStore>,
    ledger: Arc<Mutex<Ledger>>,
}

impl Counting {
    /// The memory store underneath, for a test's writes.
    fn memory(&self) -> &MemoryStore {
        self.inner.inner()
    }

    /// Every call since the last look, and start counting again.
    fn calls(&self) -> Calls {
        std::mem::take(&mut self.ledger.lock().unwrap().calls)
    }

    fn count(&self, call: impl FnOnce(&mut Calls)) {
        call(&mut self.ledger.lock().unwrap().calls);
    }

    fn stream(&self, stream: StreamRef<'_>) {
        self.count(|calls| calls.streams.push(stream.to_cover()));
    }

    /// The `nth` unit read from now (1: the next) fails.
    fn fail_unit_read(&self, nth: u32) {
        self.ledger.lock().unwrap().failing_unit_read = Some(nth);
    }

    /// Whether this unit read is the one that fails.
    fn unit_read_fails(&self) -> bool {
        let mut ledger = self.ledger.lock().unwrap();
        match ledger.failing_unit_read {
            Some(1) => {
                ledger.failing_unit_read = None;
                true
            }
            Some(n) => {
                ledger.failing_unit_read = Some(n - 1);
                false
            }
            None => false,
        }
    }
}

impl EventStore for Counting {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.stream(stream);
        self.inner.read(stream, from, to).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.inner.find_command(stream, command_id).await
    }

    async fn covers(&self, domain: &str) -> Result<Vec<Cover>, StoreError> {
        self.count(|calls| calls.covers += 1);
        self.inner.covers(domain).await
    }
}

impl SnapshotStore for Counting {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }

    async fn write_snapshot(
        &self,
        stream: StreamRef<'_>,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        self.inner.write_snapshot(stream, snapshot).await
    }
}

impl PositionStore for Counting {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.stream(key.stream);
        self.inner.position(key).await
    }
}

impl Watch for Counting {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        self.count(|calls| calls.tokens += 1);
        self.inner.change_token().await
    }
}

impl Changes for Counting {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        self.count(|calls| calls.feed += 1);
        self.inner.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        self.count(|calls| calls.feed += 1);
        let answer = self.inner.changed_since(since, limit).await?;
        if matches!(answer, Changed::Overflow { .. }) {
            self.count(|calls| calls.overflows += 1);
        }
        Ok(answer)
    }
}

impl ReadStore for Counting {
    type Reads<'s> = CountingRead<'s>;

    async fn begin_read(&self) -> Result<CountingRead<'_>, StoreError> {
        self.count(|calls| calls.units += 1);
        Ok(CountingRead {
            inner: self.inner.begin_read().await?,
            store: self,
        })
    }
}

/// [`Counting`]'s read unit, counting as it does.
struct CountingRead<'s> {
    inner: <FaultyStore<MemoryStore> as ReadStore>::Reads<'s>,
    store: &'s Counting,
}

impl ReadUnit for CountingRead<'_> {
    async fn covers(&mut self, domain: &str) -> Result<Vec<Cover>, StoreError> {
        self.store.count(|calls| calls.covers += 1);
        self.inner.covers(domain).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.store.stream(stream);
        if self.store.unit_read_fails() {
            return Err(StoreError::Unavailable(angzarr_ports::Cause::new(
                angzarr_ports::faulty::INJECTED,
                [],
            )));
        }
        self.inner.read(stream, from, to).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

/// How many idle streams the source domain holds.
const IDLE: u128 = 40;

/// A store of [`IDLE`] opened accounts, and a catch-up (held, or stored)
/// that has caught up with them all, its counts then cleared.
fn caught_up_with_idle(stored: bool) -> (Counting, Registry, Recorder, CatchUp<Recorder>) {
    let registry = registry();
    let store = Counting::default();
    for n in 1..=IDLE {
        opened(store.memory(), &registry, n, 5);
    }
    let recorder = Recorder::default();
    let mut catch_up = match stored {
        true => CatchUp::tracked(&["account"], recorder.clone(), durable(store.memory())).unwrap(),
        false => CatchUp::new(&["account"], recorder.clone()).unwrap(),
    };
    let first = changed(&mut catch_up, &store, &registry);
    assert_eq!(first.map(|c| c.handed().len()), Some(IDLE as usize));
    recorder.take();
    store.calls();
    (store, registry, recorder, catch_up)
}

/// One [`CatchUp::step_if_changed`], asserted free of failures.
fn changed(
    catch_up: &mut CatchUp<Recorder>,
    store: &Counting,
    registry: &Registry,
) -> Option<Caught> {
    let caught = catch_up
        .step_if_changed(store, registry.catalog())
        .ready()
        .unwrap();
    if let Some(caught) = &caught {
        assert!(caught.failures().is_empty(), "{:?}", caught.failures());
    }
    caught
}

/// WHY: a commit to one stream must cost a step that stream, not the
/// store's history. A step that lists the domain and asks every stream
/// "anything new?" on each commit is O(history) per commit: about 1.5
/// cores and hundreds of MB/s of reads on an idle daemon of 2,418 streams.
/// Held or stored alike.
#[test]
fn one_commit_costs_a_step_the_one_stream_it_moved() {
    for stored in [false, true] {
        let (store, registry, recorder, mut catch_up) = caught_up_with_idle(stored);
        deposit(store.memory(), &registry, 7, 3, 4);

        let caught = changed(&mut catch_up, &store, &registry);
        let calls = store.calls();
        assert_eq!(
            caught.map(|c| c.handed().to_vec()),
            Some(vec![cover("account", 7)])
        );
        assert_eq!(recorder.take(), [(cover("account", 7), vec![2], 3)]);
        assert_eq!(calls.covers, 0, "no domain-wide listing ({stored})");
        assert_eq!(
            calls.distinct_streams(),
            [cover("account", 7)],
            "the one stream that moved is read ({stored})"
        );
    }
}

/// WHY: an idle store must cost an idle catch-up next to nothing. A step
/// with nothing committed since the last asks the change feed once and
/// reads nothing else: no unit, no listing, no stream, no token.
#[test]
fn a_step_with_nothing_committed_asks_the_feed_alone() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);

    let caught = changed(&mut catch_up, &store, &registry);
    assert!(caught.is_none(), "nothing moved: not run");
    assert_eq!(recorder.take(), []);
    assert_eq!(
        store.calls(),
        Calls {
            feed: 1,
            ..Calls::default()
        },
        "one change-feed query, nothing else"
    );
}

/// WHY: a feed that cannot say what changed (a cursor it dropped, or a
/// store restored) must never cost a stream its events: the step falls
/// back to the full scan and hands every stream owed, then follows the
/// feed again from where the overflow said.
#[test]
fn an_overflow_scans_everything_once_and_hands_every_owed_stream() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    deposit(store.memory(), &registry, 3, 3, 4);
    deposit(store.memory(), &registry, 9, 3, 4);
    store.inner.overflow_changes(1);

    let caught = changed(&mut catch_up, &store, &registry);
    let calls = store.calls();
    assert_eq!(calls.overflows, 1, "the feed was asked, and overflowed");
    assert!(calls.covers > 0, "a full scan lists the domain");
    assert_eq!(
        caught.map(|c| c.handed().to_vec()),
        Some(vec![cover("account", 3), cover("account", 9)])
    );
    assert_eq!(
        recorder.take(),
        [
            (cover("account", 3), vec![2], 3),
            (cover("account", 9), vec![2], 3)
        ]
    );

    deposit(store.memory(), &registry, 5, 4, 6);
    changed(&mut catch_up, &store, &registry);
    let calls = store.calls();
    assert_eq!(recorder.take(), [(cover("account", 5), vec![2], 3)]);
    assert_eq!(
        (calls.covers, calls.distinct_streams()),
        (0, vec![cover("account", 5)]),
        "then the feed again, from the overflow's cursor"
    );
}

/// WHY: a commit to a domain the projector does not source is none of its
/// business, and must not cost it a read: no listing, no unit, no stream.
#[test]
fn a_commit_to_a_domain_not_sourced_reads_no_stream() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    let ledger = cover("ledger", 1);
    let page = EventPage {
        sequence: 0,
        ..EventPage::default()
    };
    store
        .memory()
        .write(Write::append(
            sref(&ledger).domain,
            sref(&ledger),
            0,
            &[page],
        ))
        .ready()
        .unwrap();

    let caught = changed(&mut catch_up, &store, &registry);
    let calls = store.calls();
    assert!(caught.is_none(), "nothing of its sources moved");
    assert_eq!(recorder.take(), []);
    assert_eq!(
        (calls.covers, calls.units, calls.streams),
        (0, 0, vec![]),
        "nothing read but the feed"
    );
}

/// WHY: correctness over speed. A commit landing while a step runs, after
/// the step asked the feed what moved (forced here before its first stream
/// read), is not that step's: its unit saw the store as it began. It must
/// be the next step's, read from the feed, never lost to a cursor moved
/// past it.
#[test]
fn a_stream_moving_while_a_step_runs_is_handed_by_the_next() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    deposit(store.memory(), &registry, 1, 3, 4);
    let writes = Arc::new(registry);
    let meanwhile = Arc::clone(&writes);
    store
        .inner
        .before(At::UnitRead, move |other: &MemoryStore| {
            deposit(other, &meanwhile, 2, 3, 4);
        });

    changed(&mut catch_up, &store, &writes);
    assert!(
        store.inner.ran(At::UnitRead),
        "the other write ran mid-step"
    );
    assert_eq!(recorder.take(), [(cover("account", 1), vec![2], 3)]);
    store.calls();

    changed(&mut catch_up, &store, &writes);
    let calls = store.calls();
    assert_eq!(recorder.take(), [(cover("account", 2), vec![2], 3)]);
    assert_eq!(
        (calls.covers, calls.distinct_streams()),
        (0, vec![cover("account", 2)]),
        "the next step, from the feed"
    );
}

/// WHY: what was handed before a store error stays handed, and what was
/// not is owed still: a cursor moved past a stream the step never reached
/// would lose it. The next step hands the rest, and nothing twice.
#[test]
fn a_store_error_mid_step_leaves_the_rest_owed_to_the_next() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    deposit(store.memory(), &registry, 4, 3, 4);
    deposit(store.memory(), &registry, 8, 3, 4);
    // Each stream costs a step one read: the second stream's read fails.
    store.fail_unit_read(2);

    let failed = catch_up.step_if_changed(&store, registry.catalog()).ready();
    assert!(
        matches!(failed, Err(KernelError::Store(StoreError::Unavailable(_)))),
        "{failed:?}"
    );
    assert_eq!(recorder.take(), [(cover("account", 4), vec![2], 3)]);
    store.calls();

    changed(&mut catch_up, &store, &registry);
    let calls = store.calls();
    assert_eq!(recorder.take(), [(cover("account", 8), vec![2], 3)]);
    assert_eq!(calls.covers, 0, "no full scan for one stream owed");
}

/// WHY: following the feed hands what a full scan would, and a stream the
/// feed told of must never wedge it. An edition removed with its last
/// stream is no stream the sources list, though the feed tells of it:
/// reading it is refused (the edition is unknown), and that refusal is no
/// store error ending every step from then on. The stream owes nothing, and
/// the next step is idle.
#[test]
fn an_edition_removed_is_no_stream_owed() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    let fork = cover_in("account", 1, "what-if");
    crate::toys::fork(store.memory(), &fork);
    changed(&mut catch_up, &store, &registry);
    recorder.take();
    angzarr_ports::Editions::remove_edition_stream(store.memory(), sref(&fork))
        .ready()
        .unwrap();

    let caught = changed(&mut catch_up, &store, &registry);
    assert_eq!(caught.map(|c| c.handed().to_vec()), Some(vec![]));
    assert_eq!(recorder.take(), []);
    store.calls();
    assert!(changed(&mut catch_up, &store, &registry).is_none());
    let calls = store.calls();
    assert_eq!((calls.units, calls.streams), (0, vec![]), "owed no more");
}

/// WHY: a book the projector failed is owed until handed, though nothing
/// is committed again: the next step hands it, reading that stream alone.
#[test]
fn a_failed_stream_is_stepped_again_alone() {
    let (store, registry, recorder, mut catch_up) = caught_up_with_idle(false);
    deposit(store.memory(), &registry, 6, 3, 4);
    recorder.fail(Some(cover("account", 6)));
    let failed = catch_up
        .step_if_changed(&store, registry.catalog())
        .ready()
        .unwrap();
    assert_eq!(failed.map(|c| c.failures().len()), Some(1));
    recorder.fail(None);
    store.calls();

    changed(&mut catch_up, &store, &registry);
    let calls = store.calls();
    assert_eq!(recorder.take(), [(cover("account", 6), vec![2], 3)]);
    assert_eq!(
        (calls.covers, calls.distinct_streams()),
        (0, vec![cover("account", 6)]),
        "the failed stream alone"
    );
}
