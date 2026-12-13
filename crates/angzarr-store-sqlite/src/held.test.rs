//! The connections a store holds: every one is made as the store is
//! opened, and none after, so no read, write or read unit pays a
//! connection's open (a host's daemon paid one on every read unit). A
//! read unit draws a read-only connection from the ones held, and the
//! guarantees a unit gives hold on a connection used before: a deferred
//! `BEGIN` that takes no lock, the moment its first read fixes, the handle
//! serving writes and reads while units are open, a unit ended however it
//! ends leaving nothing open for the next, and a store in memory still one
//! database on one connection.

use std::future::Future;
use std::time::Duration;

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::{EventStore, ReadStore, ReadUnit, StreamRef, Watch};

use super::{SqliteStore, MIGRATOR};
use crate::test_database::{database, open, open_existing, open_in_memory};
use crate::Backups;

/// The `tasks` stream `n`, on the main timeline.
fn stream(n: u8) -> StreamRef<'static> {
    main_stream("tasks", n)
}

/// How many read units are held open at once below: as many as a handle
/// serves side by side.
const AT_ONCE: usize = 8;

/// A store's calls of every kind one after another on `store`, writes
/// only if `writes`.
async fn one_after_another(store: &SqliteStore, writes: bool) {
    for n in 0..10u8 {
        if writes {
            append(store, stream(n), 0, &[page(0, 1)]).await.unwrap();
        }
        store.read(stream(n), 0, None).await.unwrap();
        store.change_token().await.unwrap();
        let mut unit = store.begin_read().await.unwrap();
        unit.read(stream(n), 0, None).await.unwrap();
    }
}

/// A store's calls of every kind, one after another and side by side, on
/// `store`; writes only if `writes`. Read units are held side by side, so
/// the store is one on a file.
async fn every_kind_of_call(store: &SqliteStore, writes: bool) {
    one_after_another(store, writes).await;
    let unit = || async {
        let mut unit = store.begin_read().await.unwrap();
        unit.read(stream(1), 0, None).await.unwrap();
        unit
    };
    let read = || async { store.read(stream(1), 0, None).await.unwrap() };
    let side_by_side = tokio::join!(
        unit(),
        unit(),
        unit(),
        unit(),
        read(),
        read(),
        read(),
        read()
    );
    drop(side_by_side);
}

/// Why: a read unit on a file opened a connection of its own every time,
/// and a call finding every connection busy opened another: each paid a
/// cold open. Every connection is made as the store opens; across many
/// reads, writes, change tokens and read units after it, one after another
/// and side by side, the store opens none.
#[tokio::test]
async fn a_store_on_a_file_opens_no_connection_after_its_open() {
    let path = database();
    let store = open(&path).await.unwrap();
    let opened = store.conn().opened();
    every_kind_of_call(&store, true).await;
    assert_eq!(
        store.conn().opened(),
        opened,
        "connections opened after the open"
    );
    store.close().await.unwrap();
}

/// Why: the same for a store opened only to read, a host's reader beside
/// its writer.
#[tokio::test]
async fn a_store_opened_to_read_opens_no_connection_after_its_open() {
    let path = database();
    let writer = open(&path).await.unwrap();
    let reader = open_existing(&path).await.unwrap().unwrap();
    let opened = reader.conn().opened();
    every_kind_of_call(&reader, false).await;
    assert_eq!(
        reader.conn().opened(),
        opened,
        "connections opened after the open"
    );
    reader.close().await.unwrap();
    writer.close().await.unwrap();
}

/// Why: a store in memory is one database on its one connection, made as
/// it opens; a second would be another, empty database.
#[tokio::test]
async fn a_store_in_memory_has_one_connection_and_opens_no_other() {
    let store = open_in_memory().await.unwrap();
    assert_eq!(store.conn().opened(), 1);
    one_after_another(&store, true).await;
    assert_eq!(store.conn().opened(), 1);
}

/// Why: a read unit on a store in memory holds the store's one connection
/// until it ends, the one database there is; the handle's other calls wait
/// for it.
#[tokio::test]
async fn a_read_unit_in_memory_holds_the_one_connection_until_it_ends() {
    let store = open_in_memory().await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let pool = store.conn().connections().held().calls.clone();
    let mut unit = store.begin_read().await.unwrap();
    assert_eq!(
        unit.read(stream(1), 0, None).await.unwrap().next_sequence,
        1
    );
    assert_eq!((pool.size(), pool.num_idle()), (1, 0), "the unit holds it");
    drop(unit);
    assert_eq!(append(&store, stream(1), 1, &[page(1, 2)]).await, Ok(2));
}

/// How often a task was woken.
#[derive(Default)]
struct Wakes(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Wakes {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Why: a call on a store in memory waits, once its work is done, for the
/// one connection to be back in the pool. While another holds it (a read
/// unit, a call side by side), the wait must sleep until it is given back:
/// a wait that wakes itself to look again spins a core for as long as the
/// other holds it.
#[tokio::test]
async fn a_call_in_memory_waits_for_the_one_connection_without_spinning() {
    let store = open_in_memory().await.unwrap();
    let pool = store.conn().connections().held().calls.clone();
    let held = pool.acquire().await.unwrap();
    let wakes = std::sync::Arc::new(Wakes::default());
    let waker = std::task::Waker::from(std::sync::Arc::clone(&wakes));
    let mut settling = std::pin::pin!(store.conn().settling(async {}));
    let polled = settling
        .as_mut()
        .poll(&mut std::task::Context::from_waker(&waker));
    assert!(polled.is_pending(), "it waits for the connection");
    assert_eq!(
        wakes.0.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "asleep while another holds it"
    );
    drop(held);
    settling.await;
    assert_eq!(
        (pool.size(), pool.num_idle()),
        (1, 1),
        "the connection is back"
    );
}

/// Why: a connection a unit read on goes on to serve the next unit. Were
/// the unit's transaction left open on it, the next unit would read the
/// moment the last one began, not its own; each unit on one handle sees
/// the store as it began, and the next sees what was written since.
#[tokio::test]
async fn each_read_unit_on_one_handle_reads_the_moment_it_began() {
    let path = database();
    let store = open(&path).await.unwrap();
    for n in 0..20u64 {
        let mut unit = store.begin_read().await.unwrap();
        assert_eq!(append(&store, stream(1), n, &[page(n, 1)]).await, Ok(n + 1));
        assert_eq!(
            unit.read(stream(1), 0, None).await.unwrap().next_sequence,
            n,
            "unit {n} sees the store as it began"
        );
    }
    let mut last = store.begin_read().await.unwrap();
    assert_eq!(
        last.read(stream(1), 0, None).await.unwrap().next_sequence,
        20
    );
    drop(last);
    store.close().await.unwrap();
}

/// Why: a unit's future dropped at any point (a cancelled caller), inside
/// its `BEGIN` among them, gives its connection back to be used again; one
/// given back inside a transaction would hand the next unit an old moment,
/// or refuse its `BEGIN` for good. After every drop the next unit reads the
/// present.
#[tokio::test]
async fn a_read_unit_dropped_after_any_poll_leaves_the_next_reading_the_present() {
    let path = database();
    let store = open(&path).await.unwrap();
    let mut finished = false;
    for polls in 0..100u64 {
        {
            let mut begin = std::pin::pin!(store.begin_read());
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            for _ in 0..polls {
                if std::future::Future::poll(begin.as_mut(), &mut cx).is_ready() {
                    finished = true;
                    break;
                }
                // Lets the driver's thread answer what was sent, so the polls
                // reach the begin's later steps; nothing asserted depends on
                // how long it takes, only on where each drop falls.
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        assert_eq!(
            append(&store, stream(1), polls, &[page(polls, 1)]).await,
            Ok(polls + 1)
        );
        let mut next = store.begin_read().await.unwrap();
        assert_eq!(
            next.read(stream(1), 0, None).await.unwrap().next_sequence,
            polls + 1,
            "the unit after one dropped at poll {polls}"
        );
        drop(next);
        if finished {
            break;
        }
    }
    assert!(finished, "the begin ran to its end within the polls tried");
    store.close().await.unwrap();
}

/// Why: read units draw on connections of their own, so while as many are
/// open as the handle serves at once, the handle still writes and reads,
/// and each unit still reads the moment it began.
#[tokio::test]
async fn the_handle_writes_and_reads_while_its_units_are_open() {
    let path = database();
    let store = open(&path).await.unwrap();
    append(&store, stream(1), 0, &[page(0, 1)]).await.unwrap();
    let mut units = Vec::new();
    for _ in 0..AT_ONCE {
        units.push(store.begin_read().await.unwrap());
    }
    assert_eq!(append(&store, stream(1), 1, &[page(1, 2)]).await, Ok(2));
    assert_eq!(
        store.read(stream(1), 0, None).await.unwrap().next_sequence,
        2
    );
    for unit in &mut units {
        assert_eq!(
            unit.read(stream(1), 0, None).await.unwrap().next_sequence,
            1
        );
    }
    drop(units);
    store.close().await.unwrap();
}

/// Why: a unit's `BEGIN` is deferred and takes no lock, on a connection
/// used before as on a new one: another handle that waits on no lock at
/// all writes while units are open.
#[tokio::test]
async fn an_open_read_unit_holds_no_lock_a_writer_waits_on() {
    let path = database();
    let store = open(&path).await.unwrap();
    let hasty = impatient(&path).await;
    for n in 0..3u64 {
        let mut unit = store.begin_read().await.unwrap();
        unit.read(stream(1), 0, None).await.unwrap();
        assert_eq!(append(&hasty, stream(1), n, &[page(n, 1)]).await, Ok(n + 1));
    }
    drop(hasty);
    store.close().await.unwrap();
}

/// A store on `path` that waits on no lock: one held against its write
/// fails it at once.
async fn impatient(path: &std::path::Path) -> SqliteStore {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .busy_timeout(Duration::ZERO);
    SqliteStore::on(
        crate::connect::file(
            options,
            Backups::At(path.to_path_buf()),
            &crate::connect::Settings::default(),
        )
        .await
        .unwrap(),
        &MIGRATOR,
    )
}

/// A pool of `max` connections a host makes to `path` with sqlx, the
/// connections it opens counted on `opened`, every one open when it
/// returns.
async fn hosts_pool(
    path: &std::path::Path,
    max: u32,
    read_only: bool,
    opened: &std::sync::Arc<std::sync::atomic::AtomicU64>,
) -> crate::sqlx::SqlitePool {
    let counter = std::sync::Arc::clone(opened);
    let pool = crate::sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(max)
        .min_connections(max)
        .after_connect(move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        })
        .connect_with(
            crate::sqlx::sqlite::SqliteConnectOptions::new()
                .filename(path)
                .read_only(read_only),
        )
        .await
        .unwrap();
    while pool.size() < max {
        tokio::task::yield_now().await;
    }
    pool
}

/// Why: the connections are the host's (inversion of control): a store
/// over pools the host made itself reads and writes with them alone, and
/// across every kind of call opens none.
#[tokio::test]
async fn a_store_over_the_hosts_pools_opens_no_connection_of_its_own() {
    let path = database();
    crate::connect::to_write(&path, &crate::connect::Settings::default())
        .await
        .unwrap()
        .close()
        .await;
    let opened = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let calls = hosts_pool(&path, 4, false, &opened).await;
    let reads = hosts_pool(&path, 4, true, &opened).await;
    let watch = hosts_pool(&path, 1, false, &opened).await;
    let before = opened.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(before, 9, "the host's pools, open");
    let store = SqliteStore::over(crate::SqliteConnections::on_file(
        calls,
        reads,
        watch,
        Backups::Skip,
    ));
    every_kind_of_call(&store, true).await;
    assert_eq!(
        opened.load(std::sync::atomic::Ordering::Relaxed),
        before,
        "connections opened by the store"
    );
    store.close().await.unwrap();
}
