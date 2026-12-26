//! Where a benchmark's database lives, and the shared plumbing: one tokio
//! runtime, one entry point to send a command through (`App::handle` or
//! `Kernel::handle`), and a command-id counter.
//!
//! `Backing::Disk` is a real filesystem (an fsync costs a device flush);
//! `Backing::Tmpfs` is RAM (an fsync costs nothing), so the difference
//! between the two is what the store's fsyncs cost, with the CPU work the
//! same. The store has no public way to set `PRAGMA synchronous`, so this
//! stands in for FULL against NORMAL: it bounds from above what skipping
//! fsync at commit buys.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use angzarr_embedded::{Answer, Failure, Kernel, SnapshotPolicy};
use angzarr_embedded_host::App;
use angzarr_store_sqlite::SqliteStore;
use file_system::Fs;
use test_dir::{OnPanic, TestDir};

use crate::aggregate::{self, Tally};

/// The directory benchmark databases are made under on disk: the build's
/// `target/`, on the repository's own filesystem. `ANGZARR_BENCH_DIR`
/// overrides it.
fn disk_base() -> PathBuf {
    std::env::var_os("ANGZARR_BENCH_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/bench-data"),
        PathBuf::from,
    )
}

/// The RAM-backed directory. `ANGZARR_BENCH_RAM_DIR` overrides it.
fn ram_base() -> PathBuf {
    std::env::var_os("ANGZARR_BENCH_RAM_DIR")
        .map_or_else(|| PathBuf::from("/dev/shm"), PathBuf::from)
}

#[derive(Clone, Copy)]
pub enum Backing {
    Disk,
    Tmpfs,
}

impl Backing {
    pub fn label(self) -> &'static str {
        match self {
            Backing::Disk => "disk",
            Backing::Tmpfs => "tmpfs",
        }
    }

    /// A fresh directory of this backing, removed when it drops.
    pub fn dir(self) -> TestDir {
        let base = match self {
            Backing::Disk => disk_base(),
            Backing::Tmpfs => ram_base(),
        };
        real()
            .create_dir_all(&base, os::Mode::DIR)
            .expect("the bench base directory is made");
        TestDir::under(&base, "angzarr-bench", OnPanic::Remove)
    }
}

/// The runtime every benchmark runs on: multi-threaded, as an application's.
pub fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("a runtime")
    })
}

/// A command id no earlier command used, in this process.
pub fn next_id() -> u128 {
    static ID: AtomicU64 = AtomicU64::new(1);
    u128::from(ID.fetch_add(1, Ordering::Relaxed))
}

/// A stream root no earlier stream used, in this process.
pub fn next_root() -> u128 {
    next_id() + (1 << 100)
}

/// Whether a stream is snapshotted, as a benchmark parameter.
#[derive(Clone, Copy)]
pub enum Snapshots {
    EveryWrite,
    Never,
}

impl Snapshots {
    pub fn label(self) -> &'static str {
        match self {
            Snapshots::EveryWrite => "snapshot-every-write",
            Snapshots::Never => "no-snapshot",
        }
    }

    pub fn policy(self) -> SnapshotPolicy {
        match self {
            Snapshots::EveryWrite => SnapshotPolicy::every(std::num::NonZeroU64::MIN),
            // Never: the interval is never reached.
            Snapshots::Never => SnapshotPolicy::every(std::num::NonZeroU64::MAX),
        }
    }
}

/// The two ways a command reaches the store.
#[derive(Clone, Copy)]
pub enum Via {
    App,
    Kernel,
}

impl Via {
    pub fn label(self) -> &'static str {
        match self {
            Via::App => "App::handle",
            Via::Kernel => "Kernel::handle",
        }
    }
}

/// A store at `path` and the way commands are sent to it, each boxed: the
/// two differ in size by more than an enum should carry.
pub enum Entry {
    App(Box<App<Arc<SqliteStore>>>),
    Kernel(Box<Direct>),
}

/// Commands sent through the kernel to the store directly.
pub struct Direct {
    store: SqliteStore,
    kernel: Kernel,
}

impl Entry {
    pub async fn open(path: &Path, via: Via, snapshots: SnapshotPolicy) -> Entry {
        let store = angzarr_store_sqlite::connect::to_write(path, &Default::default())
            .await
            .map(SqliteStore::over)
            .expect("the store opens");
        match via {
            Via::App => Entry::App(Box::new(
                App::builder(
                    Arc::new(store),
                    aggregate::registry(),
                    angzarr_embedded_host::TokioTime::new(),
                )
                .spawn_on(std::sync::Arc::new(
                    angzarr_embedded_host::TokioSpawn::current(),
                ))
                .snapshot_policy(snapshots)
                .start()
                .await
                .expect("the app starts"),
            )),
            Via::Kernel => Entry::Kernel(Box::new(Direct {
                store,
                kernel: Kernel::new(
                    Settings::new(aggregate::registry()).snapshot_policy(snapshots),
                ),
            })),
        }
    }

    pub fn store(&self) -> &SqliteStore {
        match self {
            Entry::App(app) => app.store(),
            Entry::Kernel(direct) => &direct.store,
        }
    }

    pub async fn send(&self, root: u128, times: u32) -> Result<Answer, Failure<Infallible>> {
        let book = aggregate::add(root, next_id(), times);
        let sampled = aggregate::sampled();
        match self {
            Entry::App(app) => app.handle(book, &sampled).await,
            Entry::Kernel(direct) => {
                direct
                    .kernel
                    .handle::<Tally, _>(&direct.store, book, &sampled)
                    .await
            }
        }
    }

    /// `send`, timed alone, and the statements it sent SQLite.
    pub async fn timed(&self, root: u128, times: u32) -> (Duration, u64) {
        let before = self.store().round_trips();
        let start = Instant::now();
        self.send(root, times)
            .await
            .expect("the command is handled");
        (start.elapsed(), self.store().round_trips() - before)
    }
}

/// Reports a cell's statements per command beside its time.
pub fn report_statements(cell: &str, statements: u64, commands: u64) {
    if commands == 0 {
        return;
    }
    let per = statements as f64 / commands.max(1) as f64;
    println!("STATEMENTS {cell}: {per:.2} per command ({statements} over {commands})");
}

/// The real filesystem the benchmarks' files are reached through
/// (rust-support's seam, CLAUDE.md, Layout): their databases are on the
/// disk or tmpfs being measured. A relative path is the crate's.
pub fn real() -> file_system::Os {
    file_system::Os::new(os::host(), std::path::Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}
