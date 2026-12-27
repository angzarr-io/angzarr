//! A test's database file: `state.db` in a `test_dir::TestDir` made for it
//! alone, removed with everything in it when its guard drops, on a pass
//! and on a panic alike. Every test of this crate that puts a file on disk
//! takes its path from here.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Once;
use std::time::Duration;

use file_system::{Fs, Kind, Perms};
use os::Mode;
use test_dir::{TestDir, TestFile};

/// The prefix of every directory `database` makes, up to the pid: the
/// `TestDir` prefix and its `-`.
const PREFIX: &str = concat!(env!("CARGO_PKG_NAME"), "-test-");

/// A leftover is swept only once it is this old, so a directory of a live
/// process in another pid namespace sharing the temporary directory is
/// never taken from under it.
const STALE_AFTER: Duration = Duration::from_secs(600);

/// A database file of this test run's own: `state.db` in a fresh
/// `TestDir`, removed with what is in it (the file and its WAL files, or a
/// directory made at the path) when the guard drops, the test passing or
/// not. Declared before the stores on it, it drops after them.
pub(crate) fn database() -> Database {
    static SWEPT: Once = Once::new();
    let dir = TestDir::new(PREFIX.trim_end_matches('-'));
    // A guard cannot drop in a process nothing let run to its end (killed
    // by a timeout or a memory cap), so the next run takes its leftovers
    // from beside its own first directory.
    SWEPT.call_once(|| {
        if let Some(root) = dir.parent() {
            sweep_stale(root, STALE_AFTER, process_is_alive);
        }
    });
    TestFile::in_dir(dir, "state.db")
}

/// A database file's path, removed with its `TestDir` on drop.
pub(crate) type Database = TestFile;

/// The real filesystem every test's files are reached through
/// (rust-support's seam, CLAUDE.md, Layout): a test's database is on the
/// disk, where SQLite opens it. A relative path is the crate's, as cargo
/// runs a test in it.
pub(crate) fn real() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}

/// `bytes` written whole at `path`, on [`real`].
pub(crate) fn write(path: &Path, bytes: impl AsRef<[u8]>) {
    real()
        .write_atomic(path, bytes.as_ref(), Perms::Exact(Mode::FILE))
        .unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
}

/// The bytes at `path`, on [`real`].
pub(crate) fn read(path: &Path) -> Vec<u8> {
    real()
        .read(path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// Which of the database at `path`'s files hold `marker` in their raw bytes:
/// the file itself, its write-ahead log and its rollback journal, each by
/// name. Not its `-shm`, which holds page numbers and no row, and which
/// SQLite's locks are on: closing any descriptor of it lets them go.
///
/// A store that was let go of may still be closing on its connections'
/// threads, which moves the log into the database and removes it. So each
/// file is read in one step, one that is gone holding nothing, and the
/// database last: what leaves the log is then found there.
pub(crate) fn holding(path: &Path, marker: &str) -> Vec<String> {
    let mut files = Vec::new();
    for suffix in ["-wal", "-journal", ""] {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        let file = PathBuf::from(file);
        let bytes = match real().read(&file) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => panic!("read {}: {e}", file.display()),
        };
        if bytes.windows(marker.len()).any(|b| b == marker.as_bytes()) {
            files.push(file.file_name().unwrap().to_string_lossy().into_owned());
        }
    }
    files
}

/// Whether anything is at `path`, on [`real`].
pub(crate) fn exists(path: &Path) -> bool {
    real()
        .exists(path)
        .unwrap_or_else(|e| panic!("look for {}: {e}", path.display()))
}

/// The directory `path` and its missing parents, on [`real`].
pub(crate) fn make_dir(path: &Path) {
    real()
        .create_dir_all(path, Mode::DIR)
        .unwrap_or_else(|e| panic!("make {}: {e}", path.display()));
}

/// The file at `from` copied to `to`, on [`real`].
pub(crate) fn copy(from: &Path, to: &Path) {
    write(to, read(from));
}

/// Whether process `pid` exists. Where that cannot be told (no procfs) it
/// says yes, so nothing is swept there.
fn process_is_alive(pid: u32) -> bool {
    if cfg!(target_os = "linux") {
        exists(&Path::new("/proc").join(pid.to_string()))
    } else {
        true
    }
}

/// The pid in a `<crate>-test-<pid>-...` directory name, `None` for any
/// other name.
fn pid_of(name: &str) -> Option<u32> {
    name.strip_prefix(PREFIX)?.split('-').next()?.parse().ok()
}

/// Remove, from `root`, each `<crate>-test-<pid>-...` directory whose
/// process `alive` says is gone and that has not been touched for
/// `min_age`: what a run killed before its guards dropped left behind.
/// Answers the number removed.
pub(crate) fn sweep_stale(root: &Path, min_age: Duration, alive: impl Fn(u32) -> bool) -> usize {
    let fs = real();
    let Ok(entries) = fs.read_dir(root) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries {
        let Some(pid) = entry.name.to_str().and_then(pid_of) else {
            continue;
        };
        let path = root.join(&entry.name);
        let old = fs
            .symlink_metadata(&path)
            .ok()
            .and_then(|m| m.modified.elapsed().ok())
            .is_some_and(|age| age >= min_age);
        if entry.kind == Kind::Dir && old && !alive(pid) && fs.remove_dir_all(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// The database file at `path` and its WAL files.
fn with_wal(path: &Path) -> [PathBuf; 3] {
    ["", "-wal", "-shm"].map(|suffix| {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        PathBuf::from(file)
    })
}

#[test]
fn a_database_and_its_wal_files_are_gone_once_dropped() {
    let path = database();
    let dir = path.parent().unwrap().to_path_buf();
    let files = with_wal(&path);
    for file in &files {
        write(file, "");
    }
    drop(path);
    for file in &files {
        assert!(!exists(file), "{} was left behind", file.display());
    }
    assert!(!exists(&dir), "{} was left behind", dir.display());
}

#[test]
fn a_directory_made_at_a_database_path_is_gone_once_dropped() {
    let dir = database();
    make_dir(&dir);
    write(&dir.join("state.db"), "");
    let path = dir.to_path_buf();
    drop(dir);
    assert!(!exists(&path), "{} was left behind", path.display());
}

#[test]
fn a_run_killed_before_its_guards_dropped_has_its_directories_swept() {
    let root = database();
    make_dir(&root);
    let make = |name: &str| {
        let dir = root.join(name);
        make_dir(&dir);
        write(&dir.join("state.db"), "");
        dir
    };
    let dead = make(&format!("{PREFIX}4000000-1-0"));
    let alive = make(&format!("{PREFIX}4000001-1-0"));
    let other = make("some-other-4000000-1-0");
    let unparsed = make(&format!("{PREFIX}notapid-1-0"));
    let young = make(&format!("{PREFIX}4000000-2-0"));

    // Nothing is old enough yet.
    assert_eq!(sweep_stale(&root, Duration::from_secs(3600), |_| false), 0);
    assert!(exists(&dead));

    let removed = sweep_stale(&root, Duration::ZERO, |pid| pid == 4_000_001);
    assert!(!exists(&dead), "a dead process's directory was left");
    assert!(!exists(&young), "a dead process's directory was left");
    assert!(exists(&alive), "a live process's directory was taken");
    assert!(exists(&other), "another name was taken");
    assert!(exists(&unparsed), "a name with no pid was taken");
    assert_eq!(removed, 2);
}

/// The sweep finds a killed run's directories by the name `database`
/// gives them: were the `TestDir` prefix and the sweep's to drift apart,
/// the sweep would match nothing and a killed run's files would pile up
/// unnoticed.
#[test]
fn a_database_directory_is_one_the_sweep_knows_as_this_process() {
    let path = database();
    let name = path
        .parent()
        .unwrap()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(pid_of(name), Some(std::process::id()));
}

/// A store over connections [`crate::connect::to_write`] made to the file
/// at `path`, as a host opens one to write.
pub(crate) async fn open(path: &Path) -> Result<crate::SqliteStore, angzarr_ports::StoreError> {
    Ok(crate::SqliteStore::over(
        crate::connect::to_write(path, &settings()).await?,
    ))
}

/// [`open`], its writes waiting ten minutes for their turn: for a test in which every
/// one of many writers lands, however slow the disk is.
pub(crate) async fn open_patient(
    path: &Path,
) -> Result<crate::SqliteStore, angzarr_ports::StoreError> {
    let settings = crate::connect::Settings {
        busy_timeout: angzarr_ports::SignedDuration::from_mins(10),
        ..settings()
    };
    Ok(crate::SqliteStore::over(
        crate::connect::to_write(path, &settings).await?,
    ))
}

/// The instant the tests' backups are taken at: 2026-10-31 21:45:07.042
/// UTC.
pub(crate) const BACKED_UP_AT: Duration = Duration::from_millis(1_793_483_107_042);

/// A host's time standing at [`BACKED_UP_AT`].
pub(crate) struct Standing;

impl angzarr_ports::Time for Standing {
    fn sleep(&self, _after: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_ports::time::Timestamp {
        angzarr_ports::time::Timestamp::UNIX_EPOCH + BACKED_UP_AT
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// The host's time as the tests' racing writers take it: tokio's timer,
/// a sleep counted from when it is made. Only its sleep is read.
pub(crate) struct OnTokio;

impl angzarr_ports::Time for OnTokio {
    fn sleep(&self, after: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        let deadline = tokio::time::Instant::now().checked_add(after);
        Box::pin(async move {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        })
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        angzarr_ports::Timestamp::UNIX_EPOCH + BACKED_UP_AT
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// A pause of `after` on the host's time ([`OnTokio`]), for the tests'
/// racing writers.
pub(crate) fn pause(after: Duration) -> angzarr_ports::BoxFuture<'static, ()> {
    angzarr_ports::Time::sleep(&OnTokio, after)
}

/// What the tests back a store up with, as a host gives it: its time
/// ([`Standing`]) and its filesystem ([`real`]).
pub(crate) fn backer() -> crate::connect::Backer {
    crate::connect::Backer {
        time: std::sync::Arc::new(Standing),
        fs: std::sync::Arc::new(real()),
    }
}

/// `path` on [`real`], as a host names a backup it asks for.
pub(crate) fn backup_at(path: impl Into<PathBuf>) -> crate::connect::BackupTarget {
    crate::connect::BackupTarget {
        fs: std::sync::Arc::new(real()),
        path: path.into(),
    }
}

/// The default settings with the tests' [`backer`]: how the tests open a
/// store, as a host does.
pub(crate) fn settings() -> crate::connect::Settings {
    crate::connect::Settings {
        backer: Some(backer()),
        ..crate::connect::Settings::default()
    }
}

/// A store over connections [`crate::connect::to_read`] made to the file
/// at `path`, as a host opens one to read; `None` if there is no file.
pub(crate) async fn open_existing(
    path: &Path,
) -> Result<Option<crate::SqliteStore>, angzarr_ports::StoreError> {
    Ok(
        crate::connect::to_read(&crate::test_database::real(), path, &settings())
            .await?
            .map(crate::SqliteStore::over),
    )
}

/// A store over a database in memory's one connection.
pub(crate) async fn open_in_memory() -> Result<crate::SqliteStore, angzarr_ports::StoreError> {
    Ok(crate::SqliteStore::over(
        crate::connect::in_memory(&crate::connect::Settings::default()).await?,
    ))
}
