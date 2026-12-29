//! A test's program in a process of its own, which ends itself where the test has it
//! do so, cleaning nothing up, and is started again on the same file. The process is
//! the test binary, asked for the one test that is the program; so what it does is
//! written beside what is asserted of it.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use angzarr_embedded::Spawn;
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::angzarr_ports::faulty::{At, FaultyStore};
use angzarr_store_sqlite::sqlx::{self, Connection as _, sqlite::SqliteConnectOptions};
use angzarr_store_sqlite::{SqliteStore, connect};
use test_dir::TestDir;
use tokio::runtime::Handle;

/// Set for the program: its folder, and what it is to do.
const FOLDER: &str = "ANGZARR_KILLED_FOLDER";
const DOES: &str = "ANGZARR_KILLED_DOES";

/// The comparison at which SQLite, asked to make it, ends the process.
const ENDS: &str = "ends_the_process";

/// Whether it does: not in a program that only runs on a file where another ended.
static ARMED: AtomicBool = AtomicBool::new(false);

/// A program as its test tells it, in its own process.
pub struct Told {
    pub folder: PathBuf,
    pub does: String,
}

/// What this process was told to do, if it is such a program.
pub fn told() -> Option<Told> {
    Some(Told {
        folder: std::env::var_os(FOLDER)?.into(),
        does: std::env::var(DOES).expect("what it does"),
    })
}

/// A test's program and its folder, which outlives each of its runs.
pub struct Program {
    test: &'static str,
    folder: TestDir,
}

impl Program {
    /// The one that `test` is, by its path in the binary (`killed::the_program`).
    pub fn new(test: &'static str) -> Program {
        let folder = TestDir::new("angzarr-killed");
        Program { test, folder }
    }

    pub fn folder(&self) -> &Path {
        self.folder.path()
    }

    fn told(&self, does: &str) -> Output {
        Command::new(std::env::current_exe().expect("the test binary"))
            .args([self.test, "--exact", "--test-threads=1", "--nocapture"])
            .env(FOLDER, self.folder())
            .env(DOES, does)
            .output()
            .expect("the program runs")
    }

    /// It does so, to its own end.
    #[track_caller]
    pub fn does(&self, does: &str) {
        let ran = self.told(does);
        let out = String::from_utf8_lossy(&ran.stdout);
        let errors = String::from_utf8_lossy(&ran.stderr);
        let ran_it = ran.status.success() && out.contains("1 passed");
        assert!(ran_it, "{does}:\n{out}\n{errors}");
    }

    /// It does so, and ends itself on the way, as `does` says where.
    #[track_caller]
    pub fn is_killed(&self, does: &str) {
        let ran = self.told(does);
        let errors = String::from_utf8_lossy(&ran.stderr);
        assert_eq!(signal(&ran), Some(ABORTED), "{does}:\n{errors}");
    }
}

/// The signal that a process which aborts ends with, SIGABRT.
const ABORTED: i32 = 6;

fn signal(ran: &Output) -> Option<i32> {
    std::os::unix::process::ExitStatusExt::signal(&ran.status)
}

/// How a program opens `file`: SQLite ends the process where [`ends_at`] had it.
pub fn options(file: &Path) -> SqliteConnectOptions {
    let compared = |_: &str, _: &str| {
        if ARMED.load(Ordering::SeqCst) {
            std::process::abort();
        }
        std::cmp::Ordering::Equal
    };
    let options = SqliteConnectOptions::new().filename(file);
    options.collation(ENDS, compared)
}

/// The store on `file`.
pub async fn store(file: &Path) -> Arc<FaultyStore<SqliteStore>> {
    let settings = connect::Settings {
        options: options(file),
        ..connect::Settings::default()
    };
    let connections = connect::to_write(file, &settings).await;
    let store = SqliteStore::over(connections.expect("the store opens"));
    Arc::new(FaultyStore::new(store))
}

/// The process ends within the write that is at `moment` of `file`, as SQL words a
/// trigger's, `column` being one of the row that is written: whatever that write did
/// before is there still, and not committed.
pub async fn ends_at(file: &Path, moment: &str, column: &str) {
    let trigger = format!(
        "CREATE TRIGGER ends_the_process {moment} \
         BEGIN SELECT CAST(NEW.{column} AS TEXT) = 'none' COLLATE {ENDS}; END"
    );
    let mut other = sqlx::SqliteConnection::connect_with(&options(file))
        .await
        .expect("the file opens");
    sqlx::raw_sql(sqlx::AssertSqlSafe(trigger))
        .execute(&mut other)
        .await
        .expect("the trigger is made");
    other.close().await.expect("closed");
    ARMED.store(true, Ordering::SeqCst);
}

/// The program's executor. Once it is halted nothing goes on that it was given: what
/// the application saves then is told to none of its handlers.
#[derive(Clone)]
pub struct Tasks {
    runtime: Handle,
    halted: Arc<AtomicBool>,
}

impl Tasks {
    pub fn current() -> Tasks {
        Tasks {
            runtime: Handle::current(),
            halted: Arc::default(),
        }
    }

    /// It halts as `store` is asked for its next write or delete, which is made: a
    /// call's caller runs that itself.
    pub fn halt_at_the_next_write(&self, store: &FaultyStore<SqliteStore>) {
        for call in [At::Write, At::Delete] {
            let halted = Arc::clone(&self.halted);
            store.before(call, move |_| halted.store(true, Ordering::SeqCst));
        }
    }
}

impl Spawn for Tasks {
    fn spawn(&self, mut task: BoxFuture<'static, ()>) {
        let halted = Arc::clone(&self.halted);
        let runs = std::future::poll_fn(move |cx| match halted.load(Ordering::SeqCst) {
            true => Poll::Pending,
            false => task.as_mut().poll(cx),
        });
        drop(self.runtime.spawn(runs));
    }
}
