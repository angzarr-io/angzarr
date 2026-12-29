//! Why SQLite could not answer, and how that reaches the ports.
//!
//! In angzarr-ports' style, through its re-export of coded-diagnostic (no
//! dependency of its own): every error is a `Diagnostic`, a stable
//! kebab-case `code` starting with this crate's name and named `args` that
//! carry data, and its `Display` is the code then the args (` name=value`
//! each), never English (angzarr decision 14.37). What the
//! store answers through the ports is angzarr-ports' [`StoreError`], whose
//! `Unavailable` (in its class), `Lost`, `Damaged`, `BackupUncreatable`
//! and `Unreadable` carry this crate's failure as a [`Cause`], its code and
//! args, classed by SQLite's extended result code (decision 14.164). A third party's error (SQLite's, the
//! driver's, prost's) is carried as it said it: its text verbatim as
//! `ext_err_txt`, beside SQLite's whole extended result code as `errno`
//! where it gave one.

use std::fmt;

use angzarr_ports::coded_diagnostic::{self, code, Diagnostic};
use angzarr_ports::{Arg, Cause, StoreError};

/// SQLITE_FULL: the disk has no room, or the file is as large as it may be.
const FULL: u64 = 13;

/// The database's own failures, as causes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum SqlError {
    /// The database itself failed: the store could not say. `errno` is
    /// SQLite's extended result code, when the driver gave one; `detail`
    /// the driver's text, verbatim. With an errno it is SQLite's answer
    /// (`angzarr-store-sqlite-unavailable`; a full disk, SQLITE_FULL,
    /// `angzarr-store-sqlite-full`); without one the driver failed
    /// before SQLite answered, an I/O error or a pool timing out, under a
    /// key of its own whose message names no errno
    /// (`angzarr-store-sqlite-driver-failed`).
    Unavailable { errno: Option<u64>, detail: String },
    /// A stored value's bytes do not decode as what was written: `detail`
    /// is the decoder's text, verbatim.
    Undecodable { detail: String },
    /// A backup's destination, `path`, that could not be created: `detail`
    /// is the operating system's text, verbatim. (Something already there
    /// is angzarr-ports' `BackupExists`.)
    BackupUncreatable { path: String, detail: String },
    /// A file too damaged to open: SQLite finds it malformed or no database
    /// at all. `errno` is SQLite's primary result code, `detail` its text.
    DamagedFile { errno: u64, detail: String },
    /// SQLite answered no row to `PRAGMA data_version`, which always has
    /// one.
    NoDataVersion,
    /// A connection the store held was lost, and its pool connects no
    /// more: connecting again would give a new database in memory, a
    /// change token that could miss a commit, or an open a call pays for,
    /// so it is refused.
    ConnectionLost,
    /// The file at the store's path is another store's: its identity is
    /// not the one the store's own connections read. The store's file was
    /// moved or replaced under it, and what it writes lands in the file
    /// moved away.
    AnotherStore,
    /// A stored root of `length` bytes, not a UUID's 16.
    BadRoot { length: usize },
    /// The store's stored identity, of `length` bytes, not a UUID's 16.
    BadIdentity { length: usize },
    /// The migration ledger's `installed_on` of migration `version`, not
    /// SQLite's `YYYY-MM-DD HH:MM:SS`.
    BadInstalledOn { version: u64, installed_on: String },
    /// A stored value in `column` that is none that the store writes there.
    BadColumn { column: String },
}

impl SqlError {
    pub fn code(&self) -> &'static str {
        match self {
            SqlError::Unavailable {
                errno: Some(FULL), ..
            } => code!("full"),
            SqlError::Unavailable { errno: Some(_), .. } => code!("unavailable"),
            SqlError::Unavailable { errno: None, .. } => code!("driver-failed"),
            SqlError::Undecodable { .. } => code!("undecodable"),
            SqlError::BackupUncreatable { .. } => code!("backup-uncreatable"),
            SqlError::DamagedFile { .. } => code!("damaged-file"),
            SqlError::NoDataVersion => code!("no-data-version"),
            SqlError::ConnectionLost => code!("connection-lost"),
            SqlError::AnotherStore => code!("another-store"),
            SqlError::BadRoot { .. } => code!("bad-root"),
            SqlError::BadIdentity { .. } => code!("bad-identity"),
            SqlError::BadInstalledOn { .. } => code!("bad-installed-on"),
            SqlError::BadColumn { .. } => code!("bad-column"),
        }
    }

    /// The message's args, by name.
    pub fn args(&self) -> Vec<(&'static str, Arg)> {
        let text = |detail: &str| ("ext_err_txt", Arg::Str(detail.to_string()));
        match self {
            SqlError::Unavailable { errno, detail } => errno
                .map(|errno| ("errno", Arg::Uint(errno)))
                .into_iter()
                .chain([text(detail)])
                .collect(),
            SqlError::Undecodable { detail } => vec![text(detail)],
            SqlError::BackupUncreatable { path, detail } => {
                vec![("path", Arg::Str(path.clone())), text(detail)]
            }
            SqlError::DamagedFile { errno, detail } => {
                vec![("errno", Arg::Uint(*errno)), text(detail)]
            }
            SqlError::NoDataVersion | SqlError::ConnectionLost | SqlError::AnotherStore => {
                Vec::new()
            }
            SqlError::BadRoot { length } | SqlError::BadIdentity { length } => {
                vec![("length", Arg::Uint(*length as u64))]
            }
            SqlError::BadInstalledOn {
                version,
                installed_on,
            } => vec![
                ("version", Arg::Uint(*version)),
                ("installed_on", Arg::Str(installed_on.clone())),
            ],
            SqlError::BadColumn { column } => vec![("column", Arg::Str(column.clone()))],
        }
    }

    /// As a [`Cause`]: the code and the args.
    pub fn cause(&self) -> Cause {
        Cause::new(self.code(), self.args())
    }
}

/// `args` as coded-diagnostic's: angzarr-ports' `From`, each by name.
fn diagnostic_args(args: Vec<(&'static str, Arg)>) -> Vec<(&'static str, coded_diagnostic::Arg)> {
    args.into_iter()
        .map(|(name, arg)| (name, arg.into()))
        .collect()
}

impl Diagnostic for SqlError {
    fn code(&self) -> &str {
        SqlError::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        diagnostic_args(SqlError::args(self))
    }
}

/// The code then the args (decision 14.37): coded-diagnostic's display.
impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for SqlError {}

/// What an integrity check found: the database file is sound, or it is
/// damaged.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Integrity {
    /// The database reported no problem.
    Intact,
    /// The database reported at least one problem.
    Damaged(Damage),
}

/// The problems the database reported in its own file, as it worded them:
/// at least one. A database keeps its own wording, so each problem is text
/// that was read, not a message to translate.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Damage {
    pub(crate) problems: Vec<String>,
}

impl Damage {
    /// Every problem reported, in the database's order; never empty.
    pub fn problems(&self) -> &[String] {
        &self.problems
    }

    fn first(&self) -> &str {
        self.problems.first().map_or("", String::as_str)
    }

    fn more(&self) -> usize {
        self.problems.len().saturating_sub(1)
    }

    pub fn code(&self) -> &'static str {
        code!("damaged")
    }

    pub fn args(&self) -> Vec<(&'static str, Arg)> {
        vec![
            ("first", Arg::Str(self.first().to_string())),
            ("more", Arg::Uint(self.more() as u64)),
        ]
    }
}

impl Diagnostic for Damage {
    fn code(&self) -> &str {
        Damage::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        diagnostic_args(Damage::args(self))
    }
}

/// The code then the args (decision 14.37): coded-diagnostic's display.
impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// Every cause this crate can put in a [`StoreError`], one each, for the
/// catalog test; and a [`Damage`].
pub fn causes() -> Vec<Cause> {
    errors().iter().map(SqlError::cause).collect()
}

/// One of each of this crate's errors, for the catalog test.
pub fn errors() -> Vec<SqlError> {
    let detail = || "x".to_string();
    Vec::from([
        SqlError::Unavailable {
            errno: Some(1),
            detail: detail(),
        },
        SqlError::Unavailable {
            errno: Some(FULL),
            detail: detail(),
        },
        SqlError::Unavailable {
            errno: None,
            detail: detail(),
        },
        SqlError::Undecodable { detail: detail() },
        SqlError::BackupUncreatable {
            path: "/x/state.db.pre-4".to_string(),
            detail: detail(),
        },
        SqlError::DamagedFile {
            errno: 26,
            detail: detail(),
        },
        SqlError::NoDataVersion,
        SqlError::ConnectionLost,
        SqlError::AnotherStore,
        SqlError::BadRoot { length: 3 },
        SqlError::BadIdentity { length: 3 },
        SqlError::BadInstalledOn {
            version: 4,
            installed_on: "yesterday".to_string(),
        },
        SqlError::BadColumn {
            column: "event".to_string(),
        },
    ])
}

/// A damage report, for the catalog test.
pub fn damage_sample() -> Damage {
    Damage {
        problems: vec!["x".to_string(), "y".to_string()],
    }
}

/// A third party's error the store meets: its text, and SQLite's extended
/// result code where it has one.
pub(crate) trait Driven: fmt::Display {
    /// SQLite's whole extended result code, when the error is the
    /// database's: never only its primary byte, since the class is read
    /// from all of it (decision 14.164).
    fn errno(&self) -> Option<u64> {
        None
    }

    /// Its text, verbatim: the database's own message, when it is the
    /// database's.
    fn text(&self) -> String {
        self.to_string()
    }
}

impl Driven for sqlx::Error {
    fn errno(&self) -> Option<u64> {
        self.as_database_error()
            .and_then(|e| e.code())
            .and_then(|code| code.parse::<u64>().ok())
    }

    fn text(&self) -> String {
        match self.as_database_error() {
            Some(database) => database.message().to_string(),
            None => self.to_string(),
        }
    }
}

impl Driven for sqlx::migrate::MigrateError {
    fn errno(&self) -> Option<u64> {
        self.driver().and_then(Driven::errno)
    }

    fn text(&self) -> String {
        self.driver().map_or_else(|| self.to_string(), Driven::text)
    }
}

/// The migrator's error's own source, the driver's error, when it has one.
trait Migrating {
    fn driver(&self) -> Option<&sqlx::Error>;
}

impl Migrating for sqlx::migrate::MigrateError {
    fn driver(&self) -> Option<&sqlx::Error> {
        match self {
            sqlx::migrate::MigrateError::Execute(error)
            | sqlx::migrate::MigrateError::ExecuteMigration(error, _) => Some(error),
            _ => None,
        }
    }
}

impl Driven for sea_query::error::Error {}

impl Driven for &str {}

/// SQLite's result code for a statement that its schema does not allow: no such
/// table or column, or one too many.
pub(crate) const SQLITE_ERROR: u64 = 1;

/// The class of SQLite's failure, by its extended result code (decision
/// 14.164; angzarr-project's `health.md` §5, the reference adapter's
/// table, after [rescode](https://www.sqlite.org/rescode.html)).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Class {
    /// Contention (BUSY, LOCKED) or a failure not the medium's: it passes.
    Transient,
    /// The medium refuses: FULL, IOERR, READONLY, CANTOPEN at runtime.
    Unwritable,
    /// Only a reopen mends it: the file moved (READONLY_DBMOVED), or a
    /// failed fsync (IOERR_FSYNC), after which no success is trusted.
    Lost,
    /// The row is past SQLite's limit on one (TOOBIG): the same bytes are
    /// refused every time, others land.
    TooLarge,
    /// The content is not what was written: a short read (a truncated
    /// file), a corrupt filesystem, CORRUPT, NOTADB.
    Damaged,
}

/// SQLite's extended result codes the table names by more than their
/// primary code.
const SQLITE_READONLY_DBMOVED: u64 = 1032;
const SQLITE_IOERR_FSYNC: u64 = 1034;
const SQLITE_IOERR_SHORT_READ: u64 = 522;
const SQLITE_IOERR_CORRUPTFS: u64 = 8458;

/// The class of SQLite's extended result `code`.
fn class(code: u64) -> Class {
    match code {
        SQLITE_READONLY_DBMOVED | SQLITE_IOERR_FSYNC => Class::Lost,
        SQLITE_IOERR_SHORT_READ | SQLITE_IOERR_CORRUPTFS => Class::Damaged,
        // FULL, IOERR, READONLY, CANTOPEN; CORRUPT, NOTADB; TOOBIG.
        _ => match code & 0xff {
            13 | 10 | 8 | 14 => Class::Unwritable,
            11 | 26 => Class::Damaged,
            18 => Class::TooLarge,
            _ => Class::Transient,
        },
    }
}

/// Why the store did not answer in what format it is: SQLite finding no such
/// table or column in its ledger or its stamp says that it is in one that this
/// build cannot ask, which no later try changes; any other failure is as
/// `otherwise` says.
pub(crate) fn unasked<E: Driven>(error: E, otherwise: fn(E) -> StoreError) -> StoreError {
    match error.errno() {
        Some(SQLITE_ERROR) => StoreError::FormatChanged,
        _ => otherwise(error),
    }
}

/// The database's failure, as the port's, in its class (decision 14.164):
/// contention, or a driver failure with no code of SQLite's, transient; the
/// medium refusing unwritable; a moved file or a failed fsync lost; a
/// short read, a corrupt filesystem or file damaged; a row past SQLite's limit
/// too large. The cause carries the
/// driver's whole code and its text.
pub(crate) fn unavailable(error: impl Driven) -> StoreError {
    let errno = error.errno();
    let cause = SqlError::Unavailable {
        errno,
        detail: error.text(),
    }
    .cause();
    match errno.map_or(Class::Transient, class) {
        Class::Transient => StoreError::transient(cause),
        Class::Unwritable => StoreError::unwritable(cause),
        Class::TooLarge => StoreError::TooLarge { cause },
        Class::Lost => StoreError::Lost { cause },
        Class::Damaged => StoreError::Damaged { cause },
    }
}

/// A stored root of `length` bytes, not 16: the content is not what was
/// written, damage.
pub(crate) fn bad_root(length: usize) -> StoreError {
    StoreError::Damaged {
        cause: SqlError::BadRoot { length }.cause(),
    }
}

/// A stored value in `column` that is none that the store writes there.
pub(crate) fn bad_column(column: &str) -> Cause {
    let column = column.to_string();
    SqlError::BadColumn { column }.cause()
}

/// The store's stored identity of `length` bytes, not 16: the content is
/// not what was written, damage.
pub(crate) fn bad_identity(length: usize) -> StoreError {
    StoreError::Damaged {
        cause: SqlError::BadIdentity { length }.cause(),
    }
}

/// The file at the store's path another store's, found by a test write:
/// only a reopen mends it.
pub(crate) fn another_store() -> StoreError {
    StoreError::Lost {
        cause: SqlError::AnotherStore.cause(),
    }
}

/// SQLite answered no row to `PRAGMA data_version`.
pub(crate) fn no_data_version() -> StoreError {
    StoreError::transient(SqlError::NoDataVersion.cause())
}

/// A store with migrations pending, opened by settings that refuse them,
/// refused at open: its level, `applied`, and the build's, `latest`, the
/// difference pending.
pub(crate) fn migrations_pending(applied: u64, latest: u64) -> StoreError {
    StoreError::MigrationsPending {
        pending: latest.saturating_sub(applied),
    }
}

/// A backup's destination that could not be created, refused at open, with
/// the operating system's text.
pub(crate) fn backup_uncreatable(path: &std::path::Path, error: &std::io::Error) -> StoreError {
    let target = path.display().to_string();
    StoreError::BackupUncreatable {
        cause: SqlError::BackupUncreatable {
            path: target.clone(),
            detail: error.to_string(),
        }
        .cause(),
        target,
    }
}

/// A database file too damaged to open, as the port's damage
/// (`angzarr-store-sqlite-damaged-file`): SQLite's result code `errno` and
/// its text.
pub(crate) fn damaged(errno: u64, detail: String) -> StoreError {
    StoreError::Damaged {
        cause: SqlError::DamagedFile { errno, detail }.cause(),
    }
}

/// A stored value that does not decode (`Recovery::Bug`, as `Unreadable`),
/// with the decoder's text.
pub(crate) fn undecodable(detail: String) -> Cause {
    SqlError::Undecodable { detail }.cause()
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
