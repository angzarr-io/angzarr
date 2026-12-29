//! Why Postgres could not answer, and how that reaches the ports.
//!
//! In angzarr-ports' style, through its re-export of coded-diagnostic (no
//! dependency of its own): every error is a `Diagnostic`, a stable
//! kebab-case `code` starting with this crate's name and named `args` that
//! carry data, and its `Display` is the code then the args (` name=value`
//! each), never English (angzarr decision 14.37). What the store answers
//! through the ports is angzarr-ports' [`StoreError`], whose `Unavailable`
//! (in its class), `Damaged`, `Unreadable` and `DeadLetterUnreadable`
//! carry this crate's failure as a [`Cause`], classed by the server's
//! SQLSTATE (decision 14.164). A third party's error (the server's, the
//! driver's, prost's) is carried as it said it: its text verbatim as
//! `ext_err_txt`, beside the SQLSTATE as `sqlstate` where the server gave
//! one.

use std::fmt;

use angzarr_ports::coded_diagnostic::{self, code, Diagnostic};
use angzarr_ports::{Arg, Cause, StoreError};
use sqlx::postgres::PgDatabaseError;

/// The database's own failures, as causes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PgError {
    /// The database failed: the store could not say. `sqlstate` is the
    /// server's SQLSTATE, when it answered one (`unavailable`); without one
    /// the driver failed in a way that is none of the next three, under a key of
    /// its own (`driver-failed`). `detail` is the server's or the driver's text,
    /// verbatim.
    Unavailable {
        sqlstate: Option<String>,
        detail: String,
    },
    /// The server was silent for longer than it is waited for: `detail` is the
    /// system's text, verbatim, as with the next.
    Unanswered { detail: String },
    /// No connection to the server could be made.
    ConnectRefused { detail: String },
    /// Every connection of the pool stayed in use for as long as one is waited for:
    /// `detail` is the pool's text, verbatim.
    PoolTimedOut { detail: String },
    /// A stored value's bytes do not decode as what was written: `detail`
    /// is the decoder's text, verbatim.
    Undecodable { detail: String },
    /// A stored root of `length` bytes, not a UUID's 16.
    BadRoot { length: usize },
    /// The store's stored identity of `length` bytes, not a UUID's 16: 0 where
    /// its row is gone.
    BadIdentity { length: usize },
    /// The stored value in `column` is none that a store writes there.
    BadColumn { column: String },
}

impl PgError {
    pub fn code(&self) -> &'static str {
        match self {
            PgError::Unavailable {
                sqlstate: Some(_), ..
            } => code!("unavailable"),
            PgError::Unavailable { sqlstate: None, .. } => code!("driver-failed"),
            PgError::Unanswered { .. } => code!("unanswered"),
            PgError::ConnectRefused { .. } => code!("connect-refused"),
            PgError::PoolTimedOut { .. } => code!("pool-timed-out"),
            PgError::Undecodable { .. } => code!("undecodable"),
            PgError::BadRoot { .. } => code!("bad-root"),
            PgError::BadIdentity { .. } => code!("bad-identity"),
            PgError::BadColumn { .. } => code!("bad-column"),
        }
    }

    /// The message's args, by name.
    pub fn args(&self) -> Vec<(&'static str, Arg)> {
        let text = |detail: &str| ("ext_err_txt", Arg::Str(detail.to_string()));
        match self {
            PgError::Unavailable { sqlstate, detail } => (sqlstate.as_ref())
                .map(|state| ("sqlstate", Arg::Str(state.clone())))
                .into_iter()
                .chain([text(detail)])
                .collect(),
            PgError::Unanswered { detail }
            | PgError::ConnectRefused { detail }
            | PgError::PoolTimedOut { detail }
            | PgError::Undecodable { detail } => vec![text(detail)],
            PgError::BadRoot { length } | PgError::BadIdentity { length } => {
                vec![("length", Arg::Uint(*length as u64))]
            }
            PgError::BadColumn { column } => vec![("column", Arg::Str(column.clone()))],
        }
    }

    /// As a [`Cause`]: the code and the args.
    pub fn cause(&self) -> Cause {
        Cause::new(self.code(), self.args())
    }
}

impl Diagnostic for PgError {
    fn code(&self) -> &str {
        PgError::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        (PgError::args(self).into_iter())
            .map(|(name, arg)| (name, arg.into()))
            .collect()
    }
}

/// The code then the args (decision 14.37): coded-diagnostic's display.
impl fmt::Display for PgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for PgError {}

/// Every cause this crate gives, one of each: what the catalog check holds
/// the en-US catalog to.
pub fn causes() -> Vec<Cause> {
    errors().iter().map(PgError::cause).collect()
}

/// One of each of this crate's errors, for the catalog test.
pub fn errors() -> Vec<PgError> {
    let detail = || "x".to_string();
    Vec::from([
        PgError::Unavailable {
            sqlstate: Some("40P01".to_string()),
            detail: detail(),
        },
        PgError::Unavailable {
            sqlstate: None,
            detail: detail(),
        },
        PgError::Unanswered { detail: detail() },
        PgError::ConnectRefused { detail: detail() },
        PgError::PoolTimedOut { detail: detail() },
        PgError::Undecodable { detail: detail() },
        PgError::BadRoot { length: 3 },
        PgError::BadIdentity { length: 2 },
        PgError::BadColumn { column: detail() },
    ])
}

/// A third party's error the store meets: its text, and the server's
/// SQLSTATE where it has one.
pub(crate) trait Driven: fmt::Display {
    /// The server's SQLSTATE, when the error is the database's.
    fn sqlstate(&self) -> Option<String> {
        None
    }

    /// Whether the server refused a statement because it was prepared before the
    /// schema changed: the driver has dropped it by then, so the next try prepares it
    /// anew.
    fn stale(&self) -> bool {
        false
    }

    /// Its text, verbatim: the server's own message, when it is the
    /// server's.
    fn text(&self) -> String {
        self.to_string()
    }

    /// The class of the error, when no server answered.
    fn unanswered(&self) -> Class;

    /// Its cause.
    // @spec MANAGE-MEASURE-006
    fn cause(&self) -> PgError {
        PgError::Unavailable {
            sqlstate: self.sqlstate(),
            detail: self.text(),
        }
    }
}

impl Driven for sqlx::Error {
    fn sqlstate(&self) -> Option<String> {
        (self.as_database_error())
            .and_then(|e| e.code())
            .map(|code| code.into_owned())
    }

    /// By the server's routine: of its SQLSTATE (`0A000`) is whatever the server
    /// does not support, too.
    fn stale(&self) -> bool {
        (self.as_database_error())
            .and_then(|error| error.try_downcast_ref::<PgDatabaseError>())
            .is_some_and(|error| error.routine() == Some("RevalidateCachedQuery"))
    }

    fn text(&self) -> String {
        match self.as_database_error() {
            Some(database) => database.message().to_string(),
            None => self.to_string(),
        }
    }

    /// Every connection in use passes by itself. A value that the driver cannot
    /// send is refused each time, and one that it cannot read is not what was
    /// written. The rest say that the server is not to be had or not understood: a
    /// test of the store finds out when it is.
    fn unanswered(&self) -> Class {
        match self {
            sqlx::Error::PoolTimedOut => Class::Transient,
            sqlx::Error::Encode(_) => Class::Refused,
            sqlx::Error::Decode(_) | sqlx::Error::ColumnDecode { .. } => Class::Damaged,
            sqlx::Error::PoolClosed => Class::Lost,
            _ => Class::Unwritable,
        }
    }

    /// The first three are three repairs, and an operator is told which.
    fn cause(&self) -> PgError {
        use std::io::ErrorKind::{ConnectionRefused, TimedOut};
        let detail = self.text();
        match self {
            sqlx::Error::Io(error) if error.kind() == TimedOut => PgError::Unanswered { detail },
            sqlx::Error::Io(error) if error.kind() == ConnectionRefused => {
                PgError::ConnectRefused { detail }
            }
            sqlx::Error::PoolTimedOut => PgError::PoolTimedOut { detail },
            _ => PgError::Unavailable {
                sqlstate: self.sqlstate(),
                detail,
            },
        }
    }
}

impl Driven for sqlx::migrate::MigrateError {
    fn sqlstate(&self) -> Option<String> {
        driver(self).and_then(Driven::sqlstate)
    }

    fn text(&self) -> String {
        driver(self).map_or_else(|| self.to_string(), Driven::text)
    }

    fn unanswered(&self) -> Class {
        driver(self).map_or(Class::Unwritable, Driven::unanswered)
    }

    fn cause(&self) -> PgError {
        let own = || PgError::Unavailable {
            sqlstate: None,
            detail: self.text(),
        };
        driver(self).map_or_else(own, Driven::cause)
    }
}

/// The migrator's error's own source, the driver's error, when it has one.
fn driver(error: &sqlx::migrate::MigrateError) -> Option<&sqlx::Error> {
    match error {
        sqlx::migrate::MigrateError::Execute(error)
        | sqlx::migrate::MigrateError::ExecuteMigration(error, _) => Some(error),
        _ => None,
    }
}

/// A statement that cannot be built is built no better the next time.
impl Driven for sea_query::error::Error {
    fn unanswered(&self) -> Class {
        Class::Refused
    }
}

/// The class of a failure (decision 14.164), the server's by its SQLSTATE
/// (PostgreSQL's appendix A, "Error Codes").
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Class {
    /// It passes by itself, and the call is retried: contention, a write that the
    /// server ended because its process stopped, a server short of memory or of
    /// connections.
    Transient,
    /// Nothing can be written until something changes, a test write finding out when
    /// it has: a full disk, a server that is away, only reads, or lets this role in
    /// or write no more, and whatever a server says that is not known here.
    Unwritable,
    /// The content is not what was written: data or an index corrupted.
    Damaged,
    /// The same bytes are refused every time: more than a statement or a row
    /// holds, a value that no column takes (a NUL in a text), a row against the
    /// tables' rules.
    Refused,
    /// A table or a column is not there: another release's format.
    FormatChanged,
    /// The host has closed its pool: every later call fails.
    Lost,
}

/// The class of the server's `sqlstate`. Only what is known to pass by itself is
/// [`Class::Transient`]: a call is retried for it.
pub(crate) fn class(sqlstate: &str) -> Class {
    match sqlstate {
        // lock_not_available, object_in_use; query_canceled, idle_session_timeout;
        // idle_in_transaction_session_timeout, transaction_timeout; out_of_memory,
        // too_many_connections, configuration_limit_exceeded; unique_violation,
        // of a row that another writer made since: the next try finds it.
        "55P03" | "55006" | "57014" | "57P05" | "25P03" | "25P04" | "53200" | "53300" | "53400"
        | "23505" => Class::Transient,
        // undefined_table, undefined_column.
        "42P01" | "42703" => Class::FormatChanged,
        // data_corrupted, index_corrupted.
        "XX001" | "XX002" => Class::Damaged,
        state => match state.get(..2) {
            // transaction_rollback: a deadlock, a serialization failure, an event
            // that does not run its stream on (`0001_schema.sql`).
            Some("40") => Class::Transient,
            // data_exception; integrity_constraint_violation;
            // program_limit_exceeded.
            Some("22" | "23" | "54") => Class::Refused,
            _ => Class::Unwritable,
        },
    }
}

/// Whether the server said that the `COMMIT` it answered with `error` did not land.
/// An error of the connection, of a server shutting down or of the system may have
/// come after it did, or from a proxy between.
pub(crate) fn refused(error: &sqlx::Error) -> bool {
    let unknown = ["08", "57P", "58"];
    (error.sqlstate()).is_some_and(|state| !unknown.iter().any(|class| state.starts_with(class)))
}

/// The database's failure, as the port's, in its class. The cause carries the
/// SQLSTATE and the text.
pub(crate) fn unavailable(error: impl Driven) -> StoreError {
    let sqlstate = error.sqlstate();
    let class = match sqlstate {
        Some(_) if error.stale() => Class::Transient,
        Some(state) => class(&state),
        None => error.unanswered(),
    };
    failed(class, &error.cause())
}

/// [`unavailable`], of a table that is no store's: one that is not there says nothing
/// of a release's format.
pub(crate) fn untabled(error: sqlx::Error) -> StoreError {
    let cause = error.cause();
    match unavailable(error) {
        StoreError::FormatChanged => failed(Class::Unwritable, &cause),
        other => other,
    }
}

/// No connection to be had from the host's pool: `error`. One that timed out
/// although the pool may still open more (`more`) never reached the server,
/// which is away; one that timed out with all of them in use is contention.
pub(crate) fn unconnected(error: sqlx::Error, more: bool) -> StoreError {
    match error {
        sqlx::Error::PoolTimedOut if more => {
            let detail = error.text();
            failed(Class::Unwritable, &PgError::ConnectRefused { detail })
        }
        error => unavailable(error),
    }
}

fn failed(class: Class, error: &PgError) -> StoreError {
    let cause = error.cause();
    match class {
        Class::Transient => StoreError::transient(cause),
        Class::Unwritable => StoreError::unwritable(cause),
        Class::Damaged => StoreError::Damaged { cause },
        Class::Refused => StoreError::TooLarge { cause },
        Class::FormatChanged => StoreError::FormatChanged,
        Class::Lost => StoreError::Lost { cause },
    }
}

/// A stored root of `length` bytes, not 16: the content is not what was
/// written, damage.
pub(crate) fn bad_root(length: usize) -> StoreError {
    StoreError::Damaged {
        cause: PgError::BadRoot { length }.cause(),
    }
}

/// The store's identity of `length` bytes, not 16; none, its row gone.
pub(crate) fn bad_identity(length: Option<usize>) -> StoreError {
    let length = length.unwrap_or(0);
    StoreError::Damaged {
        cause: PgError::BadIdentity { length }.cause(),
    }
}

/// A stored value in `column` that is none that a store writes there.
pub(crate) fn bad_column(column: &str) -> Cause {
    let column = column.to_string();
    PgError::BadColumn { column }.cause()
}

/// A stored value that does not decode (`Recovery::Bug`, as `Unreadable`),
/// with the decoder's text.
pub(crate) fn undecodable(detail: String) -> Cause {
    PgError::Undecodable { detail }.cause()
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
