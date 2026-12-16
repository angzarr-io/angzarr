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

/// The database's own failures, as causes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PgError {
    /// The database failed: the store could not say. `sqlstate` is the
    /// server's SQLSTATE, when it answered one (`unavailable`); without one
    /// the driver failed before the server answered, an I/O error or the
    /// pool timing out, under a key of its own (`driver-failed`). `detail`
    /// is the server's or the driver's text, verbatim.
    Unavailable {
        sqlstate: Option<String>,
        detail: String,
    },
    /// A stored value's bytes do not decode as what was written: `detail`
    /// is the decoder's text, verbatim.
    Undecodable { detail: String },
    /// A stored root of `length` bytes, not a UUID's 16.
    BadRoot { length: usize },
    /// A dead letter's stored place, of `kind` and `length` bytes: neither
    /// a sequence (kind 0, eight bytes) nor a command id (kind 1, sixteen).
    BadDeadLetterPlace { kind: u64, length: usize },
    /// A dead letter's replay whose stored outcome names no
    /// `ReplayOutcome`.
    BadReplayOutcome { outcome: String },
}

impl PgError {
    pub fn code(&self) -> &'static str {
        match self {
            PgError::Unavailable {
                sqlstate: Some(_), ..
            } => code!("unavailable"),
            PgError::Unavailable { sqlstate: None, .. } => code!("driver-failed"),
            PgError::Undecodable { .. } => code!("undecodable"),
            PgError::BadRoot { .. } => code!("bad-root"),
            PgError::BadDeadLetterPlace { .. } => code!("bad-dead-letter-place"),
            PgError::BadReplayOutcome { .. } => code!("bad-replay-outcome"),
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
            PgError::Undecodable { detail } => vec![text(detail)],
            PgError::BadRoot { length } => vec![("length", Arg::Uint(*length as u64))],
            PgError::BadDeadLetterPlace { kind, length } => vec![
                ("kind", Arg::Uint(*kind)),
                ("length", Arg::Uint(*length as u64)),
            ],
            PgError::BadReplayOutcome { outcome } => {
                vec![("outcome", Arg::Str(outcome.clone()))]
            }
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
        PgError::Undecodable { detail: detail() },
        PgError::BadRoot { length: 3 },
        PgError::BadDeadLetterPlace { kind: 0, length: 2 },
        PgError::BadReplayOutcome {
            outcome: "REPLAY_OUTCOME_LOST".to_string(),
        },
    ])
}

/// A third party's error the store meets: its text, and the server's
/// SQLSTATE where it has one.
pub(crate) trait Driven: fmt::Display {
    /// The server's SQLSTATE, when the error is the database's.
    fn sqlstate(&self) -> Option<String> {
        None
    }

    /// Its text, verbatim: the server's own message, when it is the
    /// server's.
    fn text(&self) -> String {
        self.to_string()
    }
}

impl Driven for sqlx::Error {
    fn sqlstate(&self) -> Option<String> {
        (self.as_database_error())
            .and_then(|e| e.code())
            .map(|code| code.into_owned())
    }

    fn text(&self) -> String {
        match self.as_database_error() {
            Some(database) => database.message().to_string(),
            None => self.to_string(),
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
}

/// The migrator's error's own source, the driver's error, when it has one.
fn driver(error: &sqlx::migrate::MigrateError) -> Option<&sqlx::Error> {
    match error {
        sqlx::migrate::MigrateError::Execute(error)
        | sqlx::migrate::MigrateError::ExecuteMigration(error, _) => Some(error),
        _ => None,
    }
}

impl Driven for sea_query::error::Error {}

/// The class of a server's failure, by its SQLSTATE (decision 14.164;
/// PostgreSQL's appendix A, "Error Codes").
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Class {
    /// Contention (a deadlock, a serialization failure, a lock wait timed
    /// out, a statement cancelled), a connection lost and replaced by the
    /// pool, or a failure not the medium's: it passes, and the call is
    /// retried.
    Transient,
    /// The medium refuses: a full disk, a read-only server, an I/O error.
    Unwritable,
    /// The content is not what was written: data or an index corrupted.
    Damaged,
}

/// The class of the server's `sqlstate`.
pub(crate) fn class(sqlstate: &str) -> Class {
    match sqlstate {
        // disk_full; read_only_sql_transaction.
        "53100" | "25006" => Class::Unwritable,
        // data_corrupted, index_corrupted.
        "XX001" | "XX002" => Class::Damaged,
        // system_error (io_error and the rest of class 58).
        state if state.starts_with("58") => Class::Unwritable,
        _ => Class::Transient,
    }
}

/// The database's failure, as the port's, in its class: contention, a
/// lost connection or a driver failure with no SQLSTATE, transient; the
/// medium refusing unwritable; corruption damaged. The cause carries the
/// SQLSTATE and the text.
pub(crate) fn unavailable(error: impl Driven) -> StoreError {
    let sqlstate = error.sqlstate();
    let class = sqlstate.as_deref().map_or(Class::Transient, class);
    let cause = PgError::Unavailable {
        sqlstate,
        detail: error.text(),
    }
    .cause();
    match class {
        Class::Transient => StoreError::transient(cause),
        Class::Unwritable => StoreError::unwritable(cause),
        Class::Damaged => StoreError::Damaged { cause },
    }
}

/// A stored root of `length` bytes, not 16: the content is not what was
/// written, damage.
pub(crate) fn bad_root(length: usize) -> StoreError {
    StoreError::Damaged {
        cause: PgError::BadRoot { length }.cause(),
    }
}

/// A stored value that does not decode (`Recovery::Bug`, as `Unreadable`),
/// with the decoder's text.
pub(crate) fn undecodable(detail: String) -> Cause {
    PgError::Undecodable { detail }.cause()
}

/// A database with migrations pending, refused at open (never migrated by
/// it): its level, `applied`, and the build's, `latest`, the difference
/// pending.
pub(crate) fn migrations_pending(applied: u64, latest: u64) -> StoreError {
    StoreError::MigrationsPending {
        pending: latest.saturating_sub(applied),
    }
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
