//! What is wrong with a stored value, the same over every SQL store.
//!
//! In angzarr-ports' style, through its re-export of coded-diagnostic: each is a
//! `Diagnostic`, a stable kebab-case `code` starting with this crate's name and
//! named `args`, its `Display` the code then the args, never English (angzarr
//! decision 14.37). It reaches the ports as the [`Cause`] of a [`StoreError`]. The
//! decoder's text is carried verbatim as `ext_err_txt`. Why a database did not
//! answer is each store's own to say ([`Dialect`](crate::Dialect)).

use std::fmt;

use angzarr_ports::coded_diagnostic::{self, code, Diagnostic};
use angzarr_ports::{Arg, Cause, StoreError};

/// A stored value that is not what a store writes.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum RowError {
    /// Its bytes do not decode as what was written: `detail` is the decoder's
    /// text, verbatim.
    Undecodable { detail: String },
    /// A root of `length` bytes, not a UUID's 16.
    BadRoot { length: usize },
    /// The store's identity of `length` bytes, not a UUID's 16: 0 where its row is
    /// gone.
    BadIdentity { length: usize },
    /// The value in `column` is none that a store writes there.
    BadColumn { column: String },
}

impl RowError {
    pub fn code(&self) -> &'static str {
        match self {
            RowError::Undecodable { .. } => code!("undecodable"),
            RowError::BadRoot { .. } => code!("bad-root"),
            RowError::BadIdentity { .. } => code!("bad-identity"),
            RowError::BadColumn { .. } => code!("bad-column"),
        }
    }

    /// The message's args, by name.
    pub fn args(&self) -> Vec<(&'static str, Arg)> {
        match self {
            RowError::Undecodable { detail } => vec![("ext_err_txt", Arg::Str(detail.clone()))],
            RowError::BadRoot { length } | RowError::BadIdentity { length } => {
                vec![("length", Arg::Uint(*length as u64))]
            }
            RowError::BadColumn { column } => vec![("column", Arg::Str(column.clone()))],
        }
    }

    /// As a [`Cause`]: the code and the args.
    pub fn cause(&self) -> Cause {
        Cause::new(self.code(), self.args())
    }

    /// The store's damage, with this as its cause.
    pub(crate) fn damage(&self) -> StoreError {
        StoreError::Damaged {
            cause: self.cause(),
        }
    }
}

impl Diagnostic for RowError {
    fn code(&self) -> &str {
        RowError::code(self)
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        (RowError::args(self).into_iter())
            .map(|(name, arg)| (name, arg.into()))
            .collect()
    }
}

/// The code then the args (decision 14.37): coded-diagnostic's display.
impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for RowError {}

/// One of each of this crate's errors, for the catalog tests.
pub fn errors() -> Vec<RowError> {
    let detail = || "x".to_string();
    Vec::from([
        RowError::Undecodable { detail: detail() },
        RowError::BadRoot { length: 3 },
        RowError::BadIdentity { length: 2 },
        RowError::BadColumn { column: detail() },
    ])
}

/// A stored value in `column` that is none that a store writes there.
pub(crate) fn bad_column(column: &str) -> Cause {
    let column = column.to_string();
    RowError::BadColumn { column }.cause()
}

/// A stored value that does not decode, the decoder's text `detail`.
pub(crate) fn undecodable(detail: String) -> Cause {
    RowError::Undecodable { detail }.cause()
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
