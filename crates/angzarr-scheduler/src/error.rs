//! What goes wrong in the scheduler, each a code and its args.

use std::fmt;

use angzarr_embedded::Misconfigured;
use angzarr_embedded::coded_diagnostic::{self, Arg, Diagnostic, code};
use angzarr_store_sqlite::sqlx;

/// Why the scheduler could not do what it was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchedulerError {
    /// An alarm set or cancelled without its name: its sender's error.
    AlarmWithoutName,
    /// An alarm whose target names no stream: its sender's error.
    AlarmWithoutTarget,
    /// The list's table, `list`, was not made, or a row of it not written.
    List {
        /// The list's name, which its table has.
        list: String,
        /// SQLite's own words.
        ext_err_txt: String,
    },
    /// The registry refused a component of the scheduler.
    Misconfigured(Misconfigured),
}

impl SchedulerError {
    /// `error`, met in the table of the list named `list`.
    pub(crate) fn in_list(list: &str, error: &sqlx::Error) -> SchedulerError {
        SchedulerError::List {
            list: list.to_string(),
            ext_err_txt: error.to_string(),
        }
    }
}

impl From<Misconfigured> for SchedulerError {
    fn from(refused: Misconfigured) -> SchedulerError {
        SchedulerError::Misconfigured(refused)
    }
}

/// A refusal of the registry's keeps its own code and args.
impl Diagnostic for SchedulerError {
    fn code(&self) -> &str {
        match self {
            SchedulerError::AlarmWithoutName => code!("alarm-without-name"),
            SchedulerError::AlarmWithoutTarget => code!("alarm-without-target"),
            SchedulerError::List { .. } => code!("list"),
            SchedulerError::Misconfigured(refused) => refused.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            SchedulerError::AlarmWithoutName | SchedulerError::AlarmWithoutTarget => Vec::new(),
            SchedulerError::List { list, ext_err_txt } => vec![
                ("list", Arg::from(list.as_str())),
                ("ext_err_txt", Arg::from(ext_err_txt.as_str())),
            ],
            SchedulerError::Misconfigured(refused) => refused.args(),
        }
    }
}

impl fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for SchedulerError {}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
