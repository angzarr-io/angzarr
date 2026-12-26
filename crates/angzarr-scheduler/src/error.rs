//! What goes wrong in the scheduler, each a code and its args.

use std::fmt;

use angzarr_embedded::Misconfigured;
use angzarr_embedded::coded_diagnostic::{self, Arg, Diagnostic, Report, code};
use angzarr_store_sqlite::sqlx;

use crate::list;

/// Why the scheduler could not do what it was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchedulerError {
    /// An alarm set or cancelled without its name: its sender's error.
    AlarmWithoutName,
    /// An alarm whose target names no stream: its sender's error.
    AlarmWithoutTarget,
    /// An alarm at an instant that there is none of, its nanoseconds negative or a
    /// second or more: its sender's error.
    AlarmAtImpossibleInstant {
        /// The instant's nanoseconds, as sent.
        nanos: i32,
    },
    /// An alarm of the target `aggregate`/`root` is due, and the scheduler did not
    /// confirm that it was told: the clock's report ([`Clock::run`](crate::Clock::run)).
    NotFired {
        /// The target's aggregate.
        aggregate: String,
        /// The target's root.
        root: String,
        /// The alarm's name.
        alarm_id: String,
        /// Why, as the call to the scheduler failed.
        cause: Report,
    },
    /// The list's table, `list`, was not made, not read, or a row of it not written.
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
    /// `error`, met in the table of the list.
    pub(crate) fn in_list(error: &sqlx::Error) -> SchedulerError {
        SchedulerError::List {
            list: list::DECLARED.to_string(),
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
            SchedulerError::AlarmAtImpossibleInstant { .. } => {
                code!("alarm-at-impossible-instant")
            }
            SchedulerError::NotFired { .. } => code!("not-fired"),
            SchedulerError::List { .. } => code!("list"),
            SchedulerError::Misconfigured(refused) => refused.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            SchedulerError::AlarmWithoutName | SchedulerError::AlarmWithoutTarget => Vec::new(),
            SchedulerError::AlarmAtImpossibleInstant { nanos } => {
                vec![("nanos", Arg::Int(i64::from(*nanos)))]
            }
            SchedulerError::NotFired {
                aggregate,
                root,
                alarm_id,
                cause,
            } => vec![
                ("aggregate", Arg::from(aggregate.as_str())),
                ("root", Arg::from(root.as_str())),
                ("alarm_id", Arg::from(alarm_id.as_str())),
                ("cause", Arg::nested(cause)),
            ],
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
