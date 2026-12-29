//! What goes wrong in the scheduler, each a code and its args.

use std::fmt;

use angzarr_embedded::coded_diagnostic::{self, Arg, Diagnostic, Report, code};
use angzarr_embedded::{Misconfigured, StoreError};

use crate::list;

/// Why the scheduler could not do what it was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SchedulerError {
    /// An alarm set or cancelled without its name: its sender's error.
    AlarmWithoutName,
    /// An alarm set under a name that not every database can keep: its sender's error.
    AlarmNameUnfit {
        /// How long the name is.
        bytes: usize,
        /// How long one may be.
        most: usize,
    },
    /// An alarm whose target names no stream: its sender's error.
    AlarmWithoutTarget,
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
        /// Why, as the table answered.
        cause: Report,
    },
    /// The registry refused a component of the scheduler.
    Misconfigured(Misconfigured),
}

impl SchedulerError {
    /// `error`, met in the table of the list.
    pub(crate) fn in_list(error: &StoreError) -> SchedulerError {
        SchedulerError::List {
            list: list::DECLARED.to_string(),
            cause: Report::of(error),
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
            SchedulerError::AlarmNameUnfit { .. } => code!("alarm-name-unfit"),
            SchedulerError::AlarmWithoutTarget => code!("alarm-without-target"),
            SchedulerError::NotFired { .. } => code!("not-fired"),
            SchedulerError::List { .. } => code!("list"),
            SchedulerError::Misconfigured(refused) => refused.code(),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            SchedulerError::AlarmWithoutName | SchedulerError::AlarmWithoutTarget => Vec::new(),
            SchedulerError::AlarmNameUnfit { bytes, most } => vec![
                ("bytes", Arg::from(*bytes as u64)),
                ("most", Arg::from(*most as u64)),
            ],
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
            SchedulerError::List { list, cause } => vec![
                ("list", Arg::from(list.as_str())),
                ("cause", Arg::nested(cause)),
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
