//! Why the program does not start, or run on, told to a person.

use std::fmt;

use angzarr_app::{AppError, HostError};
use coded_diagnostic::{Arg, Diagnostic, Report, code};

use crate::SCHEDULER;

/// What is wrong with how the program was started, but for what angzarr's libraries tell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wrong {
    /// It was asked for what it cannot do.
    Usage {
        argument: String,
    },
    NoFile {
        path: String,
    },
    /// Its file lists no component.
    NoComponents {
        path: String,
    },
    /// An entry that says nothing of what starts it.
    NoLaunch {
        component: String,
    },
    /// A component that sets alarms, without the scheduler.
    NoScheduler {
        component: String,
    },
    LogLevel {
        value: String,
    },
    System {
        ext_err_txt: String,
    },
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Wrong {
    fn code(&self) -> &str {
        match self {
            Wrong::Usage { .. } => code!("usage"),
            Wrong::NoFile { .. } => code!("no-file"),
            Wrong::NoComponents { .. } => code!("no-components"),
            Wrong::NoLaunch { .. } => code!("no-launch"),
            Wrong::NoScheduler { .. } => code!("no-scheduler"),
            Wrong::LogLevel { .. } => code!("log-level"),
            Wrong::System { .. } => code!("system-refused"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Wrong::Usage { argument } => vec![("argument", argument.as_str().into())],
            Wrong::NoFile { path } | Wrong::NoComponents { path } => {
                vec![("path", path.as_str().into())]
            }
            Wrong::NoLaunch { component } | Wrong::NoScheduler { component } => vec![
                ("component", component.as_str().into()),
                ("entry", format!("{SCHEDULER}: {{}}").into()),
            ],
            Wrong::LogLevel { value } => vec![("value", value.as_str().into())],
            Wrong::System { ext_err_txt } => vec![("ext_err_txt", ext_err_txt.as_str().into())],
        }
    }
}

/// Why the program ends, in words.
pub enum Why {
    /// This program's own, or the scheduler's, whose messages angzarr-app does not know.
    Here(Report),
    App(AppError),
}

impl From<Wrong> for Why {
    fn from(wrong: Wrong) -> Why {
        Why::Here(Report::of(&wrong))
    }
}

impl From<std::io::Error> for Why {
    fn from(why: std::io::Error) -> Why {
        let ext_err_txt = why.to_string();
        Wrong::System { ext_err_txt }.into()
    }
}

impl From<HostError> for Why {
    fn from(refused: HostError) -> Why {
        match refused {
            HostError::Register { cause } if is_told_here(&cause) => Why::Here(cause),
            other => Why::App(other.into()),
        }
    }
}

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Why::Here(report) => coded_diagnostic::catalog::render(&messages(), report, f),
            Why::App(error) => write!(f, "{error:?}"),
        }
    }
}

/// This crate's en-US Fluent catalog, its name first: the text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name.
const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

fn messages() -> String {
    [EN_US.1, angzarr_scheduler::EN_US.1].join("\n")
}

fn is_told_here(cause: &Report) -> bool {
    let line = format!("{} =", cause.code());
    messages().lines().any(|message| message.starts_with(&line))
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
