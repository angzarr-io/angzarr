//! [`OpeningRefused`]: why a `Follow` call's opening was refused.

use std::fmt;

use angzarr_coordinator_base::{Code, Coded};
use coded_diagnostic::{code, Arg, Diagnostic};

/// A `Follow` call must send `open` first and once; a call that does not is
/// refused INVALID_ARGUMENT. The spec declares no reason key for it
/// (follow-credit.md §4), so the key is this crate's code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpeningRefused {
    /// The call's first item was not `open`, or the call sent none.
    NotOpen,
    /// The call sent `open` again.
    OpenedTwice,
}

impl OpeningRefused {
    /// This refusal as the coordinator answers it.
    pub fn coded(&self) -> Coded {
        Coded::from_diagnostic(Code::InvalidArgument, self)
    }
}

impl fmt::Display for OpeningRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for OpeningRefused {
    fn code(&self) -> &str {
        match self {
            OpeningRefused::NotOpen => code!("follow-not-open"),
            OpeningRefused::OpenedTwice => code!("follow-opened-twice"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

impl std::error::Error for OpeningRefused {}

/// One of every variant, each once: [`crate::diagnostic_samples`].
pub(crate) fn samples() -> Vec<OpeningRefused> {
    vec![OpeningRefused::NotOpen, OpeningRefused::OpenedTwice]
}
