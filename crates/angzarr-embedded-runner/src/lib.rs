//! What a use case reports of a command it sent to angzarr-embedded's
//! kernel: the aggregate's typed refusal ([`Refusal`]), matched as a value,
//! never by its code; or what kept the command from being decided at all
//! ([`Unrun`]), for each use case to report as its own error.

use coded_diagnostic::Report;

/// An aggregate's refusal of a command, as the use case reads it: its typed
/// refusal object, decoded as `R` (`None` for one of another type, the
/// coordinator's `ExpectedSequenceMismatch` among them), and as reported.
#[derive(Clone, PartialEq, Debug)]
pub struct Refusal<R> {
    pub rejection: Option<R>,
    pub report: Report,
}

/// Why a command was not decided: what each use case reports as its own
/// error.
#[derive(Clone, PartialEq, Debug)]
pub enum Unrun {
    /// Every attempt the retry allows failed with a retryable failure;
    /// `error` is the last.
    GaveUp { attempts: u32, error: Report },
    /// The store or the kernel failed in a way a retry will not mend.
    Failed(Report),
}
