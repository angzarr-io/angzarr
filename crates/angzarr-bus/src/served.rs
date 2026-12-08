//! What a bus served.

use std::fmt;

use angzarr_proto::v1::Cover;
use coded_diagnostic::{code, Arg, Diagnostic, Report as Cause};

/// What a bus served in one [`Bus::serve`](crate::Bus::serve), the totals
/// of what it reported ([`Report`]): how many items its handlers returned
/// handled, and every failure.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Served {
    handled: u64,
    failures: Vec<Failed>,
    unstarted: Vec<Unstarted>,
}

/// What became of an item that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Held: it will be handed again, after its retry delay. A held item
    /// holds its stream: nothing after it is handed meanwhile.
    Held,
    /// Dead-lettered and passed: its letter is kept and the stream's
    /// position is past it; it is not handed again, and the stream goes on.
    Passed,
    /// Dead-lettered, and its stream stays held where it was: a delivery
    /// waiting on a sequence no source has, given up at the retry cap. It is
    /// not handed again until an operator repairs the stream.
    DeadLettered,
}

/// One item that failed, and what became of it: held and handed again, or
/// dead-lettered (passed, or its stream held).
#[derive(Clone, Debug, PartialEq)]
pub struct Failed {
    /// The subscription's name.
    pub subscription: String,
    /// The stream.
    pub stream: Cover,
    /// The event's sequence.
    pub sequence: Option<u64>,
    /// Why.
    pub cause: Cause,
    /// What became of it.
    pub outcome: Outcome,
}

/// Why a subscription has not started in a serve. The hub goes on trying:
/// this says it is stuck, not that it gave up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unstarted {
    /// Its tracker's marks cannot be read, and the hub's patience on the
    /// read is spent (its backoff has reached its longest wait). The read
    /// is tried again in place, at that wait, until it succeeds (the
    /// subscription then starts) or the serve is stopped. Reported once per
    /// serve and subscription.
    MarksUnread {
        /// The subscription's name.
        subscription: String,
        /// The tracker's error, as it displays.
        ext_err_txt: String,
    },
}

impl fmt::Display for Unstarted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Unstarted {}

impl Diagnostic for Unstarted {
    fn code(&self) -> &str {
        match self {
            Unstarted::MarksUnread { .. } => code!("marks-unread"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Unstarted::MarksUnread {
                subscription,
                ext_err_txt,
            } => vec![
                ("subscription", Arg::Str(subscription.clone())),
                ("ext_err_txt", Arg::Str(ext_err_txt.clone())),
            ],
        }
    }
}

/// What a serve reports, as each delivery settles (not batched, and not at
/// any idle moment: a broker has none to give). The reference is the bus's,
/// for the call.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Report<'a> {
    /// An item was returned handled: its position is recorded.
    Handled {
        /// The subscription's name.
        subscription: &'a str,
        /// The stream.
        stream: &'a Cover,
        /// The event's sequence.
        sequence: u64,
    },
    /// An item failed, and what became of it.
    Failed(&'a Failed),
    /// A subscription has not started, and why; the hub goes on trying.
    Unstarted(&'a Unstarted),
}

impl Served {
    /// Nothing served.
    pub fn new() -> Served {
        Served::default()
    }

    /// How many items were handled.
    pub fn handled(&self) -> u64 {
        self.handled
    }

    /// What failed, in the order it did.
    pub fn failures(&self) -> &[Failed] {
        &self.failures
    }

    /// What kept a subscription from starting, in the order it was
    /// reported.
    pub fn unstarted(&self) -> &[Unstarted] {
        &self.unstarted
    }

    /// Whether nothing was handled, nothing failed and nothing was kept
    /// from starting.
    pub fn is_empty(&self) -> bool {
        self.handled == 0 && self.failures.is_empty() && self.unstarted.is_empty()
    }

    /// `count` more handled.
    pub fn add_handled(&mut self, count: u64) {
        self.handled += count;
    }

    /// `failed` too.
    pub fn push(&mut self, failed: Failed) {
        self.failures.push(failed);
    }

    /// `report` too: a handled item counted, a failure kept, a
    /// subscription kept from starting kept.
    pub fn record(&mut self, report: &Report<'_>) {
        match report {
            Report::Handled { .. } => self.handled += 1,
            Report::Failed(failed) => self.failures.push((*failed).clone()),
            Report::Unstarted(unstarted) => self.unstarted.push((*unstarted).clone()),
        }
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
mod tests;
