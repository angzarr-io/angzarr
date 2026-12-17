//! What a bus served.

use std::collections::BTreeMap;
use std::fmt;

use angzarr_proto::v1::Cover;
use coded_diagnostic::{code, Arg, Diagnostic, Report as Cause};

use crate::OrderingKey;

/// What a bus served in one [`Bus::serve`](crate::Bus::serve), the totals
/// of what it reported ([`Report`]): how many items its handlers returned
/// handled, and its failures. An item held again and again (a retry policy
/// that never gives up, the default, holds it at every retry for as long
/// as its failure lasts) keeps its first [`Served::HELD_KEPT`] holds, the
/// rest counted ([`Served::repeated`]), so a tally a host keeps for its
/// process's life grows with the items that failed, not with their
/// retries. What became of an item in the end (passed, dead-lettered) is
/// always kept.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Served {
    handled: u64,
    failures: Vec<Failed>,
    unstarted: Vec<Unstarted>,
    /// How many holds of each item held now are kept: by subscription,
    /// stream and sequence.
    holding: BTreeMap<(String, OrderingKey, Option<u64>), usize>,
    /// The holds counted, not kept.
    repeated: u64,
}

/// What became of an item that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Held: it will be handed again, after its retry delay. A held item
    /// holds its stream: nothing after it is handed meanwhile.
    Held,
    /// Passed: the stream's position is past it; it is not handed again,
    /// and the stream goes on. Its failure is dead-lettered, its letter
    /// kept, or, for a handler whose outputs go through an outbox, is an
    /// output left owed there, sent again by the handler's runtime.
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
    /// Why: the failing step's own reason and args.
    pub cause: Cause,
    /// The status the failing step answered (a caller of it would have
    /// been answered so); none for a failure no handler answered.
    pub status: Option<angzarr_proto::google::rpc::Code>,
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
    /// Its restart cursor is one the store's change feed no longer keeps
    /// (older than its retention, another store's, a restored backup's),
    /// so what changed while no serve ran cannot be told: its start's
    /// catch-up did not run. It is served live, its cursor moved to the
    /// feed's position; what it is owed from before is found by the
    /// diagnostic of behind streams and handed by a triggered catch-up,
    /// never by a full scan (the owner's amendment of decision 14.166).
    /// Reported once, at the start (or the advance) that met it.
    CursorOverflowed {
        /// The subscription's name.
        subscription: String,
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
            Unstarted::CursorOverflowed { .. } => code!("cursor-overflowed"),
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
            Unstarted::CursorOverflowed { subscription } => {
                vec![("subscription", Arg::Str(subscription.clone()))]
            }
        }
    }
}

/// A sequencing anomaly a serve or a drive met in a subscription's marks
/// (decision 14.172 as amended): reported as it is met
/// ([`Report::Anomaly`]), never absorbed. What the hub does with the
/// stream is what it did without it; the report is what tells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anomaly {
    /// The subscription's name.
    pub subscription: String,
    /// The stream.
    pub stream: Cover,
    /// What was met.
    pub kind: Anomalous,
}

/// What an [`Anomaly`] met, each mark a next sequence (every sequence
/// below it handled).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Anomalous {
    /// Its handler records its own marks
    /// ([`Positions::self_recorded`](crate::Positions::self_recorded)) and
    /// answered `sequence` handled, and its mark, read back, is `mark`,
    /// not past it: its commit did not record what it answered.
    Unmoved { sequence: u64, mark: u64 },
    /// Its tracker's mark, read again, is `mark`, behind `recorded`, where
    /// this hub last read or recorded it: a mark moved backwards. The
    /// lane hands from its own mark still; it records from the one read.
    Behind { recorded: u64, mark: u64 },
    /// Its tracker's mark is `mark`, past `head`, the stream's next
    /// sequence: it claims events the stream does not hold, so events
    /// written up to it would be passed unhanded.
    Ahead { mark: u64, head: u64 },
}

impl fmt::Display for Anomaly {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Anomaly {}

impl Diagnostic for Anomaly {
    fn code(&self) -> &str {
        match self.kind {
            Anomalous::Unmoved { .. } => code!("mark-unmoved"),
            Anomalous::Behind { .. } => code!("mark-behind"),
            Anomalous::Ahead { .. } => code!("mark-ahead"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let mut args = vec![
            ("subscription", Arg::Str(self.subscription.clone())),
            ("stream", Arg::Str(stream_text(&self.stream))),
        ];
        let (first, second) = match self.kind {
            Anomalous::Unmoved { sequence, mark } => (("sequence", sequence), ("mark", mark)),
            Anomalous::Behind { recorded, mark } => (("recorded", recorded), ("mark", mark)),
            Anomalous::Ahead { mark, head } => (("mark", mark), ("head", head)),
        };
        args.push((first.0, Arg::Uint(first.1)));
        args.push((second.0, Arg::Uint(second.1)));
        args
    }
}

/// A stream as an anomaly names it: `aggregate/root`, then `@edition`
/// outside the main timeline.
fn stream_text(stream: &Cover) -> String {
    let root = (stream.root.as_ref()).map_or_else(String::new, ToString::to_string);
    match &stream.edition {
        Some(edition) => format!("{}/{root}@{edition}", stream.aggregate),
        None => format!("{}/{root}", stream.aggregate),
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
    /// A sequencing anomaly in a subscription's marks.
    Anomaly(&'a Anomaly),
}

impl Served {
    /// How many holds of one item are kept before the rest are counted:
    /// enough to see the default retry policy's delays grow to its longest
    /// (1, 2, 4 and so on to 60 s, then 60 s again).
    pub const HELD_KEPT: usize = 8;

    /// Nothing served.
    pub fn new() -> Served {
        Served::default()
    }

    /// How many holds were counted, not kept: each an item's hold past its
    /// first [`Served::HELD_KEPT`].
    pub fn repeated(&self) -> u64 {
        self.repeated
    }

    /// How many items were handled.
    pub fn handled(&self) -> u64 {
        self.handled
    }

    /// What failed, in the order it did: of an item held again and again,
    /// its first [`Served::HELD_KEPT`] holds (the rest are counted,
    /// [`Served::repeated`]), and what became of it in the end.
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

    /// `failed` too: kept, or, a hold of an item past its first
    /// [`Served::HELD_KEPT`], counted.
    pub fn push(&mut self, failed: Failed) {
        if self.keeps(&failed) {
            self.failures.push(failed);
        }
    }

    /// `report` too: a handled item counted (its holds, if it was held,
    /// forgotten), a failure kept (or, a hold of an item past its first
    /// [`Served::HELD_KEPT`], counted), a subscription kept from starting
    /// kept.
    pub fn record(&mut self, report: &Report<'_>) {
        match report {
            Report::Handled {
                subscription,
                stream,
                sequence,
            } => {
                self.handled += 1;
                self.ended(subscription, stream, Some(*sequence));
            }
            Report::Failed(failed) => {
                if self.keeps(failed) {
                    self.failures.push((*failed).clone());
                }
            }
            Report::Unstarted(unstarted) => self.unstarted.push((*unstarted).clone()),
            Report::Anomaly(_) => {}
        }
    }

    /// Whether `failed` is kept; one that is not is counted. An item's end
    /// (passed, dead-lettered) is kept, and a hold of it after that (its
    /// stream repaired, failing again) starts its count anew.
    fn keeps(&mut self, failed: &Failed) -> bool {
        if failed.outcome != Outcome::Held {
            self.ended(&failed.subscription, &failed.stream, failed.sequence);
            return true;
        }
        let item = (
            failed.subscription.clone(),
            OrderingKey::of(&failed.stream),
            failed.sequence,
        );
        let kept = self.holding.entry(item).or_default();
        if *kept < Served::HELD_KEPT {
            *kept += 1;
            return true;
        }
        self.repeated += 1;
        false
    }

    /// The item at `sequence` of `stream` for `subscription` is no longer
    /// held (handled, passed or dead-lettered): its count of holds is
    /// forgotten, so what is kept of it grows with the items held now.
    fn ended(&mut self, subscription: &str, stream: &Cover, sequence: Option<u64>) {
        if self.holding.is_empty() {
            return;
        }
        let item = (subscription.to_string(), OrderingKey::of(stream), sequence);
        self.holding.remove(&item);
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
mod tests;
