//! What a component's dead letters count against: its readiness
//! (decision 14.159; angzarr-project's `bus-interface.md` §2.3 and
//! `dead-letters.md` §8).
//!
//! Every event handler (a projector, a policy, a process manager) reports
//! the set of the conditions that hold for it, `ComponentReadiness`:
//! DEGRADED (a letter it failed on as the receiver, unreplayed, or a
//! stream of its held at a failure), UNDELIVERED (a letter for a command
//! or fact it sent, unreplayed) and HALTED (stopped whole by its failure
//! setting, decision 14.163), the same whether it is served by a
//! subscription or run inline (decision 14.166). No condition hides
//! another, and none says a handler is caught up: whether a stream of its
//! sources is past its position is its coordinator's diagnostic, answered
//! only when asked (decision 14.166). An aggregate reports none.
//!
//! The counts are derived from the letters a [`DeadLetterStore`] keeps
//! ([`DeadLetterStore::letter_counts`]), never from a counter beside them
//! that could drift: a letter counts while it is kept and unreplayed. It
//! stops counting once a replay of it lands (recorded APPLIED or
//! DUPLICATE beside it, [`DeadLetterStore::record_replay`]; decision
//! 14.165), or when it is removed
//! ([`DeadLetterStore::remove_dead_letters`], a removal by id in a write,
//! a drain, or a purge of its stream). Whose a letter is ([`CountsAgainst`]):
//!
//! - `rejected_events` and `rejected_refusal`: the receiver's, its
//!   `source_component`;
//! - `rejected_command` and `rejected_fact` whose page's provenance is
//!   `produced`: the sender's, `Produced.component`, whatever the letter's
//!   `source_component`; with any other provenance (a client's command, an
//!   external fact), no component's;
//! - `undecodable`, an outbox entry whose bytes do not decode (decision
//!   14.160): the sender's, its producer `undecodable.component`, whatever
//!   the letter's `source_component`.
//!
//! A letter whose sender names no component counts against none.
//!
//! A stream held at a failure is one its park mark names a letter on
//! ([`held_at_failure`]; decision 14.168, PARK is state), or one a runtime
//! holds in memory at a retryable failure; HALTED is the runtime's (its
//! failure setting, read from the marks: decision 14.176).
//! [`LetterCount::readiness`] puts the parts together.
//!
//! [`DeadLetterStore`]: crate::DeadLetterStore
//! [`DeadLetterStore::letter_counts`]: crate::DeadLetterStore::letter_counts
//! [`DeadLetterStore::remove_dead_letters`]: crate::DeadLetterStore::remove_dead_letters
//! [`DeadLetterStore::record_replay`]: crate::DeadLetterStore::record_replay

use std::collections::BTreeMap;

use angzarr_proto::v1::angzarr_dead_letter::Payload;

use crate::dyn_store::DynLetterReads;
use crate::error::StoreError;
use crate::store::{DeadLetterStore, ParkMark};
use crate::stream::StreamRef;
use angzarr_proto::v1::{
    command_page, fact_page, AngzarrDeadLetter, ComponentKind, ComponentReadiness, Cover,
    HeldStream, ReadinessCondition,
};

/// Whose readiness a letter counts against.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Against<'a> {
    /// The handler that failed on it, as the receiver: DEGRADED.
    Receiver(&'a str),
    /// The handler that sent the command or fact it holds: UNDELIVERED.
    Sender(&'a str),
}

/// Whose readiness a dead letter counts against (`dead-letters.md` §8).
pub trait CountsAgainst {
    /// The receiver or the sender it counts against; `None` for a letter
    /// that is no component's (a client's command, an external fact, no
    /// payload).
    fn counts_against(&self) -> Option<Against<'_>>;
}

impl CountsAgainst for AngzarrDeadLetter {
    fn counts_against(&self) -> Option<Against<'_>> {
        let sender = match self.payload.as_ref()? {
            Payload::RejectedEvents(_) | Payload::RejectedRefusal(_) => {
                return Some(Against::Receiver(&self.source_component));
            }
            Payload::RejectedCommand(book) => match book.page.as_ref()?.provenance.as_ref()? {
                command_page::Provenance::Produced(produced) => &produced.component,
                command_page::Provenance::Client(_) => return None,
            },
            Payload::RejectedFact(book) => match book.page.as_ref()?.provenance.as_ref()? {
                fact_page::Provenance::Produced(produced) => &produced.component,
                fact_page::Provenance::External(_) => return None,
            },
            Payload::Undecodable(entry) => &entry.component,
        };
        (!sender.is_empty()).then_some(Against::Sender(sender))
    }
}

/// One component's letters: as the receiver (`unreplayed_letters`) and as
/// the sender (`undelivered_outputs`).
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct LetterCount {
    /// Its letters as the receiver: DEGRADED while above 0.
    pub unreplayed_letters: u64,
    /// Its letters as the sender: UNDELIVERED while above 0.
    pub undelivered_outputs: u64,
}

/// What an event handler holds: the streams it holds at a failure (a
/// parked stream among them), and whether it is halted, stopped whole by
/// its failure setting (decision 14.163): no stream of it is handed
/// anything.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct Holds {
    /// The streams held, each once.
    pub streams: Vec<Cover>,
    /// Halted: every other stream waits too.
    pub halted: bool,
}

impl Holds {
    /// `streams` held, the handler not halted.
    pub fn streams(streams: Vec<Cover>) -> Holds {
        Holds {
            streams,
            halted: false,
        }
    }
}

impl LetterCount {
    /// The readiness of `component`, of `kind`, with these letters,
    /// holding `holds`: the conditions that hold, each once, in
    /// [`ReadinessCondition`]'s order, the counts and the held streams
    /// whatever the conditions. A held stream, and a halt, is DEGRADED,
    /// served or inline alike (decision 14.166), and never adds to
    /// `unreplayed_letters`; a halt is HALTED besides. An aggregate's (or a
    /// kind no runtime reports on: `UNSPECIFIED`) is empty, its counts
    /// zero, whatever it was given.
    ///
    /// Each held stream is named alone ([`HeldStream`]): what failed on it
    /// and whether letters park it are its keeper's to say, not this
    /// count's.
    pub fn readiness(
        self,
        component: &str,
        kind: ComponentKind,
        holds: Holds,
    ) -> ComponentReadiness {
        let handler = matches!(
            kind,
            ComponentKind::Projector | ComponentKind::Policy | ComponentKind::ProcessManager
        );
        let (count, held, halted) = match handler {
            true => (self, holds.streams, holds.halted),
            false => (LetterCount::default(), Vec::new(), false),
        };
        let failed = !held.is_empty() || halted;
        let conditions = [
            (
                count.unreplayed_letters > 0 || failed,
                ReadinessCondition::Degraded,
            ),
            (
                count.undelivered_outputs > 0,
                ReadinessCondition::Undelivered,
            ),
            (halted, ReadinessCondition::Halted),
        ];
        ComponentReadiness {
            component: component.to_string(),
            component_kind: kind.into(),
            conditions: (conditions.into_iter())
                .filter(|(holds, _)| *holds)
                .map(|(_, condition)| condition.into())
                .collect(),
            unreplayed_letters: count.unreplayed_letters,
            undelivered_outputs: count.undelivered_outputs,
            held: (held.into_iter())
                .map(|stream| HeldStream {
                    stream: Some(stream),
                    ..HeldStream::default()
                })
                .collect(),
            ..ComponentReadiness::default()
        }
    }
}

/// The streams a readiness names as held.
pub trait HeldCovers {
    /// Each stream of `ComponentReadiness.held`, in its order.
    fn held_covers(&self) -> Vec<Cover>;
}

impl HeldCovers for ComponentReadiness {
    fn held_covers(&self) -> Vec<Cover> {
        (self.held.iter())
            .filter_map(|held| held.stream.clone())
            .collect()
    }
}

/// Every component's letters, by name: what
/// [`DeadLetterStore::letter_counts`](crate::DeadLetterStore::letter_counts)
/// answers.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct LetterCounts(BTreeMap<String, LetterCount>);

impl LetterCounts {
    /// `letters` counted, each against its receiver or its sender
    /// ([`CountsAgainst`]); one that is no component's is not counted.
    pub fn tally<'a>(letters: impl IntoIterator<Item = &'a AngzarrDeadLetter>) -> LetterCounts {
        let mut counts = LetterCounts::default();
        for letter in letters {
            counts.count(letter);
        }
        counts
    }

    /// `letter` counted against its receiver or its sender.
    pub fn count(&mut self, letter: &AngzarrDeadLetter) {
        let (name, sent) = match letter.counts_against() {
            Some(Against::Receiver(name)) => (name, false),
            Some(Against::Sender(name)) => (name, true),
            None => return,
        };
        let count = self.0.entry(name.to_string()).or_default();
        match sent {
            true => count.undelivered_outputs += 1,
            false => count.unreplayed_letters += 1,
        }
    }

    /// A letter kept under `component` whose bytes no longer decode,
    /// counted against it as the receiver: whose it is cannot be read, and
    /// it is kept all the same, so it is counted where it is kept rather
    /// than failing the count of every other.
    pub fn count_unreadable(&mut self, component: &str) {
        let count = self.0.entry(component.to_string()).or_default();
        count.unreplayed_letters += 1;
    }

    /// `component`'s letters: none for a component no letter counts
    /// against.
    pub fn of(&self, component: &str) -> LetterCount {
        self.0.get(component).copied().unwrap_or_default()
    }
}

/// The streams `component` holds at a failure, of those of `aggregates`:
/// each its park mark names a letter on (decision 14.168, PARK is state:
/// written by the coordinator at the failure, never read from a letter's
/// key or what it holds). In [`StreamRef`]'s order, each once. A stream
/// whose letters left its mark holds nothing.
pub async fn held_at_failure<'a, S>(
    store: &S,
    component: &str,
    aggregates: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Cover>, StoreError>
where
    S: DeadLetterStore,
{
    let marks = store.park_marks(component).await?;
    Ok(of_aggregates(marks, aggregates))
}

/// [`held_at_failure`], the marks read through `letters` (a store's
/// [`EventStore::letter_reads`](crate::EventStore::letter_reads)).
pub async fn held_by_marks<'a>(
    letters: &dyn DynLetterReads,
    component: &str,
    aggregates: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Cover>, StoreError> {
    let marks = letters.park_marks(component).await?;
    Ok(of_aggregates(marks, aggregates))
}

/// The streams of `marks` of one of `aggregates`.
fn of_aggregates<'a>(
    marks: Vec<ParkMark>,
    aggregates: impl IntoIterator<Item = &'a str>,
) -> Vec<Cover> {
    let aggregates: Vec<&str> = aggregates.into_iter().collect();
    (marks.into_iter())
        .filter(|mark| aggregates.contains(&mark.stream.aggregate.as_str()))
        .map(|mark| mark.stream)
        .collect()
}

/// Whether `component`'s park mark on `stream` names a letter: the
/// stream parked (decision 14.168).
pub async fn parked(
    letters: &dyn DynLetterReads,
    component: &str,
    stream: StreamRef<'_>,
) -> Result<bool, StoreError> {
    Ok(!letters.park_mark(component, stream).await?.is_empty())
}

#[cfg(test)]
#[path = "readiness.test.rs"]
mod tests;
