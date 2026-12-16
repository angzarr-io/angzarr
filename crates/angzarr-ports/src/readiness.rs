//! What a component's dead letters count against: its readiness
//! (decision 14.159; angzarr-project's `bus-interface.md` §2.3 and
//! `dead-letters.md` §8).
//!
//! Every event handler (a projector, a policy, a process manager) reports
//! the set of the conditions that hold for it, `ComponentReadiness`: BEHIND
//! (its catch-up pass unfinished, or a stream of its held), DEGRADED (a
//! letter it failed on as the receiver, unreplayed), UNDELIVERED (a
//! letter for a command or fact it sent, unreplayed) and HALTED (stopped
//! whole by its failure setting, decision 14.163). An empty set is caught
//! up, and no condition hides another. An aggregate reports none. A
//! condition belongs to the handler's [`Mode`] (decision 14.161): one
//! served by a subscription can be BEHIND; one run inline never is, and a
//! stream it holds at a failure is DEGRADED.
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
//! Where BEHIND, the held streams and HALTED come from is the runtime's
//! (the bus's `CaughtUp` for a served handler, the runtime's failure
//! setting for HALTED); [`LetterCount::readiness`] puts the parts
//! together.
//!
//! [`DeadLetterStore`]: crate::DeadLetterStore
//! [`DeadLetterStore::letter_counts`]: crate::DeadLetterStore::letter_counts
//! [`DeadLetterStore::remove_dead_letters`]: crate::DeadLetterStore::remove_dead_letters
//! [`DeadLetterStore::record_replay`]: crate::DeadLetterStore::record_replay

use std::collections::BTreeMap;

use angzarr_proto::v1::angzarr_dead_letter::Payload;

use crate::dyn_store::DynLetterReads;
use crate::error::StoreError;
use crate::store::{DeadLetterAt, DeadLetterKey, DeadLetterStore, PositionStore};
use crate::stream::{PositionKey, StreamRef};
use angzarr_proto::v1::{
    command_page, fact_page, AngzarrDeadLetter, ComponentKind, ComponentReadiness, Cover,
    ReadinessCondition,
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

/// The mode an event handler runs in, which decides the conditions it can
/// have (decision 14.161; `bus-interface.md` §8).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Served by a subscription, with a catch-up pass and positions a bus
    /// holds: `behind` while its pass is unfinished. A held stream is
    /// BEHIND, the stream named.
    Served {
        /// Its catch-up pass not finished.
        behind: bool,
    },
    /// Run inline, in its trigger's chain, with no subscription: never
    /// BEHIND. A stream it holds at a failure is its error, DEGRADED, the
    /// stream named.
    Inline,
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
    /// The readiness of `component`, of `kind`, with these letters, run
    /// in `mode`, holding `holds`: the conditions that hold, each once, in
    /// [`ReadinessCondition`]'s order, the counts and the held streams
    /// whatever the conditions. A held stream, and a halt, is BEHIND when
    /// served and DEGRADED when inline, and never adds to
    /// `unreplayed_letters`; a halt is HALTED besides, in either mode. An
    /// aggregate's (or a kind no runtime reports on: `UNSPECIFIED`) is
    /// empty, its counts zero, whatever it was given.
    pub fn readiness(
        self,
        component: &str,
        kind: ComponentKind,
        mode: Mode,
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
        let holds = !held.is_empty() || halted;
        let (behind, failed) = match mode {
            Mode::Served { behind } => (handler && (behind || holds), false),
            Mode::Inline => (false, holds),
        };
        let conditions = [
            (behind, ReadinessCondition::Behind),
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
            held_streams: held,
            suspended_streams: Vec::new(),
            suspended_aggregates: Vec::new(),
        }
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

/// The streams `component`, run inline, holds at a failure, of those of
/// `aggregates` (decision 14.161): each where a letter it failed on as the
/// receiver, about an event, sits at the very sequence its position stays
/// on, the trigger it dead-lettered and did not move past (a stream its
/// failure setting parked, decision 14.163, among them). In the order the
/// store names the streams, each once. A letter it moved past holds
/// nothing, nor does a stream with no letter of its.
pub async fn held_at_failure<'a, S>(
    store: &S,
    component: &str,
    aggregates: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Cover>, StoreError>
where
    S: DeadLetterStore + PositionStore,
{
    held_by_letters(store, store, component, aggregates).await
}

/// [`held_at_failure`], the letters read through `letters` (a store's
/// [`EventStore::letter_reads`](crate::EventStore::letter_reads)) and the
/// positions through `positions`.
pub async fn held_by_letters<'a, P>(
    letters: &dyn DynLetterReads,
    positions: &P,
    component: &str,
    aggregates: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<Cover>, StoreError>
where
    P: PositionStore + ?Sized,
{
    let mut held = Vec::new();
    for aggregate in aggregates {
        for stream in letters.lettered_streams(aggregate).await? {
            let at = StreamRef::try_from(&stream)?;
            let key = PositionKey {
                handler: component,
                stream: at,
            };
            let position = positions.position(key).await?;
            if letter_holds(letters, component, at, position).await? {
                held.push(stream);
            }
        }
    }
    Ok(held)
}

/// Whether a letter `component` failed on as the receiver sits at
/// `position` of `stream`: the stream held there, by that letter
/// (decisions 14.161 and 14.163).
pub async fn letter_holds(
    letters: &dyn DynLetterReads,
    component: &str,
    stream: StreamRef<'_>,
    position: u64,
) -> Result<bool, StoreError> {
    let stays = DeadLetterKey {
        stream,
        at: DeadLetterAt::Sequence(position),
        component,
    };
    let letter = letters.letter_at(stays).await?;
    Ok(letter
        .is_some_and(|kept| kept.letter.counts_against() == Some(Against::Receiver(component))))
}

#[cfg(test)]
#[path = "readiness.test.rs"]
mod tests;
