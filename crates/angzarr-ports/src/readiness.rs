//! What a component's dead letters count against: its readiness
//! (decision 14.159; angzarr-project's `bus-interface.md` §2.3 and
//! `dead-letters.md` §8).
//!
//! Every event handler (a projector, a policy, a process manager) reports
//! the set of the conditions that hold for it, `ComponentReadiness`: BEHIND
//! (its catch-up pass unfinished, or a stream of its held), DEGRADED (a
//! letter it failed on as the receiver, unreplayed) and UNDELIVERED (a
//! letter for a command or fact it sent, unreplayed). An empty set is
//! caught up, and no condition hides another. An aggregate reports none.
//!
//! The counts are derived from the letters a [`DeadLetterStore`] keeps
//! ([`DeadLetterStore::letter_counts`]), never from a counter beside them
//! that could drift: a letter counts while it is kept. A store keeps no
//! record of a replay, so a letter stops counting when it is removed
//! ([`DeadLetterStore::remove_dead_letters`], a drain, or a purge of its
//! stream). Whose a letter is ([`CountsAgainst`]):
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
//! Where BEHIND and the held streams come from is the runtime's (the bus's
//! `CaughtUp`); [`LetterCount::readiness`] puts the parts together.
//!
//! [`DeadLetterStore`]: crate::DeadLetterStore
//! [`DeadLetterStore::letter_counts`]: crate::DeadLetterStore::letter_counts
//! [`DeadLetterStore::remove_dead_letters`]: crate::DeadLetterStore::remove_dead_letters

use std::collections::BTreeMap;

use angzarr_proto::v1::angzarr_dead_letter::Payload;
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

impl LetterCount {
    /// The readiness of `component`, of `kind`, with these letters,
    /// `behind` or not, holding `held`: the conditions that hold, each
    /// once, in [`ReadinessCondition`]'s order, the counts and the held
    /// streams whatever the conditions. A held stream is BEHIND. An
    /// aggregate's (or a kind no runtime reports on: `UNSPECIFIED`) is
    /// empty, its counts zero, whatever it was given.
    pub fn readiness(
        self,
        component: &str,
        kind: ComponentKind,
        behind: bool,
        held: Vec<Cover>,
    ) -> ComponentReadiness {
        let handler = matches!(
            kind,
            ComponentKind::Projector | ComponentKind::Policy | ComponentKind::ProcessManager
        );
        let (count, behind, held) = match handler {
            true => (self, behind || !held.is_empty(), held),
            false => (LetterCount::default(), false, Vec::new()),
        };
        let conditions = [
            (behind, ReadinessCondition::Behind),
            (count.unreplayed_letters > 0, ReadinessCondition::Degraded),
            (
                count.undelivered_outputs > 0,
                ReadinessCondition::Undelivered,
            ),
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

    /// `component`'s letters: none for a component no letter counts
    /// against.
    pub fn of(&self, component: &str) -> LetterCount {
        self.0.get(component).copied().unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "readiness.test.rs"]
mod tests;
