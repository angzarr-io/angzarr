//! The wire `Sequence` (`types.proto`, `sequence` region): an event's
//! position in its stream, `(sequence, sub)`, with `sub_count` on part
//! `(n, 0)` of an upcast split only (docs/design/upcasting.md §7).

use crate::v1;

impl v1::Sequence {
    /// The unsplit event at `sequence`: part 0, no count.
    pub fn at(sequence: u64) -> Self {
        Self {
            sequence,
            sub: 0,
            sub_count: None,
        }
    }
}

impl v1::EventPage {
    /// The plain sequence of the stored event this page is, or is a part
    /// of: what a store keys it by and a position counts. 0 when unset.
    pub fn plain_sequence(&self) -> u64 {
        self.sequence.as_ref().map_or(0, |at| at.sequence)
    }
}

impl v1::EventBook {
    /// The stream's head: the plain sequence its next event will take
    /// (`next_sequence`), 0 when unset. Heads and expected sequences count
    /// plain sequences.
    pub fn head(&self) -> u64 {
        self.next_sequence.as_ref().map_or(0, |at| at.sequence)
    }
}

impl v1::Snapshot {
    /// The plain sequence of the last event folded into the state, 0 when
    /// unset.
    pub fn plain_sequence(&self) -> u64 {
        self.sequence.as_ref().map_or(0, |at| at.sequence)
    }
}

#[cfg(test)]
#[path = "sequence.test.rs"]
mod tests;
