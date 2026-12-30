//! The wire `Sequence` (`types.proto`, `sequence` region): an event's
//! position in its stream; and what a page takes of memory.

use crate::v1;

impl v1::Sequence {
    /// The event at `sequence`.
    pub fn at(sequence: u64) -> Self {
        Self { sequence }
    }
}

impl v1::EventPage {
    /// The plain sequence of the stored event this page is: what a
    /// store keys it by and a position counts. 0 when unset.
    pub fn plain_sequence(&self) -> u64 {
        self.sequence.as_ref().map_or(0, |at| at.sequence)
    }

    /// It without its content, its sequence and the name of its content's format alone: how a
    /// stored event is told of where it cannot travel whole. Who is told reads it from its
    /// source.
    #[must_use]
    pub fn announced(&self) -> Self {
        Self {
            sequence: self.sequence,
            serialization: self.serialization.clone(),
            ..Self::default()
        }
    }

    /// About how many bytes of memory it takes, its event counted by its
    /// bytes: what a limit on the events held in memory counts. None takes
    /// nothing.
    pub fn size(&self) -> usize {
        let event = match &self.body {
            Some(v1::event_page::Body::Event(any)) => any.type_url.len() + any.value.len(),
            _ => 0,
        };
        let meta = self.meta.as_ref().map_or(0, prost::Message::encoded_len);
        std::mem::size_of::<Self>() + meta + event
    }
}

impl v1::EventBook {
    /// One past the plain sequence of its last event, where its stream goes on: 0 of a
    /// book of none, which says nothing of its stream.
    pub fn head(&self) -> u64 {
        let last = self.pages.last();
        last.map_or(0, |page| page.plain_sequence().saturating_add(1))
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
