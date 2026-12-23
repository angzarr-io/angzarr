//! Whether a store admits a [`Write`]: the one rule every store judges by,
//! so a write wrong in two ways is refused alike by each. In this order:
//!
//! 1. its rows are its owner's ([`Write::foreign_row`]);
//! 2. each entry it claims is pending;
//! 3. its events run on from their stream's head (decisions 14.32, 14.36,
//!    14.107, 14.129, 14.142);
//! 4. the editions its marks name exist, then its reactor state's;
//! 5. each mark replaces the position it expects;
//! 6. its reactor's state replaces the version it expects;
//! 7. its letters are each about a stream.
//!
//! The rule reads nothing. It judges the [`Facts`] a store has fetched and,
//! where they do not decide, says which it needs next ([`Halt::Needs`]):
//! the store fetches that one and asks again, so it reads only what this
//! write turns on. Being asked again repeats the comparisons already made,
//! which costs less than a fact fetched for nothing.
//!
//! Two stages, because a store lands the first's rows before the second
//! moves a position: [`lands`] (1 to 4), then [`Landing::moves`] (5 to 7),
//! which only an admitted [`Landing`] has. A store may fetch a fact by
//! doing what it asks about (clearing the entry, moving the position), as
//! long as a refusal undoes it.

use angzarr_proto::uuid::Uuid;

use crate::error::StoreError;
use crate::store::{Mark, StateWrite, Write};
use crate::stream::StreamRef;

/// The fact the rule needs next, each with the [`Facts`] field its answer
/// goes in.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Need<'a> {
    /// Whether this outbox entry is pending as the write's owner's: next in
    /// [`Facts::pending`].
    Pending(Uuid),
    /// Whether this edition's stream holds a row of its own:
    /// [`Facts::forked`].
    Forked(StreamRef<'a>),
    /// Whether this forked stream has ended: [`Facts::ended`].
    Ended(StreamRef<'a>),
    /// Whether this stream, in the edition the write forks from, holds a
    /// row of its own: [`Facts::parent_forked`].
    ParentForked(StreamRef<'a>),
    /// This stream's head as read in its edition: [`Facts::length`].
    Length(StreamRef<'a>),
    /// Whether edition `name` exists: next in [`Facts::editions`]. A row of
    /// `stream`'s own in it says that it does.
    Edition {
        name: &'a str,
        stream: StreamRef<'a>,
    },
    /// Where the owner is on this mark's stream, the marks before it in the
    /// write made: next in [`Facts::positions`].
    Position(&'a Mark<'a>),
    /// The version of the owner's state on this one's stream, 0 while none
    /// is kept: [`Facts::state_version`].
    StateVersion(StateWrite<'a>),
}

/// What a store has fetched for one write, as the rule asked for it.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct Facts {
    pub pending: Vec<bool>,
    pub forked: Option<bool>,
    pub ended: Option<bool>,
    pub parent_forked: Option<bool>,
    pub length: Option<u64>,
    pub editions: Vec<bool>,
    pub positions: Vec<u64>,
    pub state_version: Option<u64>,
}

/// Why the rule stopped short of admitting a write.
#[derive(Clone, PartialEq, Debug)]
pub enum Halt<'a> {
    /// The facts do not decide it: this one is next.
    Needs(Need<'a>),
    /// It is refused.
    Refused(StoreError),
}

impl From<StoreError> for Halt<'_> {
    fn from(refused: StoreError) -> Self {
        Halt::Refused(refused)
    }
}

/// A write whose events, if it has any, may land.
#[derive(Clone, Copy, Debug)]
pub struct Landing<'a> {
    write: Write<'a>,
}

/// Judge `write`'s rows, claims, events and editions.
pub fn lands<'a>(_write: &Write<'a>, _facts: &Facts) -> Result<Landing<'a>, Halt<'a>> {
    todo!("one admission rule")
}

impl<'a> Landing<'a> {
    /// The written stream's length once its events land; `None` when the
    /// write names none.
    pub fn next_sequence(&self) -> Option<u64> {
        (self.write.events).map(|events| events.expected + events.pages.len() as u64)
    }

    /// Judge the write's marks, its reactor's state and its letters: all
    /// that is left to admit.
    pub fn moves(&self, _facts: &Facts) -> Result<(), Halt<'a>> {
        todo!("one admission rule")
    }
}

#[cfg(test)]
#[path = "admission.test.rs"]
mod tests;
