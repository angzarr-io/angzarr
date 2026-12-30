//! Whether a store admits a [`Write`]: the one rule every store judges by,
//! so a write wrong in two ways is refused alike by each. In this order:
//!
//! 0. every stream it names has a name that every store can hold ([`named`]);
//! 1. its events run on from their stream's head;
//! 2. each mark replaces the position it expects;
//! 3. the event it failed on is where its owner stands, its marks made, or
//!    before that where the owner goes on from it, and no delete has deleted it.
//!
//! These are the owner's records and only refer to a stream, which another
//! store may hold: none is judged against the events here, but for the
//! tombstone of a delete.
//!
//! The rule reads nothing. It judges the [`Facts`] a store has fetched and,
//! where they do not decide, says which it needs next ([`Halt::Needs`]):
//! the store fetches that one and asks again, so it reads only what this
//! write turns on. Being asked again repeats the comparisons already made,
//! which costs less than a fact fetched for nothing.
//!
//! Two stages, because a store lands the first's rows before the second
//! moves a position: [`lands`] (0 and 1), then [`Landing::moves`] (2 and 3),
//! which only an admitted [`Landing`] has. A store may fetch a fact by
//! doing what it asks about (moving the position), as
//! long as a refusal undoes it.

use angzarr_proto::v1::{EventPage, Sequence};

use crate::error::StoreError;
use crate::store::{Append, FailedEvent, Mark, Write};
use crate::stream::StreamRef;
use crate::tombstone;

/// The fact the rule needs next, each with the [`Facts`] field its answer
/// goes in.
#[derive(Clone, Copy, Debug)]
pub enum Need<'a> {
    /// This stream's head: [`Facts::length`].
    Length(StreamRef<'a>),
    /// Where the owner is on this mark's stream, the marks before it in the
    /// write made: next in [`Facts::positions`].
    Position(&'a Mark<'a>),
    /// Where the owner is on this one's stream once the write's marks are
    /// made: [`Facts::standing`].
    Standing(FailedEvent<'a>),
    /// The sequence of this one's stream's latest tombstone, 0 for none:
    /// [`Facts::deleted`].
    Deleted(FailedEvent<'a>),
}

/// What a store has fetched for one write, as the rule asked for it.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct Facts {
    pub length: Option<u64>,
    pub positions: Vec<u64>,
    pub standing: Option<u64>,
    pub deleted: Option<u64>,
}

/// Why the rule stopped short of admitting a write.
#[derive(Clone, Debug)]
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

/// Whether every stream that `write` names, by its events, a mark or its failure,
/// has a name that every store can hold. A store whose database is given a name
/// before the write is judged, to lock it, asks this first.
pub fn named(write: &Write<'_>) -> Result<(), StoreError> {
    let written = write.events.map(|events| events.stream);
    let failed = write.failure.map(|failed| failed.stream);
    let marked = write.marks.iter().map(|mark| mark.stream);
    let mut streams = written.into_iter().chain(marked).chain(failed);
    streams.try_for_each(|stream| stream.nameable().map(drop))
}

/// Judge `write`'s events.
pub fn lands<'a>(write: &Write<'a>, facts: &Facts) -> Result<Landing<'a>, Halt<'a>> {
    named(write)?;
    if let Some(events) = write.events {
        appends(events, facts)?;
    }
    Ok(Landing { write: *write })
}

impl<'a> Landing<'a> {
    /// The written stream's length once its events land; `None` when the
    /// write names none.
    pub fn next_sequence(&self) -> Option<u64> {
        (self.write.events).map(|events| events.expected + events.pages.len() as u64)
    }

    /// Judge the write's marks and its failure: all
    /// that is left to admit.
    pub fn moves(&self, facts: &Facts) -> Result<(), Halt<'a>> {
        let owner = self.write.owner;
        for (at, mark) in self.write.marks.iter().enumerate() {
            let actual = known(facts.positions.get(at).copied(), Need::Position(mark))?;
            if actual != mark.expected {
                let (stream, expected) = (mark.stream, mark.expected);
                return Err(StoreError::position_moved(owner, stream, expected, actual).into());
            }
        }
        match self.write.failure {
            Some(failure) => stands(owner, failure, facts),
            None => Ok(()),
        }
    }
}

/// `owner` is at the event of `failure`, or past it where the failure is behind it,
/// and the event is there. A tombstone is deleted by no delete, so one it failed on is.
fn stands<'a>(owner: &str, failure: FailedEvent<'a>, facts: &Facts) -> Result<(), Halt<'a>> {
    let FailedEvent {
        stream,
        position,
        behind,
        ..
    } = failure;
    let moved = |actual| StoreError::position_moved(owner, stream, position, actual);
    let standing = known(facts.standing, Need::Standing(failure))?;
    let there = match behind {
        true => standing > position,
        false => standing == position,
    };
    if !there {
        return Err(moved(standing).into());
    }
    let deleted = match tombstone::is(failure.event) {
        true => 0,
        false => known(facts.deleted, Need::Deleted(failure))?,
    };
    match deleted > position {
        true => Err(moved(deleted).into()),
        false => Ok(()),
    }
}

/// `fact`, or the need of it.
fn known<'a, T>(fact: Option<T>, need: Need<'a>) -> Result<T, Halt<'a>> {
    fact.ok_or(Halt::Needs(need))
}

/// `events` run on from where their stream is.
fn appends<'a>(events: Append<'a>, facts: &Facts) -> Result<(), Halt<'a>> {
    let Append {
        stream,
        expected,
        pages,
        ..
    } = events;
    let actual = known(facts.length, Need::Length(stream))?;
    if expected != actual {
        return Err(StoreError::conflict(stream, expected, actual).into());
    }
    Ok(runs_on(stream, expected, pages)?)
}

/// Refuse pages whose sequences do not run on from `expected`.
fn runs_on(stream: StreamRef<'_>, expected: u64, pages: &[EventPage]) -> Result<(), StoreError> {
    for (due, page) in (expected..).zip(pages) {
        if page.sequence != Some(Sequence::at(due)) {
            return Err(StoreError::discontinuous(
                stream,
                due,
                page.plain_sequence(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "admission.test.rs"]
mod tests;
