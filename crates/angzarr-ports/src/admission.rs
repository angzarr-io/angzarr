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
use angzarr_proto::v1::{EventPage, Sequence};

use crate::error::StoreError;
use crate::store::{is_fork, parent_of, Append, Mark, StateWrite, Write};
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
pub fn lands<'a>(write: &Write<'a>, facts: &Facts) -> Result<Landing<'a>, Halt<'a>> {
    write.foreign_row()?;
    claims(write, facts)?;
    if let Some(events) = write.events {
        appends(events, facts)?;
    }
    editions(write, facts)?;
    Ok(Landing { write: *write })
}

impl<'a> Landing<'a> {
    /// The written stream's length once its events land; `None` when the
    /// write names none.
    pub fn next_sequence(&self) -> Option<u64> {
        (self.write.events).map(|events| events.expected + events.pages.len() as u64)
    }

    /// Judge the write's marks, its reactor's state and its letters: all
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
        if let Some(kept) = self.write.reactor_state {
            let actual = known(facts.state_version, Need::StateVersion(kept))?;
            if actual != kept.expected {
                let (stream, expected) = (kept.stream, kept.expected);
                return Err(
                    StoreError::reactor_state_moved(owner, stream, expected, actual).into(),
                );
            }
        }
        for letter in self.write.dead_letters {
            letter.key()?;
        }
        Ok(())
    }
}

/// `fact`, or the need of it.
fn known<'a, T>(fact: Option<T>, need: Need<'a>) -> Result<T, Halt<'a>> {
    fact.ok_or(Halt::Needs(need))
}

/// Each entry `write` claims is pending, one claimed before in it no longer.
fn claims<'a>(write: &Write<'a>, facts: &Facts) -> Result<(), Halt<'a>> {
    for (at, id) in write.claimed.iter().enumerate() {
        let pending = !write.claimed[..at].contains(id)
            && known(facts.pending.get(at).copied(), Need::Pending(*id))?;
        if !pending {
            return Err(Halt::Refused(StoreError::NotPending {
                owner: write.owner.into(),
                id: *id,
            }));
        }
    }
    Ok(())
}

/// `events` run on from where their stream is, as its edition reads it.
fn appends<'a>(events: Append<'a>, facts: &Facts) -> Result<(), Halt<'a>> {
    let Append {
        stream,
        expected,
        pages,
        ..
    } = events;
    let forks = pages.first().is_some_and(is_fork);
    let read = match stream.edition {
        None if pages.iter().any(is_fork) => return Err(StoreError::EditionNameRequired.into()),
        None => stream,
        Some(_) if pages.iter().skip(1).any(is_fork) => {
            return Err(StoreError::edition_already_forked(stream).into())
        }
        Some(_) => match (known(facts.forked, Need::Forked(stream))?, forks) {
            (true, true) => return Err(StoreError::edition_already_forked(stream).into()),
            (true, false) if !pages.is_empty() && known(facts.ended, Need::Ended(stream))? => {
                return Err(StoreError::edition_ended(stream).into())
            }
            (false, false) if !pages.is_empty() => {
                return Err(StoreError::edition_not_forked(stream).into())
            }
            (false, true) => parent(events, facts)?,
            _ => stream,
        },
    };
    let actual = known(facts.length, Need::Length(read))?;
    // A fork lands where it says, at or below its parent's head (14.36,
    // decision 14.107); any other append at its stream's head.
    if expected > actual || (expected < actual && !forks) {
        return Err(StoreError::conflict(stream, expected, actual).into());
    }
    Ok(runs_on(stream, expected, pages)?)
}

/// The stream a fork's first page forks from: main's, or a parent
/// edition's, which must hold the stream (decision 14.142).
fn parent<'a>(fork: Append<'a>, facts: &Facts) -> Result<StreamRef<'a>, Halt<'a>> {
    let parent = StreamRef {
        edition: fork.pages.first().and_then(parent_of),
        ..fork.stream
    };
    if parent.edition.is_some() && !known(facts.parent_forked, Need::ParentForked(parent))? {
        return Err(StoreError::edition_not_forked(parent).into());
    }
    Ok(parent)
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

/// Each edition a mark names exists, then the one the reactor's state
/// names: a row on a stream of it makes no edition, only a fork does. The
/// stream the write appends to says so itself, forked or being forked;
/// a fork beside it does not, since the edition is only then made.
fn editions<'a>(write: &Write<'a>, facts: &Facts) -> Result<(), Halt<'a>> {
    let holding = (write.events)
        .filter(|events| facts.forked == Some(true) || events.pages.first().is_some_and(is_fork))
        .map(|events| events.stream);
    let marked = write.marks.iter().map(|mark| mark.stream);
    let named = (marked.chain(write.reactor_state.map(|kept| kept.stream)))
        .filter(|stream| holding != Some(*stream))
        .filter_map(|stream| stream.edition.map(|name| (name, stream)));
    for (at, (name, stream)) in named.enumerate() {
        if !known(
            facts.editions.get(at).copied(),
            Need::Edition { name, stream },
        )? {
            return Err(Halt::Refused(StoreError::EditionNotFound {
                name: name.into(),
            }));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "admission.test.rs"]
mod tests;
