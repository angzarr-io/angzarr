//! The tally, written by hand on the untyped kernel traits: an
//! [`Aggregate`] over its wire types and its handler on angzarr-router's
//! table. Declared in `surface/v1/tally.proto`, it is registered by that
//! component name (`crate::register_all`), so what it declares (its rules
//! version, its command's `emits`) is its generated descriptor's, never
//! this Rust's.

use std::convert::Infallible;

use angzarr_embedded::{
    Aggregate, Any, Decoder, Message, PageContext, Payload, PayloadError, State, pack,
};
use angzarr_router::aggregate::{AggregateDispatch, Emit};
use prost::Name as _;

use crate::wire::{Count, Counted, TallyState};

/// A prost state is its own anchor, and takes snapshots of itself.
impl State for TallyState {
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(*self)
    }

    fn restore(&mut self, anchor: Self) -> Result<(), angzarr_embedded::coded_diagnostic::Report> {
        *self = anchor;
        Ok(())
    }
}

impl Payload for Count {
    fn to_any(&self) -> Any {
        pack(self)
    }

    /// The wire value itself, in memory, never encoded.
    fn to_message(&self) -> Message {
        Message::new(Count::type_url(), *self)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new().on::<Count>(|c| c).decode(any)
    }

    fn type_urls() -> Vec<String> {
        Decoder::new().on::<Count>(|c| c).type_urls()
    }
}

impl Payload for Counted {
    fn to_any(&self) -> Any {
        pack(self)
    }

    /// The wire value itself, in memory, never encoded.
    fn to_message(&self) -> Message {
        Message::new(Counted::type_url(), *self)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new().on::<Counted>(|c| c).decode(any)
    }

    fn type_urls() -> Vec<String> {
        Decoder::new().on::<Counted>(|c| c).type_urls()
    }
}

/// Counts every count.
pub struct Tally;

impl Aggregate for Tally {
    type State = TallyState;
    type Command = Count;
    type Fact = Infallible;
    type Event = Counted;
    type Rejection = Infallible;

    const NAME: &'static str = "tally";

    fn apply(state: &mut TallyState, _event: &Counted, _page: &PageContext<'_>) {
        state.count += 1;
    }
}

/// The tally's handler, angzarr-router's table: every count counts.
pub fn handlers(table: AggregateDispatch<TallyState>) -> AggregateDispatch<TallyState> {
    table.on_command(&Count::full_name(), |_, _, _| {
        Ok(Emit::of([Counted {}.to_any()]))
    })
}

#[cfg(test)]
#[path = "tally.test.rs"]
mod tests;
