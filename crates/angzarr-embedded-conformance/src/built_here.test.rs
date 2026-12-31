//! The order aggregate as one whose state the coordinator itself builds from
//! the events: what a snapshot holds is then the coordinator's to read. Behind
//! [`Business`](crate::tests::business::Business), as behind a child process,
//! it is business logic's, and the coordinator hands it on unread.
//!
//! Its state is how many events it was built from, the items the order has and
//! where it goes, so a decision tells what it was made on. The content of its
//! events is a text: an item, or a place. It passes OrderNoteAdded over.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::aggregate::{AggregateDispatch, Emit, FactEmit};
use angzarr_embedded::angzarr_router::rebuild::{FoldFailure, Rebuilder};
use angzarr_embedded::angzarr_router::{page_event, PageContext};
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::{ComponentDescriptor, EventPage};
use angzarr_embedded::{
    markup, Aggregate, Any, Decoder, NotSnapshotted, Payload, PayloadError, Registry, State,
    Upcaster,
};
use prost::{Message as _, Name as _};

use crate::tests::policy::locked;
use crate::tests::world::package;

/// A decision of the aggregate: the message it was given, and the state.
#[derive(Clone, Debug)]
pub(crate) struct Decided {
    pub(crate) message: Any,
    pub(crate) state: OrderState,
}

/// The aggregate, keeping what each of its decisions was made on.
#[derive(Clone, Default)]
pub(crate) struct BuiltHere {
    decided: Arc<Mutex<Vec<Decided>>>,
    /// Its release does not declare OrderNoteAdded.
    without_notes: bool,
    /// How many events it records for each message beside the one.
    more: usize,
    /// It fails to apply an event of this type, by its bare name.
    fails_to_apply: Option<&'static str>,
    /// It crashes as it applies a [`DISCOUNT`].
    crashes: bool,
    /// What it records for a message of a type, by their bare names, where that
    /// is not what it records by itself.
    records: Vec<(String, Vec<String>)>,
}

/// The event that a scenario's order cannot apply.
pub(crate) const DISCOUNT: &str = "DiscountApplied";

/// The command that adds a note, and the event that it records.
pub(crate) const ADD_NOTE: &str = "AddNote";
pub(crate) const NOTE_ADDED: &str = "OrderNoteAdded";

/// Its state.
#[derive(Clone, PartialEq, ::prost::Message)]
pub(crate) struct OrderState {
    #[prost(uint64, tag = "1")]
    pub(crate) events: u64,
    #[prost(string, repeated, tag = "2")]
    pub(crate) items: Vec<String>,
    /// Empty while no address was given.
    #[prost(string, tag = "3")]
    pub(crate) goes_to: String,
}

impl OrderState {
    /// The state after an event of the type `event` that says `text`.
    fn after(&mut self, event: &str, text: &str) {
        match event {
            "OrderNoteAdded" => return,
            "ItemAdded" if !text.is_empty() => self.items.push(text.to_string()),
            "ItemRemoved" => self.items.retain(|item| item != text),
            "ShippingAddressChanged" => self.goes_to = text.to_string(),
            _ => {}
        }
        self.events += 1;
    }
}

/// The content of an event that says `text`.
pub(crate) fn saying(text: &str) -> Vec<u8> {
    text.to_string().encode_to_vec()
}

impl ::prost::Name for OrderState {
    const NAME: &'static str = "OrderState";
    const PACKAGE: &'static str = "orders.v1";
}

impl State for OrderState {
    type Anchor = OrderState;

    fn snapshot(&self) -> Option<OrderState> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: OrderState) -> Result<(), Report> {
        *self = anchor;
        Ok(())
    }
}

/// Any event, whatever its type, but for OrderNoteAdded where `NOTES` says that
/// its release does not know it, whose content decodes as a text, and that text.
#[derive(Clone)]
struct AnyEvent<const NOTES: bool>(Any, String);

impl<const NOTES: bool> Payload for AnyEvent<NOTES> {
    fn into_any(self) -> Any {
        self.0
    }

    fn from_any(any: &Any) -> Result<AnyEvent<NOTES>, PayloadError> {
        if !NOTES && any.type_url.ends_with(".OrderNoteAdded") {
            let type_url = any.type_url.clone();
            return Err(PayloadError::UnknownType { type_url });
        }
        let content = Any {
            type_url: String::type_url(),
            value: any.value.clone(),
        };
        let read = Decoder::new().on::<String>(|text| text);
        let type_url = any.type_url.clone();
        let text = read.decode(&content).map_err(|error| match error {
            PayloadError::Decode { error, .. } => PayloadError::Decode { type_url, error },
            other => other,
        })?;
        Ok(AnyEvent(any.clone(), text))
    }

    fn type_urls() -> Vec<String> {
        Vec::new()
    }
}

/// The aggregate, which crashes as it applies a [`DISCOUNT`] where `CRASHES` says so.
struct Order<const NOTES: bool, const CRASHES: bool>;

impl<const NOTES: bool, const CRASHES: bool> Aggregate for Order<NOTES, CRASHES> {
    type State = OrderState;
    type Command = std::convert::Infallible;
    type Fact = std::convert::Infallible;
    type Event = AnyEvent<NOTES>;
    type Rejection = NotSnapshotted;
    const NAME: &'static str = "order";

    fn apply(state: &mut OrderState, event: &AnyEvent<NOTES>, _: &PageContext<'_>) {
        let AnyEvent(any, text) = event;
        let name = bare(any);
        assert!(!CRASHES || name != DISCOUNT, "no discount can be applied");
        state.after(name, text);
    }
}

impl BuiltHere {
    /// It, of a release that does not declare OrderNoteAdded.
    pub(crate) fn without_notes() -> BuiltHere {
        BuiltHere {
            without_notes: true,
            ..BuiltHere::default()
        }
    }

    /// It, recording two events for each message.
    pub(crate) fn recording_two() -> BuiltHere {
        BuiltHere {
            more: 1,
            ..BuiltHere::default()
        }
    }

    /// It, failing to apply an `event`: a table over the state that it
    /// builds itself, as angzarr's client generates one, since what is built of
    /// typed events has no failure to answer.
    pub(crate) fn failing_to_apply(event: &'static str) -> BuiltHere {
        BuiltHere {
            fails_to_apply: Some(event),
            ..BuiltHere::default()
        }
    }

    /// It, crashing as it applies a [`DISCOUNT`].
    pub(crate) fn crashing() -> BuiltHere {
        BuiltHere {
            crashes: true,
            ..BuiltHere::default()
        }
    }

    /// It, recording `events` for each `message`.
    pub(crate) fn recording(mut self, message: &str, events: &[&str]) -> BuiltHere {
        let events = events.iter().map(|event| event.to_string()).collect();
        self.records.push((message.to_string(), events));
        self
    }

    /// The state's type, by its full name.
    pub(crate) fn state_type() -> String {
        markup::state_descriptor::<OrderState>().type_name
    }

    /// How many events each command was decided on, in order.
    pub(crate) fn decided_on(&self) -> Vec<u64> {
        (locked(&self.decided).iter())
            .map(|decided| decided.state.events)
            .collect()
    }

    /// What each command and fact was decided on, in order.
    pub(crate) fn decided(&self) -> Vec<Decided> {
        locked(&self.decided).clone()
    }

    /// Itself registered in `registry` as `descriptor` declares it: an AddItem
    /// adds an item, and so does a RecordItemDelivery.
    pub(crate) fn register(&self, registry: &mut Registry, descriptor: ComponentDescriptor) {
        if let Some(event) = self.fails_to_apply {
            let state = Rebuilder::<OrderState>::of_message()
                .with_fold(move |state, pages, _| applies_but(event, state, pages));
            let table = AggregateDispatch::new("order", "order", state)
                .with_program_version(&descriptor.program_version);
            let table = self.decides(table);
            let registered = registry.described_handler("order", table, descriptor);
            registered.expect("the order aggregate registers");
            return;
        }
        match (self.without_notes, self.crashes) {
            (true, _) => self.registers::<false, false>(registry, descriptor),
            (false, false) => self.registers::<true, false>(registry, descriptor),
            (false, true) => self.registers::<true, true>(registry, descriptor),
        }
    }

    fn registers<const NOTES: bool, const CRASHES: bool>(
        &self,
        registry: &mut Registry,
        descriptor: ComponentDescriptor,
    ) {
        let none = Upcaster::new("none", "order");
        registry
            .register::<Order<NOTES, CRASHES>>(descriptor, none, |table| self.decides(table))
            .expect("the order aggregate registers");
    }

    /// `table` with what the aggregate answers its messages.
    fn decides(&self, table: AggregateDispatch<OrderState>) -> AggregateDispatch<OrderState> {
        let named = |bare: &str| format!("{}{bare}", package("order"));
        let answers = |message: &str, bare: &str| {
            let recorded = self.records.iter().find(|(of, _)| of == message);
            let recorded = recorded.map(|(_, events)| events.clone());
            let events: Vec<Any> = (recorded.unwrap_or_else(|| vec![bare.into(); 1 + self.more]))
                .iter()
                .map(|event| Any {
                    type_url: format!("/{}", named(event)),
                    value: Default::default(),
                })
                .collect();
            let decided = Arc::clone(&self.decided);
            move |message: &Any, state: &OrderState| {
                locked(&decided).push(Decided {
                    message: message.clone(),
                    state: state.clone(),
                });
                events.clone()
            }
        };
        let created = answers("CreateOrder", "OrderCreated");
        let added = answers("AddItem", "ItemAdded");
        let delivered = answers("RecordItemDelivery", "ItemDelivery");
        let noted = answers(ADD_NOTE, NOTE_ADDED);
        table
            .on_command(&named("CreateOrder"), move |command, state, _| {
                Ok(Emit::of(created(command, state)))
            })
            .on_command(&named("AddItem"), move |command, state, _| {
                Ok(Emit::of(added(command, state)))
            })
            .on_command(&named(ADD_NOTE), move |command, state, _| {
                Ok(Emit::of(noted(command, state)))
            })
            .on_fact(&named("RecordItemDelivery"), move |fact, state, _| {
                Ok(FactEmit::of(delivered(fact, state)))
            })
    }
}

/// The bare name of `event`'s type.
fn bare(event: &Any) -> &str {
    event.type_url.rsplit('.').next().unwrap_or_default()
}

/// `state` after the events of `pages`, of which the first of the type `failing`
/// fails.
fn applies_but(
    failing: &str,
    state: &mut OrderState,
    pages: &[EventPage],
) -> Result<(), FoldFailure> {
    for (index, event) in pages.iter().map(page_event).enumerate() {
        let Some(event) = event else { continue };
        if bare(event) == failing {
            return Err(FoldFailure {
                page_index: Some(index),
                cause: None,
            });
        }
        let text = String::decode(&event.value[..]).expect("a text");
        state.after(bare(event), &text);
    }
    Ok(())
}
