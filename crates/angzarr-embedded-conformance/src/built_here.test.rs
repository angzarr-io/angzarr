//! The order aggregate as one whose state the coordinator itself builds from
//! the events: what a snapshot holds is then the coordinator's to read. Behind
//! [`Business`](crate::tests::business::Business), as behind a child process,
//! it is business logic's, and the coordinator hands it on unread.
//!
//! Its state is how many events it was built from, so a decision tells what it
//! was made on.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::aggregate::{Emit, FactEmit};
use angzarr_embedded::angzarr_router::PageContext;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::ComponentDescriptor;
use angzarr_embedded::{
    markup, Aggregate, Any, Decoder, NotSnapshotted, Payload, PayloadError, Registry, State,
    Upcaster,
};

use crate::tests::policy::locked;
use crate::tests::world::package;

/// The aggregate, keeping how many events each command was decided on.
#[derive(Clone, Default)]
pub(crate) struct BuiltHere {
    decided: Arc<Mutex<Vec<u64>>>,
    /// Its release does not declare OrderNoteAdded.
    without_notes: bool,
    /// How many events it records for each message beside the one.
    more: usize,
}

/// Its state: how many events it was built from.
#[derive(Clone, PartialEq, ::prost::Message)]
pub(crate) struct OrderState {
    #[prost(uint64, tag = "1")]
    pub(crate) events: u64,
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
/// its release does not know it, whose content decodes as some message's.
#[derive(Clone)]
struct AnyEvent<const NOTES: bool>(Any);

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
            type_url: format!("/{}", BuiltHere::state_type()),
            value: any.value.clone(),
        };
        let read = Decoder::new().on::<OrderState>(|content| content);
        let type_url = any.type_url.clone();
        read.decode(&content).map_err(|error| match error {
            PayloadError::Decode { error, .. } => PayloadError::Decode { type_url, error },
            other => other,
        })?;
        Ok(AnyEvent(any.clone()))
    }

    fn type_urls() -> Vec<String> {
        Vec::new()
    }
}

struct Order<const NOTES: bool>;

impl<const NOTES: bool> Aggregate for Order<NOTES> {
    type State = OrderState;
    type Command = std::convert::Infallible;
    type Fact = std::convert::Infallible;
    type Event = AnyEvent<NOTES>;
    type Rejection = NotSnapshotted;
    const NAME: &'static str = "order";

    fn apply(state: &mut OrderState, _: &AnyEvent<NOTES>, _: &PageContext<'_>) {
        state.events += 1;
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

    /// The state's type, by its full name.
    pub(crate) fn state_type() -> String {
        markup::state_descriptor::<OrderState>().type_name
    }

    /// How many events each command was decided on, in order.
    pub(crate) fn decided_on(&self) -> Vec<u64> {
        locked(&self.decided).clone()
    }

    /// Itself registered in `registry` as `descriptor` declares it: an AddItem
    /// adds an item, and so does a RecordItemDelivery.
    pub(crate) fn register(&self, registry: &mut Registry, descriptor: ComponentDescriptor) {
        match self.without_notes {
            true => self.registers::<false>(registry, descriptor),
            false => self.registers::<true>(registry, descriptor),
        }
    }

    fn registers<const NOTES: bool>(
        &self,
        registry: &mut Registry,
        descriptor: ComponentDescriptor,
    ) {
        let decided = Arc::clone(&self.decided);
        let named = |bare: &str| format!("{}{bare}", package("order"));
        let events = |bare: &str| {
            let event = Any {
                type_url: format!("/{}", named(bare)),
                value: Default::default(),
            };
            vec![event; 1 + self.more]
        };
        let (added, delivered) = (events("ItemAdded"), events("ItemDelivery"));
        let none = Upcaster::new("none", "order");
        registry
            .register::<Order<NOTES>>(descriptor, none, |table| {
                table
                    .on_command(&named("AddItem"), move |_, state, _| {
                        locked(&decided).push(state.events);
                        Ok(Emit::of(added.clone()))
                    })
                    .on_fact(&named("RecordItemDelivery"), move |_, _, _| {
                        Ok(FactEmit::of(delivered.clone()))
                    })
            })
            .expect("the order aggregate registers");
    }
}
