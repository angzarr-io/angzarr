//! The order aggregate as one whose state the coordinator itself builds from
//! the events: what a snapshot holds is then the coordinator's to read. Behind
//! [`Business`](crate::tests::business::Business), as behind a child process,
//! it is business logic's, and the coordinator hands it on unread.
//!
//! Its state is how many events it was built from, so a decision tells what it
//! was made on.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_router::aggregate::Emit;
use angzarr_embedded::angzarr_router::PageContext;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::{ComponentDescriptor, Sequence};
use angzarr_embedded::{
    markup, Aggregate, Any, Decoder, Message, NotSnapshotted, Payload, PayloadError, Registry,
    State, Upcaster,
};

use crate::tests::policy::locked;
use crate::tests::world::package;

/// The aggregate, keeping how many events each command was decided on.
#[derive(Clone, Default)]
pub(crate) struct BuiltHere(Arc<Mutex<Vec<u64>>>);

/// How many events it was built from.
#[derive(Clone, Default)]
struct Built(Sequence);

impl State for Built {
    type Anchor = Sequence;

    fn snapshot(&self) -> Option<Sequence> {
        Some(self.0)
    }

    fn restore(&mut self, anchor: Sequence) -> Result<(), Report> {
        self.0 = anchor;
        Ok(())
    }
}

/// Any event, whatever its type, whose content decodes as some message's.
#[derive(Clone)]
struct AnyEvent(Any);

impl Payload for AnyEvent {
    fn to_any(&self) -> Any {
        self.0.clone()
    }

    fn to_message(&self) -> Message {
        Message::new(self.0.type_url.clone(), self.0.clone())
    }

    fn from_any(any: &Any) -> Result<AnyEvent, PayloadError> {
        let content = Any {
            type_url: format!("/{}", BuiltHere::state_type()),
            value: any.value.clone(),
        };
        let read = Decoder::new().on::<Sequence>(|content| content);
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

struct Order;

impl Aggregate for Order {
    type State = Built;
    type Command = std::convert::Infallible;
    type Fact = std::convert::Infallible;
    type Event = AnyEvent;
    type Rejection = NotSnapshotted;
    const NAME: &'static str = "order";

    fn apply(state: &mut Built, _: &AnyEvent, _: &PageContext<'_>) {
        state.0.sequence += 1;
    }
}

impl BuiltHere {
    /// The state's type, by its full name.
    pub(crate) fn state_type() -> String {
        markup::state_descriptor::<Sequence>().type_name
    }

    /// How many events each command was decided on, in order.
    pub(crate) fn decided_on(&self) -> Vec<u64> {
        locked(&self.0).clone()
    }

    /// Itself registered in `registry` as `descriptor` declares it: an AddItem
    /// adds one item.
    pub(crate) fn register(&self, registry: &mut Registry, descriptor: ComponentDescriptor) {
        let decided = Arc::clone(&self.0);
        let named = |bare: &str| format!("{}{bare}", package("order"));
        let added = Any {
            type_url: format!("/{}", named("ItemAdded")),
            value: Default::default(),
        };
        let none = Upcaster::new("none", "order");
        registry
            .register::<Order>(descriptor, none, |table| {
                table.on_command(&named("AddItem"), move |_, state, _| {
                    locked(&decided).push(state.0.sequence);
                    Ok(Emit::of([added.clone()]))
                })
            })
            .expect("the order aggregate registers");
    }
}
