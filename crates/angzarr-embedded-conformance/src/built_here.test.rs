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
pub(crate) struct BuiltHere {
    decided: Arc<Mutex<Vec<u64>>>,
    /// Its release does not declare OrderNoteAdded.
    without_notes: bool,
}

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

/// Any event, whatever its type, but for OrderNoteAdded where `NOTES` says that
/// its release does not know it, whose content decodes as some message's.
#[derive(Clone)]
struct AnyEvent<const NOTES: bool>(Any);

impl<const NOTES: bool> Payload for AnyEvent<NOTES> {
    fn to_any(&self) -> Any {
        self.0.clone()
    }

    fn to_message(&self) -> Message {
        Message::new(self.0.type_url.clone(), self.0.clone())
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

struct Order<const NOTES: bool>;

impl<const NOTES: bool> Aggregate for Order<NOTES> {
    type State = Built;
    type Command = std::convert::Infallible;
    type Fact = std::convert::Infallible;
    type Event = AnyEvent<NOTES>;
    type Rejection = NotSnapshotted;
    const NAME: &'static str = "order";

    fn apply(state: &mut Built, _: &AnyEvent<NOTES>, _: &PageContext<'_>) {
        state.0.sequence += 1;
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

    /// The state's type, by its full name.
    pub(crate) fn state_type() -> String {
        markup::state_descriptor::<Sequence>().type_name
    }

    /// How many events each command was decided on, in order.
    pub(crate) fn decided_on(&self) -> Vec<u64> {
        locked(&self.decided).clone()
    }

    /// Itself registered in `registry` as `descriptor` declares it: an AddItem
    /// adds one item.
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
        let added = Any {
            type_url: format!("/{}", named("ItemAdded")),
            value: Default::default(),
        };
        let none = Upcaster::new("none", "order");
        registry
            .register::<Order<NOTES>>(descriptor, none, |table| {
                table.on_command(&named("AddItem"), move |_, state, _| {
                    locked(&decided).push(state.0.sequence);
                    Ok(Emit::of([added.clone()]))
                })
            })
            .expect("the order aggregate registers");
    }
}
