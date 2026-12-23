//! The application the host's tests run: a table and a player, each an
//! aggregate of one command and one event, the policy that sits a person
//! down at the player's when they are seated at the table's, and what reads
//! them.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::{CommandHandlerService, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::policy::{command, PolicyDispatch};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventPage, PolicyDescriptor,
    StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, EventStore, Registry, Sampled, StreamRef, Timestamp};
use angzarr_ports::memory::MemoryStore;

use crate::described::Named;
use crate::App;

pub(crate) const SEATED: &str = "test.table.v1.Seated";
pub(crate) const SAT_DOWN: &str = "test.player.v1.SatDown";

fn any(type_name: &str) -> Any {
    Any {
        type_url: format!("/{type_name}"),
        value: Default::default(),
    }
}

fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
}

pub(crate) fn cover(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root()),
        edition: None,
    }
}

pub(crate) fn sampled(n: u8) -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// Command `type_name` to `aggregate`'s stream, as a client sends it.
pub(crate) fn send(aggregate: &str, n: u8, type_name: &str) -> CommandBook {
    CommandBook {
        cover: Some(cover(aggregate)),
        page: Some(CommandPage {
            payload: Some(any(type_name)),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

/// An aggregate answering its one command with its one event.
struct OneEvent {
    name: &'static str,
    command: &'static str,
    event: &'static str,
}

impl CommandHandlerService for OneEvent {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(self.event)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("it takes no facts") })
    }
}

impl OneEvent {
    fn descriptor(&self, aggregate: &str) -> ComponentDescriptor {
        ComponentDescriptor {
            name: self.name.to_string(),
            rules_version: "1".to_string(),
            kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                aggregate: aggregate.to_string(),
                state: Some(StateDescriptor {
                    type_name: format!("test.{aggregate}.v1.State"),
                }),
                commands: vec![CommandDescriptor {
                    type_name: self.command.to_string(),
                    emits: vec![self.event.to_string()],
                    ..Default::default()
                }],
                ..AggregateDescriptor::default()
            })),
        }
    }
}

/// The table (Seat, Seated) and the player (SitDown, SatDown), inline.
pub(crate) fn registry() -> Registry {
    let mut registry = Registry::new();
    let table = OneEvent {
        name: "Table",
        command: "test.table.v1.Seat",
        event: SEATED,
    };
    let player = OneEvent {
        name: "Player",
        command: "test.player.v1.SitDown",
        event: SAT_DOWN,
    };
    let table_descriptor = table.descriptor("table");
    let player_descriptor = player.descriptor("player");
    registry
        .command_handler("table", table, table_descriptor)
        .unwrap();
    registry
        .command_handler("player", player, player_descriptor)
        .unwrap();
    registry
}

const POLICY: &str = "saga-table-player";

/// The policy from the table to the player: each Seated sits the player
/// down.
pub(crate) fn seating() -> PolicyDispatch {
    PolicyDispatch::new(POLICY)
        .sending(["test.player.v1.SitDown"])
        .on_event("table", SEATED, |_, page| {
            let root = page.cover.and_then(|c| c.root.clone());
            Ok(vec![command(root, any("test.player.v1.SitDown"))])
        })
}

pub(crate) fn seating_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: POLICY.to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec!["table".to_string()],
            sends: vec!["test.player.v1.SitDown".to_string()],
            per_call: 0,
        })),
    }
}

pub(crate) fn pages(store: &MemoryStore, stream: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(stream).unwrap();
    let read = futures_ready(store.read(stream, 0, None));
    read.unwrap().pages
}

/// `future`, which the in-memory store answers at once.
fn futures_ready<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = std::task::Waker::noop();
    match future
        .as_mut()
        .poll(&mut std::task::Context::from_waker(waker))
    {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the in-memory store answers at once"),
    }
}

/// Whether `handler`, once it has tried what it is behind on, is stopped
/// at a stream of it.
pub(crate) async fn held(app: &App<Arc<MemoryStore>>, handler: &str) -> bool {
    use angzarr_proto_transport_distributed::v1::{
        catch_up_request::Scope, CatchUpBehind, CatchUpOutcome,
    };
    let behind = Scope::Behind(CatchUpBehind { aggregate: None });
    let caught = app.catch_up(&(), handler, behind, &sampled(90)).await;
    let caught = caught.expect("the handler runs");
    (caught.iter()).any(|one| one.outcome() == CatchUpOutcome::Held)
}

/// A projector over the table and the player whose every book is its bug.
pub(crate) struct Broken;

/// [`Broken`]'s name.
pub(crate) const BROKEN: &str = "projector-seating-broken";

impl ProjectorService for Broken {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-seating-broken", [])) })
    }
}

impl Named for Broken {
    fn name(&self) -> &str {
        BROKEN
    }
}

/// The dead letters kept on `stream` in `store`.
pub(crate) fn letters(store: &MemoryStore, stream: &Cover) -> Vec<angzarr_embedded::DeadLetter> {
    let stream = StreamRef::try_from(stream).unwrap();
    let read = angzarr_embedded::DeadLetterStore::dead_letters(store, stream);
    futures_ready(read).unwrap()
}
