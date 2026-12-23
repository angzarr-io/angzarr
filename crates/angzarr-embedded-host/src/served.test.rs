//! A coordinator served over gRPC, as a remote writer reaches one: an
//! application whose one aggregate, `table`, is a hand-written aggregate,
//! served by angzarr-embedded-serve (its `ServedApp` behind core's server
//! and a bearer gate), as an embedded application is served.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_coordinator::{
    Allowlist, Arrival as GateArrival, BodyKind, Credential, Exposure, Gate, Principal, Reach,
    Unauthenticated,
};
use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    component_descriptor, AggregateDescriptor, CommandDescriptor, ComponentDescriptor, Cover,
    EventPage, FactDescriptor, StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, Registry, Sampled, Timestamp};
/// The App as angzarr-embedded-serve links it: this crate built as a
/// library, not the copy under test, whose `App` is another type.
use angzarr_embedded_serve::angzarr_embedded_host as served_host;
use angzarr_ports::memory::MemoryStore;
use tonic::transport::{Channel, Endpoint};

/// The one aggregate served.
pub const AGGREGATE: &str = "table";
/// The command that seats a guest: one `Seated` event.
pub const SEAT: &str = "test.table.v1.Seat";
pub const SEATED: &str = "test.table.v1.Seated";
/// The command the table always refuses, with a typed `TableFull`.
pub const OVERFILL: &str = "test.table.v1.Overfill";
pub const TABLE_FULL: &str = "test.table.v1.TableFull";
/// The fact that a guest arrived: one `Arrived` event.
pub const ARRIVE: &str = "test.table.v1.Arrive";
pub const ARRIVED: &str = "test.table.v1.Arrived";

/// The token the gate identifies: a framework principal, allowed every
/// body, owning every stream.
pub const TOKEN: &str = "runner-secret";

/// `type_url`, empty.
pub fn any(type_url: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{type_url}"),
        value: Default::default(),
    }
}

/// The typed refusal the table answers `Overfill` with.
pub fn table_full() -> Any {
    Any {
        type_url: format!("type.googleapis.com/{TABLE_FULL}"),
        value: vec![6].into(),
    }
}

/// The table, hand-written as the generated `CommandHandlerService`.
struct Table;

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        req: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let payload = (req.command.as_ref())
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.as_ref());
            let input = payload
                .map(|any| angzarr_embedded::angzarr_router::type_name_from_url(&any.type_url));
            let answer = match input {
                Some(SEAT) => cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(SEATED)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                }),
                _ => cpb::handle_response::Answer::Refused(table_full()),
            };
            Ok(cpb::HandleResponse {
                answer: Some(answer),
                rules_version: "table-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                accepted: Some(cpb::Accepted {
                    events: vec![any(ARRIVED)],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                }),
                rules_version: "table-1".to_string(),
            })
        })
    }
}

fn table_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Table".to_string(),
        rules_version: "table-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: AGGREGATE.to_string(),
            state: Some(StateDescriptor {
                type_name: "test.table.v1.State".to_string(),
            }),
            commands: vec![
                CommandDescriptor {
                    type_name: OVERFILL.to_string(),
                    refuses: vec![TABLE_FULL.to_string()],
                    ..CommandDescriptor::default()
                },
                CommandDescriptor {
                    type_name: SEAT.to_string(),
                    emits: vec![SEATED.to_string()],
                    ..CommandDescriptor::default()
                },
            ],
            facts: vec![FactDescriptor {
                type_name: ARRIVE.to_string(),
                emits: vec![ARRIVED.to_string()],
                ..FactDescriptor::default()
            }],
            events: Vec::new(),
        })),
    }
}

/// The application served: the table on a memory store.
pub type TableApp = served_host::App<std::sync::Arc<MemoryStore>>;

/// The moment and a fresh command id for request `n` (from 1).
fn sampled(n: u64) -> Sampled {
    let mut id = [0x70; 16];
    id[8..].copy_from_slice(&n.to_be_bytes());
    Sampled {
        now: Timestamp {
            seconds: n as i64,
            nanos: 0,
        },
        command_id: Uuid::from_bytes(id),
    }
}

/// A gate of one bearer token: [`TOKEN`] is a principal that may send the
/// table's commands and fact, owning every stream; anything else is
/// unauthenticated.
struct Runner;

impl Gate for Runner {
    type Identity = &'static str;

    fn identify<'a>(
        &'a self,
        _arrival: GateArrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<&'static str>, Unauthenticated>> {
        let known = credential.is_some_and(|c| c.secret_matches(TOKEN.as_bytes()));
        let sends = Allowlist::none()
            .send(BodyKind::Command, any(SEAT).type_url)
            .send(BodyKind::Command, any(OVERFILL).type_url)
            .send(BodyKind::Fact, any(ARRIVE).type_url);
        Box::pin(async move {
            match known {
                true => Ok(Principal::new("runner", sends)),
                false => Err(Unauthenticated),
            }
        })
    }

    fn owns(&self, _identity: &&'static str, _cover: &Cover) -> bool {
        true
    }
}

/// The served coordinator: its App (the store the events land in) and
/// where to connect. Dropping it stops the server.
pub struct Coordinated {
    pub app: Arc<TableApp>,
    pub addr: SocketAddr,
    _running: Running,
}

impl Coordinated {
    /// A channel to the server.
    pub async fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .expect("an address")
            .connect()
            .await
            .expect("connects")
    }

    /// The events the coordinator's store holds for `cover`.
    pub async fn events(&self, cover: &Cover) -> Vec<EventPage> {
        self.app.events(cover).await.expect("reads")
    }
}

/// The table as a local aggregate: the registry a daemon handles its
/// commands with.
pub fn table_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler(AGGREGATE, Table, table_descriptor())
        .expect("registers");
    registry
}

/// The table, served on a loopback TCP port behind the bearer gate, as
/// angzarr-embedded-serve serves an embedded application.
pub async fn serve() -> Coordinated {
    use served_host::App;
    let store = MemoryStore::new();
    let app = App::builder(Arc::new(store.clone()), table_registry())
        .spawn_on(crate::counted::current())
        .exposed(Exposure::new([(AGGREGATE, Reach::Loopback)]))
        .start()
        .await
        .expect("the app starts");
    let app = Arc::new(app);
    let minted = AtomicU64::new(0);
    let commands = angzarr_embedded_serve::ServedApp::new(Arc::clone(&app), move || {
        sampled(minted.fetch_add(1, Ordering::SeqCst) + 1)
    });
    let reads = angzarr_embedded_serve::reads(store, app.exposure().clone(), &app);
    let edge = angzarr_embedded_serve::edge(
        commands,
        reads,
        Runner,
        crate::counted::current(),
        Arc::new(crate::TokioTime::new()),
    );
    let listener = Listener::tcp("127.0.0.1:0".parse().unwrap());
    let running = angzarr_embedded_serve::serve(
        Server::builder(crate::counted::current(), Arc::new(crate::TokioTime::new()))
            .listen(listener),
        edge,
    )
    .bind()
    .await
    .expect("binds");
    let addr = match running.bound().endpoints() {
        [BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one tcp listener, not {other:?}"),
    };
    Coordinated {
        app,
        addr,
        _running: running,
    }
}

/// A channel to a loopback port nobody listens on: connected lazily, so
/// the failure is the call's.
pub fn nowhere() -> Channel {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
    let addr = listener.local_addr().expect("an address");
    drop(listener);
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("an address")
        .connect_lazy()
}

/// Stream `n` of the table.
pub fn cover(n: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}
