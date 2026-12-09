//! A coordinator served over gRPC, as a remote writer reaches one: core's
//! server (angzarr-coordinator-grpc), its edge behind a bearer gate, in
//! front of an [`App`] whose one domain, `table`, is a hand-written
//! aggregate. Its command half is the App's exposure seam ([`App::serve`]),
//! the path a host's listener takes, a kernel failure answered as its
//! router error's key, args, status and typed refusal. The kernel takes no
//! reaction from outside, so `Deliver` reaches an endpoint that records
//! the reaction and answers it APPLIED: what is tested through it is the
//! transport, not a kernel's handling of a reaction.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_coordinator::angzarr_coordinator_base::{Answered, Code, Coded};
use angzarr_coordinator::{
    Allowlist, Arrival as GateArrival, BodyKind, Caller, Commands, Coordinator, Credential, Gate,
    Principal, Reach, Served as ServedDomains, Unauthenticated,
};
use angzarr_coordinator_grpc::{BoundEndpoint, Edge, Listener, Running, ServedReads, Server};
use angzarr_embedded::angzarr_router::error::{BusinessStatus, CodedError};
use angzarr_embedded::angzarr_router::hpb;
use angzarr_embedded::angzarr_router::router::CommandHandler;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, CommandBook, ComponentDescriptor,
    Cover, DeliveryOutcome, EventBook, EventPage, ReactionDelivery, StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, Failure, Registry, Rejected, Sampled, Timestamp};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::BoxFuture;
use angzarr_reads::Reads;
use tonic::transport::{Channel, Endpoint};

use crate::{App, Arrival, Expose, OneStore};

/// The one domain served.
pub const DOMAIN: &str = "table";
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
        value: Vec::new(),
    }
}

/// The typed refusal the table answers `Overfill` with.
pub fn table_full() -> Any {
    Any {
        type_url: format!("type.googleapis.com/{TABLE_FULL}"),
        value: vec![6],
    }
}

/// The table, hand-written as the router's `CommandHandler`.
struct Table;

impl CommandHandler for Table {
    fn name(&self) -> &str {
        "Table"
    }

    fn command_types(&self) -> Vec<String> {
        vec![SEAT.to_string(), OVERFILL.to_string(), ARRIVE.to_string()]
    }

    async fn dispatch(&self, req: &hpb::HandleRequest) -> Result<hpb::HandleResponse, CodedError> {
        let page = req.input.as_ref().and_then(|book| book.page.as_ref());
        let payload = page.and_then(|page| match page.body.as_ref() {
            Some(command_page::Body::Command(command)) => command.payload.as_ref(),
            Some(command_page::Body::Fact(fact)) => fact.payload.as_ref(),
            None => None,
        });
        let input =
            payload.map(|any| angzarr_embedded::angzarr_router::type_name_from_url(&any.type_url));
        let event = match input {
            Some(SEAT) => SEATED,
            Some(ARRIVE) => ARRIVED,
            _ => {
                return Err(CodedError::refused(
                    BusinessStatus::FailedPrecondition,
                    table_full(),
                ))
            }
        };
        Ok(hpb::HandleResponse {
            events: vec![any(event)],
            state: None,
            rules_version: "table-1".to_string(),
        })
    }
}

fn table_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Table".to_string(),
        rules_version: "table-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            domain: DOMAIN.to_string(),
            state: Some(StateDescriptor {
                type_name: "test.table.v1.State".to_string(),
            }),
        })),
    }
}

/// The application served: the table on a memory store.
pub type TableApp = App<OneStore<MemoryStore>>;

/// The App as the coordinator's command half, as a host's listener puts
/// it in front of the edge.
struct Served {
    app: Arc<TableApp>,
    delivered: Arc<Mutex<Vec<ReactionDelivery>>>,
    minted: AtomicU64,
}

impl Served {
    /// The moment and a fresh command id for one request.
    fn sampled(&self) -> Sampled {
        let n = self.minted.fetch_add(1, Ordering::SeqCst) + 1;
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
}

impl ServedDomains for Served {
    fn reach(&self, domain: &str) -> Reach {
        match domain == DOMAIN {
            true => Reach::Loopback,
            false => Reach::None,
        }
    }
}

/// The kernel's failure as the coordinator answers it: the router's error
/// (a refusal's, or a kernel failure's spec key) as its key, args, status
/// and typed refusal; anything else INTERNAL under the fixture's own key.
fn coded_of(failure: &Failure<Rejected>) -> Coded {
    let router = match failure {
        Failure::Rejected(rejected) => Some(rejected.as_coded()),
        Failure::Kernel(kernel) => kernel.as_coded(),
        _ => None,
    };
    let Some(router) = router else {
        return Coded::new(
            Code::Internal,
            "served-kernel-failure",
            [("cause".to_string(), failure.to_string())],
        );
    };
    let coded = Coded::new(
        Code::from_number(router.grpc as i32).unwrap_or(Code::Internal),
        router.code,
        router.extras,
    );
    match router.refusal {
        Some(refusal) => coded.with_refusal(*refusal),
        None => coded,
    }
}

impl Commands for Served {
    type Failure = Coded;

    fn unknown_domain(&self, domain: &str) -> Coded {
        Coded::new(
            Code::NotFound,
            "served-unknown-domain",
            [("domain".to_string(), domain.to_string())],
        )
    }

    fn handle<'a>(
        &'a self,
        book: CommandBook,
        _caller: Caller,
    ) -> BoxFuture<'a, Result<Answered, Coded>> {
        Box::pin(async move {
            let sampled = self.sampled();
            let answered = self
                .app
                .serve(book, Arrival::Loopback, &sampled)
                .await
                .map_err(|unserved| coded_of(unserved.answer()))?;
            Ok(Answered {
                events: answered.events,
                delivery: answered.delivery,
            })
        })
    }

    fn deliver<'a>(&'a self, delivery: ReactionDelivery) -> BoxFuture<'a, Result<Answered, Coded>> {
        Box::pin(async move {
            let cover = delivery.cover.clone();
            self.delivered.lock().unwrap().push(delivery);
            Ok(Answered {
                events: Some(EventBook {
                    cover,
                    ..EventBook::default()
                }),
                delivery: DeliveryOutcome::Applied,
            })
        })
    }
}

/// A gate of one bearer token: [`TOKEN`] is a framework principal that
/// may send the table's commands and fact, owning every stream; anything
/// else is unauthenticated.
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
                true => Ok(Principal::new("runner", sends).framework()),
                false => Err(Unauthenticated),
            }
        })
    }

    fn owns(&self, _identity: &&'static str, _cover: &Cover) -> bool {
        true
    }
}

/// The served coordinator: its App (the store the events land in), the
/// reactions `Deliver` was handed, and where to connect. Dropping it stops
/// the server.
pub struct Coordinated {
    pub app: Arc<TableApp>,
    pub delivered: Arc<Mutex<Vec<ReactionDelivery>>>,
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

    /// The reactions `Deliver` was handed, in order.
    pub fn delivered(&self) -> Vec<ReactionDelivery> {
        self.delivered.lock().unwrap().clone()
    }
}

/// The table as a local domain: the registry a daemon handles its
/// commands with.
pub fn table_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler(DOMAIN, Table, table_descriptor())
        .expect("registers");
    registry
}

/// The table, served on a loopback TCP port behind the bearer gate.
pub async fn serve() -> Coordinated {
    let app = App::builder(OneStore::new(MemoryStore::new()), table_registry())
        .exposed([(DOMAIN.to_string(), Expose::Loopback)].into())
        .start()
        .await;
    let app = Arc::new(app);
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let commands = Served {
        app: Arc::clone(&app),
        delivered: Arc::clone(&delivered),
        minted: AtomicU64::new(0),
    };
    let reads = ServedReads::new(Reads::new(Arc::new(MemoryStore::new())), BTreeMap::new());
    let edge = Edge::new(Arc::new(Coordinator::new(commands, reads, Runner)));
    let running = Server::builder()
        .add_edge(edge)
        .listen(Listener::tcp("127.0.0.1:0".parse().unwrap()))
        .bind()
        .await
        .expect("binds");
    let addr = match running.bound().endpoints() {
        [BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one tcp listener, not {other:?}"),
    };
    Coordinated {
        app,
        delivered,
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
        domain: DOMAIN.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}
