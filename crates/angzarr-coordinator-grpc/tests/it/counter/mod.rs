//! The aggregate the end-to-end tests serve: a counter (one Fact type,
//! `Counted`) over an in-memory store, behind a gate of bearer tokens, on a
//! Unix socket. Nothing here is the crate's: it is what an embedder writes.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use angzarr_coordinator::{
    AdminOp, Allowlist, Arrival, AuditSink, BodyKind, Commands, Coordinator, Credential, Denied,
    Exposure, Gate, Principal, Reach, ReadOp, Served, Synced, Trusted, Unauthenticated,
};
use angzarr_coordinator_base::{Answer, Answered, Code, CodedError, Refusal};
use angzarr_coordinator_grpc::{Edge, Listener, Running, ServedReads, Server};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, EventRead, EventStore, StoreError, StreamRef, Write};
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{
    command_page, event_page, fact_cause, fact_page, ClientProvenance, CommandBook, CommandCause,
    CommandPage, Cover, EventBook, EventMeta, EventPage, FactCause, FactOrigin, FactPage,
    Projection, ReferenceBook, Sequence,
};
use angzarr_proto::Any;
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::{query, Query, SequenceRange};
use angzarr_reads::Reads;
use prost_types::Timestamp;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Status};

/// The one aggregate served.
pub const AGGREGATE: &str = "counter";
/// The Fact type the writers may send.
pub const COUNTED: &str = "type.invalid/counter.v1.Counted";
/// A Fact type no principal may send.
pub const OTHER: &str = "type.invalid/counter.v1.Other";
/// The Command type the writers may send: accepted, one event.
pub const COUNT: &str = "type.invalid/counter.v1.Count";
/// A Command type the counter always refuses, with [`LIMIT_REACHED`].
pub const OVERFLOW: &str = "type.invalid/counter.v1.Overflow";
/// The counter's typed refusal.
pub const LIMIT_REACHED: &str = "type.invalid/counter.v1.LimitReached";

/// The writer's token: may send `Counted` facts and `Count` and `Overflow`
/// commands, read, list and subscribe; owns every stream.
pub const WRITER: &str = "writer-secret";
/// The reader's token: may read events only.
pub const READER: &str = "reader-secret";
/// A token with the writer's allowlist that owns only stream 7.
pub const SEVEN: &str = "seven-secret";
/// A token with the writer's allowlist that owns every stream but stream 8:
/// its gate refuses that one stream, and asked of a cover that names no
/// stream (no root), refuses nothing.
pub const NOT_EIGHT: &str = "not-eight-secret";
/// The administrator's token: may end an edition, and nothing else.
pub const ADMIN: &str = "admin-secret";

/// The counter's command half: every accepted input appends one event to
/// its stream, unless the stream holds its id already, which is a
/// duplicate and writes nothing (the endpoint's own rule: the kernel's, in
/// a real runtime). `Overflow` is refused. Ending an edition is the base's
/// all-or-retry driver over the store.
pub struct Counter {
    store: Arc<MemoryStore>,
    served: Exposure,
}

impl Counter {
    /// The counter on `store`, serving `served`.
    pub fn new(store: Arc<MemoryStore>, served: Exposure) -> Counter {
        Counter { store, served }
    }

    /// `payload` appended to `cover`'s stream under `causation`, unless
    /// `recorded` finds the input among the stream's pages already.
    async fn append(
        &self,
        cover: Cover,
        payload: Any,
        causation: Causation,
        recorded: impl Fn(&Causation) -> bool,
    ) -> Result<Answered, CodedError> {
        let root = Uuid::try_from(&cover.root.clone().unwrap_or_default())
            .map_err(|_| CodedError::new(Code::InvalidArgument, "counter-bad-root", []))?;
        let stream = StreamRef::main(&cover.aggregate, root);
        let read = EventRead::read(&*self.store, stream, 0, None)
            .await
            .map_err(internal)?;
        let head = read.next_sequence;
        let seen = read.pages.iter().any(|page| {
            page.meta
                .as_ref()
                .and_then(|meta| meta.causation.as_ref())
                .is_some_and(&recorded)
        });
        if seen {
            return Ok(Answered::duplicate(EventBook {
                cover: Some(cover),
                next_sequence: Some(Sequence::at(head)),
                ..EventBook::default()
            }));
        }
        let page = EventPage {
            body: Some(event_page::Body::Event(payload)),
            meta: Some(EventMeta {
                causation: Some(causation),
                correlation_id: None,
                recorded_at: Some(Timestamp {
                    seconds: head as i64 + 1,
                    nanos: 0,
                }),
                rules_version: String::new(),
            }),
            sequence: Some(Sequence::at(head)),
        };
        let pages = [page.clone()];
        self.store
            .write(Write::append(stream.aggregate, stream, head, &pages))
            .await
            .map_err(internal)?;
        Ok(Answered::applied(EventBook {
            cover: Some(cover),
            pages: vec![page],
            next_sequence: Some(Sequence::at(head + 1)),
            ..EventBook::default()
        }))
    }
}

impl Served for Counter {
    fn exposure(&self) -> &Exposure {
        &self.served
    }
}

fn internal(e: StoreError) -> CodedError {
    CodedError::new(
        Code::Internal,
        "counter-store",
        [("cause".to_string(), format!("{e:?}"))],
    )
}

/// One projection per named projector, each at the stream's head after the
/// input, its body the projector's name (so a test sees the names reached
/// the endpoint, in order).
fn projected(answered: Answered, projectors: Vec<String>) -> Synced {
    let events = answered.events.clone().unwrap_or_default();
    let projections = projectors
        .into_iter()
        .map(|projector| Projection {
            cover: events.cover.clone(),
            next_sequence: events.next_sequence,
            projection: Some(Any {
                type_url: PROJECTED.to_string(),
                value: projector.clone().into_bytes().into(),
            }),
            projector,
        })
        .collect();
    Synced {
        answered,
        projections,
    }
}

impl Commands for Counter {
    type Failure = CodedError;

    fn unknown_aggregate(&self, aggregate: &str) -> CodedError {
        CodedError::new(
            Code::NotFound,
            "counter-unknown-aggregate",
            [("aggregate".to_string(), aggregate.to_string())],
        )
    }

    /// `Count` appends one event; `Overflow` is refused; another type is
    /// the counter's bug.
    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone().unwrap_or_default();
            let page = book.page.unwrap_or_default();
            let payload = page.payload.unwrap_or_default();
            match payload.type_url.as_str() {
                OVERFLOW => Ok(Answer::Refused(Any {
                    type_url: LIMIT_REACHED.to_string(),
                    value: vec![3].into(),
                })),
                COUNT => {
                    let id = page.command_id;
                    let causation = Causation::Command(CommandCause {
                        command_id: id.clone(),
                        ..CommandCause::default()
                    });
                    let answered = self
                        .append(cover, payload, causation, |cause| {
                            id.is_some()
                                && matches!(cause, Causation::Command(c) if c.command_id == id)
                        })
                        .await?;
                    Ok(Answer::Accepted(answered))
                }
                _ => Err(CodedError::new(
                    Code::Internal,
                    "counter-unknown-command",
                    [],
                )),
            }
        })
    }

    fn handle_async<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<(), CodedError>> {
        Box::pin(async move { self.handle(book).await.map(|_| ()) })
    }

    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, CodedError>> {
        Box::pin(async move {
            let answer = self.handle(book).await?;
            Ok(answer.map(|answered| projected(answered, projectors)))
        })
    }

    /// A fact is keyed by its origin's external id: recorded once.
    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, CodedError>> {
        Box::pin(async move {
            let cover = book.cover.clone().unwrap_or_default();
            let page = book.page.unwrap_or_default();
            let origin = match page.provenance {
                Some(fact_page::Provenance::External(origin)) => origin,
                _ => {
                    return Err(CodedError::new(
                        Code::InvalidArgument,
                        "counter-external-only",
                        [],
                    ))
                }
            };
            let external_id = origin.external_id.clone();
            let causation = Causation::Fact(FactCause {
                fact_id: None,
                provenance: Some(fact_cause::Provenance::External(origin)),
            });
            self.append(
                cover,
                page.payload.unwrap_or_default(),
                causation,
                |cause| {
                    matches!(
                        cause,
                        Causation::Fact(FactCause {
                            provenance: Some(fact_cause::Provenance::External(seen)),
                            ..
                        }) if seen.external_id == external_id
                    )
                },
            )
            .await
        })
    }

    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        projectors: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, CodedError>> {
        Box::pin(async move {
            let answered = self.record(book).await?;
            Ok(projected(answered, projectors))
        })
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), CodedError>> {
        // The counter's store is in memory: nothing it answers is worth a
        // retry inside the call, so its failure is answered as it converts.
        Box::pin(async move {
            let meta = EventMeta::default();
            let ended = angzarr_ports::Editions::end_edition(&*self.store, &name, &meta).await;
            ended.map(|_| ()).map_err(|error| error.coded())
        })
    }
}

/// The type of the counter's projections.
pub const PROJECTED: &str = "type.invalid/counter.v1.Projected";

/// What the gate saw, and decided.
#[derive(Default)]
pub struct Record {
    /// Each `identify`: the arrival as text and the secret presented.
    pub identified: Vec<(String, Option<Vec<u8>>)>,
    /// Each denial the audit sink was given, as the real reason.
    pub denied: Vec<String>,
    /// Identities whose token is no longer good.
    pub revoked: BTreeSet<String>,
    /// Streams taken from an identity that owned them.
    pub taken: BTreeSet<(String, u8)>,
}

/// A gate of bearer tokens: three principals, a revocation list the test
/// flips, and a record of what it was shown.
#[derive(Clone, Default)]
pub struct Tokens {
    state: Arc<Mutex<Record>>,
}

impl Tokens {
    /// From now on `token`'s identity is no longer valid (`still_valid`).
    pub fn revoke(&self, identity: &str) {
        self.state
            .lock()
            .unwrap()
            .revoked
            .insert(identity.to_string());
    }

    /// From now on `identity` does not own stream `n` of the counter.
    pub fn take_away(&self, identity: &str, n: u8) {
        self.state
            .lock()
            .unwrap()
            .taken
            .insert((identity.to_string(), n));
    }

    /// What the gate has seen so far.
    pub fn identified(&self) -> Vec<(String, Option<Vec<u8>>)> {
        self.state.lock().unwrap().identified.clone()
    }

    /// The real reasons it was told of.
    pub fn denied(&self) -> Vec<String> {
        self.state.lock().unwrap().denied.clone()
    }
}

impl Gate for Tokens {
    type Identity = &'static str;

    fn identify<'a>(
        &'a self,
        arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<&'static str>, Unauthenticated>> {
        self.state.lock().unwrap().identified.push((
            arrival.as_str().to_string(),
            credential.map(|c| c.expose_secret().to_vec()),
        ));
        let principal = credential.and_then(|credential| {
            let sends = Allowlist::none()
                .send(BodyKind::Fact, COUNTED)
                .send(BodyKind::Command, COUNT)
                .send(BodyKind::Command, OVERFLOW)
                .read(ReadOp::Events)
                .read(ReadOp::ListStreams)
                .read(ReadOp::Subscribe);
            if credential.secret_matches(WRITER.as_bytes()) {
                Some(Principal::new("writer", sends))
            } else if credential.secret_matches(READER.as_bytes()) {
                Some(Principal::new(
                    "reader",
                    Allowlist::none().read(ReadOp::Events),
                ))
            } else if credential.secret_matches(SEVEN.as_bytes()) {
                Some(Principal::new("seven", sends))
            } else if credential.secret_matches(NOT_EIGHT.as_bytes()) {
                Some(Principal::new("not-eight", sends))
            } else if credential.secret_matches(ADMIN.as_bytes()) {
                Some(Principal::new(
                    "admin",
                    Allowlist::none().admin(AdminOp::EndEdition),
                ))
            } else {
                None
            }
        });
        Box::pin(async move { principal.ok_or(Unauthenticated) })
    }

    fn owns(&self, identity: &&'static str, cover: &Cover) -> bool {
        let root = cover.root.as_ref().map(|r| r.value.to_vec());
        let taken = &self.state.lock().unwrap().taken;
        if (root.iter().flatten()).any(|n| taken.contains(&(identity.to_string(), *n))) {
            return false;
        }
        match *identity {
            "seven" => root == Some(vec![7; 16]),
            "not-eight" => root != Some(vec![8; 16]),
            _ => true,
        }
    }

    fn still_valid<'a>(&'a self, identity: &'a &'static str) -> BoxFuture<'a, bool> {
        let valid = !self.state.lock().unwrap().revoked.contains(*identity);
        Box::pin(async move { valid })
    }
}

impl AuditSink<&'static str> for Tokens {
    fn denied(&self, _principal: &&'static str, _arrival: Arrival, denied: &Denied) {
        self.state
            .lock()
            .unwrap()
            .denied
            .push(format!("{denied:?}"));
    }
}

/// A served counter: the store behind it, the gate's handle, the running
/// server and the socket's path.
pub struct Harness {
    pub store: Arc<MemoryStore>,
    pub tokens: Tokens,
    pub running: Running,
    pub path: PathBuf,
}

/// Serve the counter, behind the token gate, on a Unix socket at `path`.
pub async fn serve(path: PathBuf) -> Harness {
    serve_declared(path, Reach::Loopback, None).await
}

/// Serve the counter at `reach`, on a Unix socket at `path` whose listener
/// declares `arrival` (the socket's own default, loopback, when `None`).
pub async fn serve_declared(path: PathBuf, reach: Reach, arrival: Option<Arrival>) -> Harness {
    let store = Arc::new(MemoryStore::new());
    let served = Exposure::new([(AGGREGATE, reach)]);
    let commands = Counter {
        store: Arc::clone(&store),
        served: served.clone(),
    };
    let reads = ServedReads::new(Reads::new(Arc::clone(&store)), served);
    let tokens = Tokens::default();
    let coordinator =
        Coordinator::new(commands, reads, tokens.clone()).with_audit(Arc::new(tokens.clone()));
    let edge = Edge::new(
        Arc::new(coordinator),
        crate::support::spawner(),
        crate::support::time(),
    );
    let running = Server::builder(crate::support::spawner(), crate::support::time())
        .add_edge(edge)
        .listen(match arrival {
            Some(arrival) => Listener::uds(&path).declare(arrival),
            None => Listener::uds(&path),
        })
        .bind()
        .await
        .expect("binds");
    Harness {
        store,
        tokens,
        running,
        path,
    }
}

/// Serve the counter behind the permissive `Trusted` gate (no credential
/// is asked for).
pub async fn serve_trusted(path: PathBuf) -> Running {
    let store = Arc::new(MemoryStore::new());
    let served = Exposure::new([(AGGREGATE, Reach::Loopback)]);
    let commands = Counter {
        store: Arc::clone(&store),
        served: served.clone(),
    };
    let reads = ServedReads::new(Reads::new(store), served);
    let edge = Edge::new(
        Arc::new(Coordinator::new(commands, reads, Trusted)),
        crate::support::spawner(),
        crate::support::time(),
    );
    Server::builder(crate::support::spawner(), crate::support::time())
        .add_edge(edge)
        .listen(Listener::uds(&path))
        .bind()
        .await
        .expect("binds")
}

/// Stream `n` of the counter aggregate.
pub fn cover(n: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(angzarr_proto::v1::Uuid {
            value: vec![n; 16].into(),
        }),
        edition: None,
    }
}

/// An external Fact for stream `n`: `type_url`, `payload`, recorded under
/// `origin`.
pub fn fact_of(n: u8, type_url: &str, payload: &[u8], origin: &str) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover(n)),
        page: Some(FactPage {
            payload: Some(Any {
                type_url: type_url.to_string(),
                value: payload.to_vec().into(),
            }),
            provenance: Some(fact_page::Provenance::External(FactOrigin {
                external_id: origin.to_string(),
                description: "a test".to_string(),
            })),
            ..FactPage::default()
        }),
    }
}

/// A `Counted` fact for stream `n`.
pub fn counted(n: u8, origin: &str) -> ReferenceBook {
    fact_of(n, COUNTED, origin.as_bytes(), origin)
}

/// A client's command of `type_url` for stream `n`, command id `id`.
pub fn command_of(n: u8, type_url: &str, id: u8) -> CommandBook {
    CommandBook {
        cover: Some(cover(n)),
        page: Some(CommandPage {
            payload: Some(Any {
                type_url: type_url.to_string(),
                value: vec![id].into(),
            }),
            provenance: Some(command_page::Provenance::Client(ClientProvenance::default())),
            command_id: Some(angzarr_proto::v1::Uuid {
                value: vec![id; 16].into(),
            }),
            correlation_id: None,
            expected_sequence: None,
        }),
    }
}

/// A `Count` command for stream `n`, command id `id`.
pub fn command(n: u8, id: u8) -> CommandBook {
    command_of(n, COUNT, id)
}

/// `message` as a request carrying `authorization: Bearer <token>`.
pub fn bearing<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}")).expect("ascii"),
    );
    request
}

/// `message` as a request with the `authorization` header's raw text.
pub fn presenting<T>(message: T, header: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(header).expect("ascii"),
    );
    request
}

/// The query for stream `n` from sequence `from`.
pub fn from_sequence(n: u8, from: u64) -> Query {
    Query {
        cover: Some(cover(n)),
        selection: Some(query::Selection::Range(SequenceRange {
            lower: Some(Sequence::at(from)),
            upper: None,
        })),
        correlation_id: None,
    }
}

/// The events of `query`, as `token` reads them.
pub async fn events(
    channel: &Channel,
    token: &str,
    query: Query,
) -> Result<Vec<EventBook>, Status> {
    let mut client = EventQueryServiceClient::new(channel.clone());
    let mut stream = client.get_events(bearing(query, token)).await?.into_inner();
    let mut books = Vec::new();
    while let Some(book) = stream.message().await? {
        books.push(book);
    }
    Ok(books)
}

/// A commands client over `channel`.
pub fn commands(channel: &Channel) -> CommandHandlerCoordinatorServiceClient<Channel> {
    CommandHandlerCoordinatorServiceClient::new(channel.clone())
}
