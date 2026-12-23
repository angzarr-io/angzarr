//! Test support: a minimal executor, so no test needs a runtime (every
//! future here completes without waiting on anything outside it).

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

/// Drive `future` to completion on this thread. A future that is still
/// pending after being polled (it waits on something no test provides) is a
/// test bug and panics.
pub fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut cx = Context::from_waker(Waker::noop());
    let mut future = pin!(future);
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("a future under test is pending: nothing wakes it"),
    }
}

// The gate's fixtures: an application's gate over a token table, an audit
// sink that records everything it is given, and endpoints.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_proto::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, FactOrigin,
    FactPage, ReferenceBook, Uuid,
};

use crate::{
    AdminOp, Allowlist, Arrival, AuditSink, BodyKind, Credential, Denied, Gate, Principal, Reach,
    ReadOp, Served, Unauthenticated,
};

/// The type URL of the fact the table's agents send.
pub const FACT: &str = "type.example/Joined";
/// The type URL of the command the table's agents may send.
pub const COMMAND: &str = "type.example/Deal";

/// The wire Uuid of 16 bytes of `n`.
pub fn uuid(n: u8) -> Uuid {
    Uuid {
        value: vec![n; 16].into(),
    }
}

/// Stream `n` of `aggregate`.
pub fn cover(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(uuid(n)),
        edition: None,
    }
}

/// A client's command of `type_url`, command id `id`, addressed to stream
/// `root` of `aggregate`, with no expected sequence.
pub fn command(aggregate: &str, root: u8, type_url: &str, id: u8) -> CommandBook {
    let mut page = CommandPage {
        provenance: Some(command_page::Provenance::Client(ClientProvenance::default())),
        command_id: Some(uuid(id)),
        ..CommandPage::default()
    };
    page.payload.get_or_insert_with(Default::default).type_url = type_url.to_string();
    CommandBook {
        cover: Some(cover(aggregate, root)),
        page: Some(page),
    }
}

/// An external fact of `type_url`, fact id `id`, addressed to stream `root`
/// of `aggregate`.
pub fn fact(aggregate: &str, root: u8, type_url: &str, id: u8) -> ReferenceBook {
    let mut page = FactPage {
        provenance: Some(fact_page::Provenance::External(FactOrigin {
            external_id: format!("ext-{id}"),
            ..FactOrigin::default()
        })),
        fact_id: Some(uuid(id)),
        ..FactPage::default()
    };
    page.payload.get_or_insert_with(Default::default).type_url = type_url.to_string();
    ReferenceBook {
        cover: Some(cover(aggregate, root)),
        page: Some(page),
    }
}

/// An identity of the test application: its name and the roots it owns.
#[derive(Clone, Debug)]
pub struct Agent {
    pub name: &'static str,
    pub roots: Vec<u8>,
    pub revoked: Arc<AtomicBool>,
}

struct Entry {
    token: &'static str,
    agent: Agent,
    allowlist: Allowlist,
}

/// An application's gate over a token table: it compares with
/// [`Credential::secret_matches`], owns the roots its agent lists, and
/// stamps the agent's first root as the correlation (the "sender", from the
/// identity and never the payload).
pub struct TestGate {
    entries: Vec<Entry>,
    /// How many times `identify` ran.
    pub identified: AtomicUsize,
    /// The agent names `stamp` ran for.
    pub stamps: Mutex<Vec<&'static str>>,
    /// The (aggregate, root byte) of every `owns` asked.
    pub owns_asked: Mutex<Vec<(String, u8)>>,
    /// A stamp that redirects the command to root 9.
    pub redirect: AtomicBool,
}

impl TestGate {
    /// Three tokens: `tok-fact` (a fact-only agent owning root 1), `tok-both`
    /// (facts and commands, roots 1 and 2, reads events and correlated) and
    /// `tok-admin` (may end an edition, and send nothing).
    pub fn new() -> TestGate {
        let entry = |token, name, roots: Vec<u8>, allowlist| Entry {
            token,
            agent: Agent {
                name,
                roots,
                revoked: Arc::new(AtomicBool::new(false)),
            },
            allowlist,
        };
        TestGate {
            entries: vec![
                entry(
                    "tok-fact",
                    "fact-only",
                    vec![1],
                    Allowlist::none().send(BodyKind::Fact, FACT),
                ),
                entry(
                    "tok-both",
                    "both",
                    vec![1, 2],
                    Allowlist::none()
                        .send(BodyKind::Fact, FACT)
                        .send(BodyKind::Command, COMMAND)
                        .read(ReadOp::Events)
                        .read(ReadOp::Correlated),
                ),
                entry(
                    "tok-admin",
                    "admin",
                    vec![1],
                    Allowlist::none().admin(AdminOp::EndEdition),
                ),
            ],
            identified: AtomicUsize::new(0),
            stamps: Mutex::new(Vec::new()),
            owns_asked: Mutex::new(Vec::new()),
            redirect: AtomicBool::new(false),
        }
    }

    /// The principal `token` identifies as, as `identify` builds it.
    pub fn principal(&self, token: &str) -> Principal<Agent> {
        let entry = self
            .entries
            .iter()
            .find(|entry| entry.token == token)
            .expect("a token of the table");
        entry.principal()
    }

    /// Revoke the agent `token` names: `identify` refuses it from now on,
    /// and `still_valid` is false.
    pub fn revoke(&self, token: &str) {
        let entry = self.entries.iter().find(|entry| entry.token == token);
        entry
            .expect("a token of the table")
            .agent
            .revoked
            .store(true, Ordering::SeqCst);
    }
}

impl Entry {
    fn principal(&self) -> Principal<Agent> {
        Principal::new(self.agent.clone(), self.allowlist.clone())
    }
}

impl TestGate {
    /// A redirecting stamp's move of the stream to root 9.
    fn maybe_redirect(&self, cover: Option<&mut Cover>) {
        if self.redirect.load(Ordering::SeqCst) {
            if let Some(cover) = cover {
                cover.root = Some(uuid(9));
            }
        }
    }
}

impl Gate for TestGate {
    type Identity = Agent;

    fn identify<'a>(
        &'a self,
        arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> crate::angzarr_ports::BoxFuture<'a, Result<Principal<Agent>, Unauthenticated>> {
        let _ = arrival;
        self.identified.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let credential = credential.ok_or(Unauthenticated)?;
            let entry = self
                .entries
                .iter()
                .find(|entry| credential.secret_matches(entry.token.as_bytes()))
                .ok_or(Unauthenticated)?;
            if entry.agent.revoked.load(Ordering::SeqCst) {
                return Err(Unauthenticated);
            }
            Ok(entry.principal())
        })
    }

    fn owns(&self, identity: &Agent, cover: &Cover) -> bool {
        let root = cover
            .root
            .as_ref()
            .and_then(|root| root.value.first().copied())
            .unwrap_or(0);
        self.owns_asked
            .lock()
            .unwrap()
            .push((cover.aggregate.clone(), root));
        identity.roots.contains(&root)
    }

    fn stamp(&self, identity: &Agent, mut book: CommandBook) -> CommandBook {
        self.stamps.lock().unwrap().push(identity.name);
        if let Some(page) = book.page.as_mut() {
            page.correlation_id = Some(uuid(identity.roots[0]));
        }
        self.maybe_redirect(book.cover.as_mut());
        book
    }

    fn stamp_fact(&self, identity: &Agent, mut book: ReferenceBook) -> ReferenceBook {
        self.stamps.lock().unwrap().push(identity.name);
        if let Some(page) = book.page.as_mut() {
            page.correlation_id = Some(uuid(identity.roots[0]));
        }
        self.maybe_redirect(book.cover.as_mut());
        book
    }

    fn still_valid<'a>(&'a self, identity: &'a Agent) -> crate::angzarr_ports::BoxFuture<'a, bool> {
        Box::pin(async move { !identity.revoked.load(Ordering::SeqCst) })
    }
}

/// An audit sink that keeps everything it is given.
#[derive(Default)]
pub struct Sink {
    pub denials: Mutex<Vec<(&'static str, Arrival, Denied)>>,
    pub unauthenticated: Mutex<Vec<Arrival>>,
}

impl Sink {
    /// The reasons recorded, in order.
    pub fn reasons(&self) -> Vec<&'static str> {
        let denials = self.denials.lock().unwrap();
        denials
            .iter()
            .map(|(_, _, denied)| denied.reason())
            .collect()
    }

    /// Everything recorded, as one debug string.
    pub fn text(&self) -> String {
        format!(
            "{:?} {:?}",
            self.denials.lock().unwrap(),
            self.unauthenticated.lock().unwrap()
        )
    }
}

impl AuditSink<Agent> for Sink {
    fn denied(&self, principal: &Agent, arrival: Arrival, denied: &Denied) {
        self.denials
            .lock()
            .unwrap()
            .push((principal.name, arrival, denied.clone()));
    }

    fn unauthenticated(&self, arrival: Arrival) {
        self.unauthenticated.lock().unwrap().push(arrival);
    }
}

/// What serves aggregates: `table` to loopback, `lobby` to the network.
pub fn served() -> BTreeMap<String, Reach> {
    [
        ("table".to_string(), Reach::Loopback),
        ("lobby".to_string(), Reach::Ip),
    ]
    .into()
}

/// A served-by-map reads half, for the stream checks.
pub struct Table(pub BTreeMap<String, Reach>);

impl Served for Table {
    fn reach(&self, aggregate: &str) -> Reach {
        self.0.reach(aggregate)
    }
}

pub fn arc<T>(value: T) -> Arc<T> {
    Arc::new(value)
}

#[cfg(feature = "commands")]
pub use endpoint::{Bare, Endpoint, Failure, REFUSED};

/// The endpoints and their own failure type.
#[cfg(feature = "commands")]
mod endpoint {
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    use angzarr_coordinator_base::{Answer, Answered, Code, CodedError, Refusal};
    use angzarr_ports::BoxFuture;
    use angzarr_proto::v1::{CommandBook, EventBook, ReferenceBook, Uuid};

    use super::served;
    use crate::{Commands, Reach, Served, Synced};

    /// An endpoint's own failure: its native unknown-aggregate, apart from a
    /// coded refusal.
    #[derive(Clone, Debug, PartialEq)]
    pub enum Failure {
        UnknownAggregate(String),
        Coded(CodedError),
    }

    impl Refusal for Failure {
        fn coded(&self) -> CodedError {
            match self {
                Failure::UnknownAggregate(aggregate) => CodedError::new(
                    Code::NotFound,
                    "unknown-aggregate",
                    [("aggregate".to_string(), aggregate.clone())],
                ),
                Failure::Coded(coded) => coded.clone(),
            }
        }
    }

    impl From<CodedError> for Failure {
        fn from(coded: CodedError) -> Failure {
            Failure::Coded(coded)
        }
    }

    /// An endpoint that applies an input id once (the second is a
    /// duplicate), refuses the command type [`REFUSED`] with its typed
    /// refusal, takes every operation, and records what it was given.
    pub struct Endpoint {
        pub reach: std::collections::BTreeMap<String, Reach>,
        pub handled: Mutex<Vec<CommandBook>>,
        pub recorded: Mutex<Vec<ReferenceBook>>,
        pub synced: Mutex<Vec<Vec<String>>>,
        pub ended: Mutex<Vec<String>>,
        seen: Mutex<BTreeSet<Vec<u8>>>,
    }

    /// The command type the endpoint refuses.
    pub const REFUSED: &str = "type.example/Overdraw";

    impl Endpoint {
        pub fn new() -> Endpoint {
            Endpoint::serving(served())
        }

        pub fn serving(reach: std::collections::BTreeMap<String, Reach>) -> Endpoint {
            Endpoint {
                reach,
                handled: Mutex::new(Vec::new()),
                recorded: Mutex::new(Vec::new()),
                synced: Mutex::new(Vec::new()),
                ended: Mutex::new(Vec::new()),
                seen: Mutex::new(BTreeSet::new()),
            }
        }

        /// Whether no command and no fact reached it.
        pub fn untouched(&self) -> bool {
            self.handled.lock().unwrap().is_empty() && self.recorded.lock().unwrap().is_empty()
        }

        /// APPLIED the first time `id` is seen, DUPLICATE after.
        fn answer(&self, id: Option<&Uuid>, events: EventBook) -> Answered {
            let id = id.map(|id| id.value.to_vec()).unwrap_or_default();
            if self.seen.lock().unwrap().insert(id) {
                Answered::applied(events)
            } else {
                Answered::duplicate(events)
            }
        }

        fn decide(&self, book: CommandBook) -> Answer {
            let page = book.page.clone().unwrap_or_default();
            let events = EventBook {
                cover: book.cover.clone(),
                ..EventBook::default()
            };
            self.handled.lock().unwrap().push(book);
            match page.payload {
                Some(payload) if payload.type_url == REFUSED => Answer::Refused(payload),
                _ => Answer::Accepted(self.answer(page.command_id.as_ref(), events)),
            }
        }

        fn take(&self, book: ReferenceBook) -> Answered {
            let id = book.page.as_ref().and_then(|page| page.fact_id.clone());
            let events = EventBook {
                cover: book.cover.clone(),
                ..EventBook::default()
            };
            self.recorded.lock().unwrap().push(book);
            self.answer(id.as_ref(), events)
        }
    }

    impl Served for Endpoint {
        fn reach(&self, aggregate: &str) -> Reach {
            self.reach.reach(aggregate)
        }
    }

    impl Commands for Endpoint {
        type Failure = Failure;

        fn unknown_aggregate(&self, aggregate: &str) -> Failure {
            Failure::UnknownAggregate(aggregate.to_string())
        }

        fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Failure>> {
            Box::pin(async move { Ok(self.decide(book)) })
        }

        fn handle_async<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<(), Failure>> {
            Box::pin(async move {
                self.handled.lock().unwrap().push(book);
                Ok(())
            })
        }

        fn handle_sync<'a>(
            &'a self,
            book: CommandBook,
            projectors: Vec<String>,
        ) -> BoxFuture<'a, Result<Answer<Synced>, Failure>> {
            Box::pin(async move {
                self.synced.lock().unwrap().push(projectors);
                Ok(self.decide(book).map(|answered| Synced {
                    answered,
                    projections: Vec::new(),
                }))
            })
        }

        fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, Failure>> {
            Box::pin(async move { Ok(self.take(book)) })
        }

        fn record_sync<'a>(
            &'a self,
            book: ReferenceBook,
            projectors: Vec<String>,
        ) -> BoxFuture<'a, Result<Synced, Failure>> {
            Box::pin(async move {
                self.synced.lock().unwrap().push(projectors);
                Ok(Synced {
                    answered: self.take(book),
                    projections: Vec::new(),
                })
            })
        }

        fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Failure>> {
            Box::pin(async move {
                self.ended.lock().unwrap().push(name);
                Ok(())
            })
        }
    }

    /// An endpoint that implements `handle` alone: every other operation
    /// is the default.
    pub struct Bare(pub Endpoint);

    impl Served for Bare {
        fn reach(&self, aggregate: &str) -> Reach {
            self.0.reach(aggregate)
        }
    }

    impl Commands for Bare {
        type Failure = Failure;

        fn unknown_aggregate(&self, aggregate: &str) -> Failure {
            self.0.unknown_aggregate(aggregate)
        }

        fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Failure>> {
            self.0.handle(book)
        }
    }
}
