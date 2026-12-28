//! What the tests of whole hubs stand on: copies of one handler, each a process of its
//! own with connections of its own, on one store.
//!
//! - [`World`]: what outlives a copy: the server, the store with the events and the
//!   handler's records, and what was saved.
//! - [`Copy`]: one run of a hub, which a test can kill.
//! - [`Noted`]: the handler. It saves its position on condition that it stands where it was
//!   read, as a real step does, and says what it saved.

use std::collections::{BTreeMap, HashSet};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{
    positions_of, start, Book, Events, Handled, Handler, Hub, Parts, StreamKey,
};
use angzarr_bus::{Backoff, Publish as _, Scope};
use angzarr_bus_rabbitmq::{RabbitError, RabbitTransport};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    BoxFuture, CommitSignal, DeadLetterStore as _, EventStore as _, FailedEvent, LetterFailure,
    SignedDuration, Spawn, StoreError, Why, Write,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{event_page, ComponentKind, Cover, Diagnostic, EventPage, Sequence, Uuid};
use angzarr_proto::{Any, CodedError};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::server::{port, time, Server, HANGS};

/// The handler's name, and its consumer's.
pub const HANDLER: &str = "projector-ledger-noted";
pub const LEDGER: &str = "ledger";
const FAILURE: &str = "bad-event";

fn locked<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

pub fn ledger(root: u8) -> Cover {
    Cover {
        aggregate: LEDGER.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

pub fn page(sequence: u64) -> EventPage {
    sized(sequence, 8)
}

/// The event at `sequence`, of `size` bytes and what is around them.
pub fn sized(sequence: u64, size: usize) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "/test.ledger.Noted".to_string(),
            value: vec![7; size].into(),
        })),
        meta: None,
        serialization: None,
    }
}

/// What the copies did.
#[derive(Clone, Debug, Default)]
pub struct Seen {
    /// What was saved as handled, stream by stream, in the order of the saves: which copy,
    /// and the event.
    pub saved: BTreeMap<u8, Vec<(usize, u64)>>,
    /// How often an event of a stream was given up.
    pub failed: BTreeMap<u8, u32>,
}

impl Seen {
    /// The events of `root` in the order they were saved.
    pub fn events(&self, root: u8) -> Vec<u64> {
        let saved = self.saved.get(&root).into_iter().flatten();
        saved.map(|(_, sequence)| *sequence).collect()
    }

    pub fn handled(&self, root: u8) -> u64 {
        self.saved.get(&root).map_or(0, |saved| saved.len() as u64)
    }

    pub fn by(&self, copy: usize) -> usize {
        let saved = self.saved.values().flatten();
        saved.filter(|(by, _)| *by == copy).count()
    }
}

pub struct World {
    pub server: Server,
    pub transport: RabbitTransport,
    pub store: Arc<MemoryStore>,
    seen: Arc<watch::Sender<Seen>>,
    /// The streams whose every event is given up.
    fails: Arc<Mutex<HashSet<u8>>>,
    saves: Arc<tokio::sync::Mutex<()>>,
    copies: usize,
    /// How long the handler is at one event.
    pub works: Duration,
    /// How long a stream that is held waits for its next try.
    pub pause: Duration,
}

impl World {
    pub async fn new() -> World {
        World::pausing(Duration::from_secs(1)).await
    }

    /// The handler's queue is there, and nothing on it. A stream that is held waits for its
    /// next try for as long as the `pause`.
    pub async fn pausing(pause: Duration) -> World {
        let server = Server {
            again_after: SignedDuration::try_from(pause).expect("a short time"),
            ..Server::fresh()
        };
        let transport = server.transport(server.settings()).await;
        let scope = Scope::aggregate(LEDGER);
        let made = transport.ensure_queue(HANDLER, &scope).await;
        made.expect("the handler's queue");
        World {
            server,
            transport,
            store: Arc::new(MemoryStore::new()),
            seen: Arc::new(watch::channel(Seen::default()).0),
            fails: Arc::default(),
            saves: Arc::default(),
            copies: 0,
            works: Duration::ZERO,
            pause,
        }
    }

    pub fn fails(&self, root: u8) {
        locked(&self.fails).insert(root);
    }

    pub fn mended(&self, root: u8) {
        locked(&self.fails).remove(&root);
    }

    /// `count` more events on the stream of `root`, committed: their pages.
    pub async fn commit(&self, root: u8, count: u64) -> Vec<EventPage> {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let head = self.store.head(stream.at()).await.expect("read");
        let next = head.next_sequence;
        let pages: Vec<EventPage> = (next..next + count).map(page).collect();
        let write = Write::append(LEDGER, stream.at(), next, &pages);
        self.store.write(write).await.expect("committed");
        pages
    }

    /// The same, and put on the server.
    pub async fn write(&self, root: u8, count: u64) {
        let pages = self.commit(root, count).await;
        let sent = self.transport.publish(&ledger(root), &pages).await;
        sent.expect("published");
    }

    /// The same, as often as it takes: an outage is waited out.
    pub async fn write_through(&self, root: u8, count: u64) {
        for page in self.commit(root, count).await {
            let page = [page];
            while let Err(_away) = self.transport.publish(&ledger(root), &page).await {
                let connections = self.server.connections_by(port()).await;
                self.transport.reconnected(connections);
            }
        }
    }

    pub async fn has_a_letter(&self) -> bool {
        let letters = self.store.letters(Some(HANDLER), None, None, 1).await;
        !letters.expect("read").is_empty()
    }

    /// One more copy, its connections through `port`: as its host, a task opens them and
    /// its feed again whenever they are lost.
    pub async fn copy_by(&mut self, port: u16) -> Copy {
        let number = self.copies;
        self.copies += 1;
        let pause = SignedDuration::try_from(self.pause).expect("a short time");
        let parts = Parts {
            handler: Arc::new(Noted {
                copy: number,
                works: self.works,
                store: Arc::clone(&self.store),
                seen: Arc::clone(&self.seen),
                fails: Arc::clone(&self.fails),
                saves: Arc::clone(&self.saves),
            }),
            positions: positions_of(Arc::clone(&self.store), HANDLER),
            events: Arc::new(Events::new(Arc::clone(&self.store))),
            commits: CommitSignal::new().follow(),
            instances: NonZeroUsize::new(4).expect("four"),
            retry: Backoff {
                initial: pause,
                multiplier: 1.0,
                max: pause,
                jitter: 0.0,
            },
        };
        let tasks = Arc::new(Tasks::default());
        let hub = start(HANDLER, parts, &*tasks, time());
        let hub = Arc::new(hub);
        let attached = attached(Arc::clone(&hub), self.server.clone(), port);
        tasks.spawn(Box::pin(attached));
        Copy { _hub: hub, tasks }
    }

    pub async fn copy(&mut self) -> Copy {
        self.copy_by(port()).await
    }

    /// Everything seen, once `holds` does of it.
    pub async fn until(&self, what: &str, holds: impl FnMut(&Seen) -> bool) -> Seen {
        let mut seen = self.seen.subscribe();
        let waited = tokio::time::timeout(HANGS, seen.wait_for(holds)).await;
        match waited {
            Ok(seen) => seen.expect("the world is there").clone(),
            Err(_) => panic!("it never came: {what}: {:?}", self.seen.borrow()),
        }
    }
}

/// What a host does for its hub's feed, for as long as the process lives.
async fn attached(hub: Arc<Hub<Noted>>, server: Server, port: u16) {
    let connections = server.connections_by(port).await;
    let transport = RabbitTransport::new(connections, server.settings(), time());
    loop {
        let feed = transport.feed(HANDLER, &Scope::aggregate(LEDGER)).await;
        if let Ok(feed) = feed {
            let ended = hub.attach(feed).await;
            assert!(matches!(ended, Err(RabbitError::Lost { .. })), "{ended:?}");
        }
        transport.reconnected(server.connections_by(port).await);
    }
}

/// One copy of the handler. See the module.
pub struct Copy {
    _hub: Arc<Hub<Noted>>,
    tasks: Arc<Tasks>,
}

impl Copy {
    /// The process dies: every task is dropped where it is, and the connections with it.
    pub async fn dies(self) {
        let mut tasks = std::mem::take(&mut *locked(&self.tasks.0));
        tasks.shutdown().await;
    }
}

/// A process's tasks.
#[derive(Default)]
struct Tasks(Mutex<JoinSet<()>>);

impl Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        locked(&self.0).spawn(task);
    }
}

/// See the module.
struct Noted {
    copy: usize,
    works: Duration,
    store: Arc<MemoryStore>,
    seen: Arc<watch::Sender<Seen>>,
    fails: Arc<Mutex<HashSet<u8>>>,
    /// Held by the copy that saves.
    saves: Arc<tokio::sync::Mutex<()>>,
}

fn failure() -> CodedError {
    CodedError::new(Code::Unavailable, FAILURE, [])
}

impl Noted {
    async fn landed(&self, write: Write<'_>, how: Handled) -> Handled {
        match self.store.write(write).await {
            Ok(_) => how,
            Err(StoreError::PositionMoved { .. }) => Handled::Moved,
            Err(error) => panic!("a store in memory: {error}"),
        }
    }

    async fn gives_up(&self, book: &Book, root: u8) -> Handled {
        let position = book.pages[0].plain_sequence();
        let failed = LetterFailure {
            at: Default::default(),
            why: Why::Reason(Diagnostic {
                code: FAILURE.to_string(),
                ..Diagnostic::default()
            }),
        };
        let failed_event = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: ComponentKind::Projector,
            event: &book.pages[0],
            tries: NonZeroU32::MIN,
            first: &failed,
            latest: &failed,
            counts: None,
            passes: false,
        };
        let marks = [book.mark(position).expect("nothing is deleted")];
        let write = Write {
            failure: Some(failed_event),
            ..Write::marks(HANDLER, &marks)
        };
        self.seen
            .send_modify(|seen| *seen.failed.entry(root).or_default() += 1);
        self.landed(write, Handled::Stopped(failure())).await
    }
}

impl Handler for Noted {
    type Answer = ();

    fn wants(&self, stream: &Cover) -> bool {
        stream.aggregate == LEDGER
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        Box::pin(async move {
            let root = book.stream.cover().root.as_ref().expect("a root").value[0];
            if locked(&self.fails).contains(&root) {
                return self.gives_up(&book, root).await;
            }
            tokio::time::sleep(self.works).await;
            let next = book.next();
            let marks = [book.mark(next).expect("nothing is deleted")];
            let handled = Handled::To { next, answer: () };
            // Saved and told of in one, or the other copy's next save could be told first.
            let _one = self.saves.lock().await;
            let landed = self.landed(Write::marks(HANDLER, &marks), handled).await;
            if matches!(landed, Handled::To { .. }) {
                self.seen.send_modify(|seen| {
                    let saved = seen.saved.entry(root).or_default();
                    saved.extend(book.pages.iter().map(|p| (self.copy, p.plain_sequence())));
                });
            }
            landed
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        CodedError::new(Code::Unavailable, error.code(), [])
    }
}
