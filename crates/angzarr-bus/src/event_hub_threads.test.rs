//! The hub on a real executor of several threads: its instances, its feed,
//! its host and the commits all run at once. The broker of the fixture checks
//! every answer against the store as it is given, and what is asserted at the
//! end holds in any order they fall in, so the verdict does not depend on the
//! run.

use angzarr_proto::time::SignedDuration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use angzarr_ports::{Backoff, BoxFuture, CommitNotify, CommitSignal, StoreError, Touched};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;
use futures_channel::oneshot;
use tokio::task::JoinHandle;

use super::fixture::{event, failure, key, tell, Broker, Disk, Does, Ledger, World};
use super::{positions_of, start, Book, Events, Handled, Handler, Hub, Parts, StreamKey, Turned};
use crate::component::fixture::{some, COMPONENT};
use crate::component::local_pool::locked;
use crate::component::threads::Tokio;
use crate::component::Deadline;

const ROOTS: u8 = 9;
const COMMITS: u32 = 1000;
/// Longer than any step of the test: past it, somebody hangs.
const HANGS: Duration = Duration::from_secs(60);

/// A run's choices: the same for the same seed.
struct Choices(u64);

impl Choices {
    fn below(&mut self, most: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % most
    }
}

type Attached = JoinHandle<Result<(), angzarr_ports::StoreError>>;

struct Run {
    disk: Arc<Disk>,
    ledger: Arc<Ledger>,
    broker: Arc<Broker>,
    /// The hub hears of the store's commits as well as of the feed.
    own_commits: bool,
}

impl Run {
    async fn start(&self) -> (Hub<Ledger>, Attached) {
        let disk = &self.disk;
        let commits = match self.own_commits {
            true => disk.plain().follow(),
            false => CommitSignal::new().follow(),
        };
        let parts = Parts {
            handler: Arc::clone(&self.ledger),
            positions: positions_of(Arc::clone(disk), COMPONENT),
            events: Arc::new(Events::new(Arc::clone(disk))),
            commits,
            instances: some(4),
            retry: Backoff {
                initial: SignedDuration::from_micros(300),
                multiplier: 2.0,
                max: SignedDuration::from_millis(3),
                jitter: 0.0,
            },
        };
        let hub = start(COMPONENT, parts, &Tokio, Arc::new(Tokio));
        let attached = tokio::spawn(hub.attach(self.broker.connect()));
        (hub, attached)
    }

    fn commit(&self, choices: &mut Choices) -> u8 {
        let root = 1 + choices.below(u64::from(ROOTS)) as u8;
        let head = self.disk.head(root);
        let count = 1 + choices.below(3);
        self.disk.commit(root, count);
        for sequence in head..head + count {
            match choices.below(2) {
                0 => self.broker.publish(root, sequence),
                _ => self.broker.publish_whole(root, sequence),
            };
        }
        root
    }

    /// Something happens to the handler on `root`, or nothing does.
    async fn trouble(&self, hub: &Hub<Ledger>, root: u8, choices: &mut Choices) {
        let ledger = &self.ledger;
        match choices.below(14) {
            0..=2 => ledger.next_on(root, Does::Away("target-away")),
            3 | 4 => ledger.next_on(root, Does::GivesUp("bad-event")),
            5..=7 => tell(hub, root, self.disk.head(root)),
            8 => self.broker.send_again(),
            _ => tokio::task::yield_now().await,
        }
    }

    fn is_done(&self) -> bool {
        let disk = &self.disk;
        let read = |root| disk.position(root) == disk.head(root) && disk.letter(root).is_none();
        (1..=ROOTS).all(read) && self.broker.unanswered().is_empty()
    }

    /// Wait until all is handled and answered, the messages left unanswered sent
    /// again. A stream that stands at its letter is told of, at its first head
    /// alone: whatever else is owed the hub knows, or it has lost it.
    async fn settle(&self, hub: &Hub<Ledger>, attached: &Attached) {
        while !self.is_done() {
            self.broker.send_again();
            assert!(!attached.is_finished(), "a promise was broken");
            tokio::time::sleep(Duration::from_millis(1)).await;
            hub.quiet().await;
            if self.broker.unanswered().is_empty() {
                hub.quiet().await;
                self.tell_of_letters(hub);
            }
        }
    }

    fn tell_of_letters(&self, hub: &Hub<Ledger>) {
        let disk = &self.disk;
        for root in 1..=ROOTS {
            let (position, head) = (disk.position(root), disk.head(root));
            match disk.letter(root) {
                Some(_) => tell(hub, root, 1),
                None => assert_eq!(position, head, "{root}: owed, and nobody knows"),
            }
        }
    }

    fn assert_in_order(&self) {
        for root in 1..=ROOTS {
            let mut next = 0;
            for sequence in self.ledger.books_of(root).concat() {
                assert!(sequence <= next, "{root}: {sequence} before {next}");
                next = next.max(sequence + 1);
            }
            assert_eq!(next, self.disk.head(root));
        }
    }
}

fn run_of(seed: u64) -> Run {
    let world = World::new();
    Run {
        broker: Broker::new(&world.disk),
        disk: Arc::clone(&world.disk),
        ledger: Arc::clone(&world.ledger),
        own_commits: seed.is_multiple_of(2),
    }
}

async fn round(seed: u64) {
    let run = run_of(seed);
    let mut choices = Choices(seed * 7919 + 1);
    for _ in 0..3 {
        let (hub, attached) = run.start().await;
        for _ in 0..COMMITS / 3 {
            let root = run.commit(&mut choices);
            run.trouble(&hub, root, &mut choices).await;
        }
        hub.stop().await;
        let ended = attached.await.expect("no promise was broken");
        ended.expect("the feed is sound");
    }
    let (hub, attached) = run.start().await;
    run.settle(&hub, &attached).await;
    run.assert_in_order();
}

/// Why: the other tests take their turns on one thread, where a message never
/// comes in the middle of a step's end. Here they do. Targets away, events
/// given up, redeliveries, and stops and starts, with commits all the while: every answer done is true
/// when it is given, and at the end every event was handed in order and every
/// message answered.
#[test]
fn the_promise_holds_on_many_threads() {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(8).enable_time().build();
    runtime.expect("a runtime").block_on(async {
        for seed in 1..=8 {
            let round = tokio::spawn(round(seed));
            let ended = tokio::time::timeout(HANGS, round).await;
            ended.expect("nothing hangs").expect("the promise held");
        }
    });
}

/// The ledger, whose dispatcher stops, once, as it takes in a stream told of:
/// its thread is not given the processor just then.
struct Slow {
    ledger: Arc<Ledger>,
    armed: AtomicBool,
    there: mpsc::Sender<()>,
    on: Mutex<mpsc::Receiver<()>>,
}

impl Handler for Slow {
    type Answer = u64;

    fn wants(&self, _: &Cover) -> bool {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.there.send(()).expect("the test waits");
            let on = locked(&self.on);
            on.recv_timeout(HANGS).expect("the test lets it go on");
        }
        true
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        self.ledger.paused(stream)
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<u64>> {
        self.ledger.handle(book)
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        self.ledger.coded(error)
    }
}

/// Why (C-2296, C-2297): a letter can stand for weeks, and no turn comes for the
/// events that were let go behind it. The notice of one of them can be taken in
/// when the turn is over and the dispatcher has not heard so yet: kept then, the
/// event would have its room for as long as the letter stands.
#[test]
fn an_event_told_of_as_the_failed_turn_ends_is_let_go_too() {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(4).enable_time().build();
    runtime.expect("a runtime").block_on(async {
        let world = World::one_a_call();
        world.disk.commit(1, 8);
        world.disk.put(1, 5);
        let (open, gate) = oneshot::channel();
        (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
        let ((there, is_there), (go, on)) = (mpsc::channel(), mpsc::channel());
        let slow = Arc::new(Slow {
            ledger: Arc::clone(&world.ledger),
            armed: AtomicBool::new(false),
            there,
            on: Mutex::new(on),
        });
        let told = CommitSignal::new();
        let parts = Parts {
            handler: Arc::clone(&slow),
            positions: positions_of(Arc::clone(&world.disk), COMPONENT),
            events: Arc::new(Events::new(Arc::clone(&world.disk))),
            commits: told.follow(),
            instances: some(1),
            retry: super::fixture::RETRY,
        };
        let hub = start(COMPONENT, parts, &Tokio, Arc::new(Tokio));
        // The turn on 5, read from the store, which says that 7 is there.
        let ended = tokio::spawn(hub.call(&key(1), 6, Deadline::NONE));
        while world.ledger.books_of(1).is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        slow.armed.store(true, Ordering::SeqCst);
        told.wrote(&[Touched::wrote(key(1).cover().clone(), &[event(7)])]);
        is_there.recv_timeout(HANGS).expect("it takes 7 in");
        open.send(()).expect("5 is tried");
        let ended = ended.await.expect("it runs").expect("by the handler");
        assert_eq!(ended.turned, Turned::Stopped(failure("bad-event")));
        go.send(()).expect("it waits");
        hub.quiet().await;
        assert_eq!(world.ledger.books_of(1), [[5]], "one round of tries");
        assert_eq!(super::reader::locked(&hub.mail).holds(), (0, 0));
    });
}
