//! The hub on a real executor of several threads: its instances, its feed,
//! its host and the commits all run at once. The broker of the fixture checks
//! every answer against the store as it is given, and what is asserted at the
//! end holds in any order they fall in, so the verdict does not depend on the
//! run.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{Backoff, CommitNotify, CommitSignal, Opaque};
use tokio::task::JoinHandle;

use super::fixture::{Broker, Disk, Does, Ledger, World};
use super::{positions_of, start, Events, Hub, Parts};
use crate::component::fixture::{some, COMPONENT};
use crate::component::threads::Tokio;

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
            events: Arc::new(Events::new(Arc::clone(disk), Arc::new(Opaque))),
            commits,
            instances: some(4),
            retry: Backoff {
                initial: Duration::from_micros(300),
                multiplier: 2.0,
                max: Duration::from_millis(3),
                jitter: 0.0,
            },
        };
        let hub = start(COMPONENT, parts, &Tokio, Arc::new(Tokio));
        hub.take_up().await.expect("read");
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
            0..=2 => ledger.next_on(root, Does::Fails("target-away")),
            3 => ledger.next_on(root, Does::Parks("undecodable")),
            4 => self.release(hub, root).await,
            5 => ledger.pause(root, true),
            6 | 7 => {
                ledger.pause(root, false);
                hub.take_up().await.expect("read");
            }
            8 => self.broker.send_again(),
            _ => tokio::task::yield_now().await,
        }
    }

    async fn release(&self, hub: &Hub<Ledger>, root: u8) {
        self.disk.delete_letters(root);
        hub.take_up().await.expect("read");
    }

    fn is_done(&self) -> bool {
        let disk = &self.disk;
        let read = |root| {
            let position = disk.position(root);
            position.next == disk.head(root) && position.waiting.is_none()
        };
        (1..=ROOTS).all(read) && self.broker.unanswered().is_empty()
    }

    /// Release everything until all is handled and answered.
    async fn settle(&self, hub: &Hub<Ledger>, attached: &Attached) {
        (1..=ROOTS).for_each(|root| self.ledger.pause(root, false));
        while !self.is_done() {
            for root in 1..=ROOTS {
                self.release(hub, root).await;
            }
            assert!(!attached.is_finished(), "a promise was broken");
            tokio::time::sleep(Duration::from_millis(1)).await;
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
        hub.stop().await.mark().await;
        let ended = attached.await.expect("no promise was broken");
        ended.expect("the feed is sound");
    }
    let (hub, attached) = run.start().await;
    run.settle(&hub, &attached).await;
    run.assert_in_order();
}

/// Why: the other tests take their turns on one thread, where a message never
/// comes in the middle of a step's end, nor a release between two lines of the
/// hub's. Here they do. Failures, parks, suspensions coming and going, redeliveries,
/// and stops and starts, with commits all the while: every answer done is true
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
