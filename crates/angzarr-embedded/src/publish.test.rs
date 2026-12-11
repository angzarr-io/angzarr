//! Why: the live feed carries what the store committed, and only that, in
//! commit order; a broker that will not take a publish never undoes or
//! fails the commit, since catch-up from the store reaches it.

use crate::toys::Declares as _;
use std::convert::Infallible;
use std::sync::Mutex;

use angzarr_ports::memory::MemoryStore;

use crate::testing::Ready as _;
use crate::toys::{
    at, command, cover, opened, pages, registry, Account, AccountCmd, Bookkeeping, Edit as _,
};
use crate::v1::{Cover, EventPage};
use crate::{Kernel, MemoryDeadLetters, Payload as _};

/// A broker that records what it is given, and whether the store held each
/// page when it was published.
struct Recorder<'s> {
    store: &'s MemoryStore,
    failing: bool,
    published: Mutex<Vec<(Cover, Vec<u64>, bool)>>,
}

impl<'s> Recorder<'s> {
    fn new(store: &'s MemoryStore, failing: bool) -> Recorder<'s> {
        Recorder {
            store,
            failing,
            published: Mutex::default(),
        }
    }

    fn published(&self) -> Vec<(Cover, Vec<u64>, bool)> {
        self.published.lock().unwrap().clone()
    }
}

impl angzarr_bus::Publish for Recorder<'_> {
    type Error = Option<Infallible>;

    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        published: &'a [EventPage],
    ) -> impl std::future::Future<Output = Result<(), Self::Error>> + angzarr_ports::MaybeSend + 'a
    {
        let held = pages(self.store, stream);
        let committed = published.iter().all(|page| held.contains(page));
        let sequences = published.iter().map(|page| page.plain_sequence()).collect();
        (self.published.lock().unwrap()).push((stream.clone(), sequences, committed));
        std::future::ready(match self.failing {
            true => Err(None),
            false => Ok(()),
        })
    }
}

fn deposit() -> crate::v1::CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(5).to_any()).id(7)
}

fn ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    }
}

#[test]
fn every_step_is_published_after_its_commit_in_commit_order() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let recorder = Recorder::new(&store, false);
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log).publish_to(&recorder);
    let account_head = pages(&store, &cover("account", 1)).len() as u64;
    kernel
        .handle::<Account, _>(&store, deposit(), &at(30))
        .ready()
        .unwrap();
    let ledger_head = pages(&store, &ledger()).len() as u64;
    assert_eq!(
        recorder.published(),
        [
            (cover("account", 1), vec![account_head], true),
            (ledger(), vec![ledger_head - 1], true),
        ],
        "the command's events, then its policy step's, each once committed"
    );
}

#[test]
fn a_publish_the_broker_refuses_leaves_the_commit_standing() {
    let registry = registry();
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 0);
    let recorder = Recorder::new(&store, true);
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log).publish_to(&recorder);
    let before = pages(&store, &cover("account", 1)).len();
    let handled = kernel
        .handle::<Account, _>(&store, deposit(), &at(30))
        .ready();
    assert!(handled.is_ok(), "the commit stands");
    assert_eq!(pages(&store, &cover("account", 1)).len(), before + 1);
    assert_eq!(recorder.published().len(), 1, "published, and refused");
}
