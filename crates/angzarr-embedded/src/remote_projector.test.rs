//! The kernel's remote projector: a projector whose fold runs elsewhere is
//! handed the committed books at the projector step, like any projector, and
//! nothing else (no snapshot, no other domain, no refused commit).

use std::sync::{Arc, Mutex};

use angzarr_bus::RemoteProjector;

use crate::toys::prelude::*;
use crate::toys::{at, command, cover, opened, registry, Account, AccountCmd, Edit};
use crate::v1::EventBook;
use crate::Payload as _;

/// A remote projector's writer half that keeps what it was handed.
#[derive(Clone, Default)]
struct Tap {
    books: Arc<Mutex<Vec<EventBook>>>,
}

impl RemoteProjector for Tap {
    fn name(&self) -> &str {
        "tap"
    }

    fn publish(&self, book: &EventBook) {
        self.books.lock().unwrap().push(book.clone());
    }
}

fn deposit(store: &MemoryStore, registry: &crate::Registry, n: u128, id: u128, cents: i64) {
    crate::toys::handle::<Account>(
        store,
        registry,
        command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(id),
        &at(20 + id as i64),
    )
    .unwrap();
}

/// Why: the point of a remote projector. Each committed book reaches it at
/// the projector step, in commit order per stream, whole, with no snapshot:
/// a subscriber folds the events it is sent and nothing else.
#[test]
fn a_remote_projector_is_handed_each_committed_book_in_commit_order() {
    let mut registry = registry();
    let tap = Tap::default();
    registry
        .remote_projector(&["account"], tap.clone())
        .unwrap();
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    deposit(&store, &registry, 1, 2, 3);
    deposit(&store, &registry, 1, 3, 4);

    let books = tap.books.lock().unwrap().clone();
    let sequences: Vec<u64> = books
        .iter()
        .flat_map(|book| book.pages.iter().map(|page| page.sequence))
        .collect();
    let head = store
        .read(crate::toys::sref(&cover("account", 1)), 0, None)
        .ready()
        .unwrap()
        .next_sequence;
    assert_eq!(
        sequences,
        (0..head).collect::<Vec<u64>>(),
        "every event once, in order"
    );
    assert!(head >= 3, "the opening and the two deposits");
    assert!(books.iter().all(|book| book.snapshot.is_none()));
    assert!(books
        .iter()
        .all(|book| book.cover.as_ref().is_some_and(|c| c.domain == "account")));
}

/// Why: a remote projector has sources like any projector: another
/// domain's commits are not sent to it.
#[test]
fn a_remote_projector_is_handed_only_its_sources() {
    let mut registry = registry();
    registry.policy(crate::toys::Bookkeeping).unwrap();
    let tap = Tap::default();
    registry.remote_projector(&["ledger"], tap.clone()).unwrap();
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    let books = tap.books.lock().unwrap().clone();
    assert!(books
        .iter()
        .all(|book| book.cover.as_ref().is_some_and(|c| c.domain == "ledger")));
}

/// Why: a projector's name is its identity (its subscribers' positions):
/// a second of the name, or one with no source, is refused as any
/// projector's registration is.
#[test]
fn a_remote_projector_is_refused_as_any_projector_is() {
    let mut registry = registry();
    registry
        .remote_projector(&["account"], Tap::default())
        .unwrap();
    assert!(registry
        .remote_projector(&["account"], Tap::default())
        .is_err());
    assert!(registry.remote_projector(&[], Tap::default()).is_err());
}

/// Why: the registry names a remote projector by the writer half's own
/// name (it is the projector's position key and its refusal of a duplicate),
/// so the catalog must list that name and no other.
#[test]
fn a_remote_projector_is_registered_under_its_own_name() {
    let mut registry = registry();
    registry
        .remote_projector(&["account"], Tap::default())
        .unwrap();
    assert!(registry
        .catalog()
        .projector_names()
        .any(|name| name == "tap"));
    assert_eq!(registry.projectors().len(), 1);
    assert_eq!(registry.projectors()[0].handler.name(), "tap");
}
