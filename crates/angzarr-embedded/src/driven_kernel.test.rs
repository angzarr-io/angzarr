//! The fixture's own proof: a call through it returns with every
//! reaction run, as an App given no bus runs them (decision 14.171).

use super::*;
use crate::testing::{MemoryStore, Samples};
use crate::toys::prelude::*;
use crate::toys::{command, cover, Account, AccountCmd, Bookkeeping, Edit as _};
use crate::{Payload as _, Registry};

/// The toys' aggregates with bookkeeping, account to ledger.
fn bookkeeping() -> Registry {
    let mut registry = crate::toys::registry();
    registry.declared_policy(Bookkeeping).unwrap();
    registry
}

/// The events on the ledger.
fn ledger(store: &MemoryStore) -> usize {
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    };
    crate::toys::pages(store, &ledger).len()
}

/// Why: the fixture stands for the sync inline App; were its drive not
/// run, no policy would step and every test built on it would test
/// nothing of the bus. An account opened through it has bookkeeping's
/// entry on the ledger when the call returns, and a drive after finds
/// nothing more owed.
#[tokio::test]
async fn a_call_through_it_returns_with_its_reactions_run() {
    let (store, registry) = (MemoryStore::new(), bookkeeping());
    let driven = Driven::new(Kernel::new(&registry));
    let mut samples = Samples::starting_at(10);
    let book = command(cover("account", 1), AccountCmd::Open.to_any()).id(1);
    let sampled = samples.next_sample();
    let answer = driven.handle::<Account, _>(&store, book, &sampled);
    answer.await.expect("handled");
    assert_eq!(ledger(&store), 1, "the policy ran");
    driven.drive(&store, None, None).await.expect("driven");
    assert_eq!(ledger(&store), 1, "nothing owed");
}
