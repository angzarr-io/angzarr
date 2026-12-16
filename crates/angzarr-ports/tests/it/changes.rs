//! The change feed's conformance checks, run against every implementation in
//! this crate: the in-memory store, and the fault-injecting wrapper
//! forwarding to it. (SQLite runs the same checks in
//! its own crate.)

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory", feature = "faulty")))]
compile_error!(
    "the change feed's tests need the `contract`, `memory` and `faulty` features: run `just test`"
);

use angzarr_ports::contract::changes::ChangesFixture;
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;

/// How many touches a [`MemoryStore`] keeps: expiring a feed is touching more.
const KEPT: u8 = 255;

async fn age(store: &MemoryStore) {
    use angzarr_ports::contract::{main_stream, page};
    use angzarr_ports::{EventStore, Write};
    // One stream written over and over: each write is a touch of the feed.
    let stream = main_stream("aging", 1);
    for sequence in 0..=65_536u64 {
        let pages = [page(sequence, KEPT)];
        store
            .write(Write::append(stream.aggregate, stream, sequence, &pages))
            .await
            .expect("the events land");
    }
}

/// An in-memory store: its handles are clones.
#[derive(Default)]
struct Memory {
    store: MemoryStore,
}

impl ChangesFixture for Memory {
    type Store = MemoryStore;

    async fn handle(&self) -> MemoryStore {
        self.store.clone()
    }

    async fn another(&self) -> MemoryStore {
        MemoryStore::new()
    }

    async fn expire(&self) {
        age(&self.store).await;
    }

    /// No persistence: a restart leaves a new, empty store.
    async fn reopen(&self) -> MemoryStore {
        MemoryStore::new()
    }
}

mod memory {
    use super::Memory;
    angzarr_ports::changes_contract!(#[tokio::test], Memory::default());
    angzarr_ports::changes_contract!(retention, #[tokio::test], Memory::default());
    #[cfg(feature = "purge")]
    angzarr_ports::changes_contract!(purge, #[tokio::test], Memory::default());
    angzarr_ports::changes_contract!(editions, #[tokio::test], Memory::default());
}

/// A fault-injecting wrapper over a memory store: forwarding, no fault.
#[derive(Default)]
struct Faulty {
    store: FaultyStore<MemoryStore>,
}

impl ChangesFixture for Faulty {
    type Store = FaultyStore<MemoryStore>;

    async fn handle(&self) -> FaultyStore<MemoryStore> {
        self.store.clone()
    }

    async fn another(&self) -> FaultyStore<MemoryStore> {
        FaultyStore::new(MemoryStore::new())
    }

    async fn expire(&self) {
        age(self.store.inner()).await;
    }

    /// No persistence: a restart leaves a new, empty store.
    async fn reopen(&self) -> FaultyStore<MemoryStore> {
        FaultyStore::new(MemoryStore::new())
    }
}

/// A memory store shared behind an `Arc`, as a host shares one store
/// between its calls and its bus: the feed is the store's own, through
/// every handle.
#[derive(Default)]
struct Shared {
    store: std::sync::Arc<MemoryStore>,
}

impl ChangesFixture for Shared {
    type Store = std::sync::Arc<MemoryStore>;

    async fn handle(&self) -> std::sync::Arc<MemoryStore> {
        self.store.clone()
    }

    async fn another(&self) -> std::sync::Arc<MemoryStore> {
        std::sync::Arc::new(MemoryStore::new())
    }

    async fn expire(&self) {
        age(&self.store).await;
    }

    /// No persistence: a restart leaves a new, empty store.
    async fn reopen(&self) -> std::sync::Arc<MemoryStore> {
        std::sync::Arc::new(MemoryStore::new())
    }
}

/// Why: `Arc<T>` is the feed of the `T` it shares, every call forwarded:
/// the feed's own contract, run through the handle, fails a forwarding
/// that answers anything else.
mod shared {
    use super::Shared;
    angzarr_ports::changes_contract!(#[tokio::test], Shared::default());
    angzarr_ports::changes_contract!(retention, #[tokio::test], Shared::default());
    #[cfg(feature = "purge")]
    angzarr_ports::changes_contract!(purge, #[tokio::test], Shared::default());
}

mod faulty {
    use super::Faulty;
    angzarr_ports::changes_contract!(#[tokio::test], Faulty::default());
    angzarr_ports::changes_contract!(retention, #[tokio::test], Faulty::default());
    #[cfg(feature = "purge")]
    angzarr_ports::changes_contract!(purge, #[tokio::test], Faulty::default());
}

#[tokio::test]
async fn a_faulty_store_can_fail_the_feed_and_make_it_overflow() {
    use angzarr_ports::{Changed, Changes};
    let faulty = FaultyStore::new(MemoryStore::default());
    let cursor = faulty.changes_cursor().await.unwrap();
    faulty.fail_changes(1);
    assert!(
        faulty.changed_since(&cursor, 10).await.is_err(),
        "the next call fails"
    );
    assert!(
        matches!(
            faulty.changed_since(&cursor, 10).await,
            Ok(Changed::Streams { .. })
        ),
        "and only that one"
    );
    faulty.overflow_changes(2);
    assert!(matches!(
        faulty.changed_since(&cursor, 10).await,
        Ok(Changed::Streams { .. })
    ));
    assert!(
        matches!(
            faulty.changed_since(&cursor, 10).await,
            Ok(Changed::Overflow { .. })
        ),
        "the second from then"
    );
}
