//! On a native target the ports' futures are `Send` (RULED(12): `MaybeSend`
//! is `Send` there): a server spawns a step, generic over the store, onto
//! a multi-threaded runtime: its dedup lookup, then its one write. The
//! spawning compiling is half the test; running it on `MemoryStore` is the
//! other.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("run `just test` (every feature)");

use std::sync::Arc;

use angzarr_ports::contract::{command, main_stream, page};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{EventStore, Mark, PositionKey, PositionStore, Store, StoreError, Write};

/// A step, generic: the dedup lookup, then one write of its events and its
/// position, every await inside one spawned task. Compiles only if every
/// port future is `Send` for any `Send` store.
async fn step<S: Store + 'static>(store: Arc<S>) -> Result<u64, StoreError> {
    tokio::spawn(async move {
        let s = main_stream("ledger", 1);
        let source = main_stream("account", 1);
        assert!(store.find_command(s, command(1)).await?.is_empty());
        let at = store.head(s).await?.next_sequence;
        let positions = [Mark {
            stream: source,
            expected: 0,
            next: 1,
            waiting: None,
        }];
        let pages = [page(at, 1)];
        let written = store
            .write(Write {
                marks: &positions,
                ..Write::append("account-ledger", s, at, &pages)
            })
            .await?;
        Ok(written.next_sequence.expect("an append's next sequence"))
    })
    .await
    .expect("the task ran")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_generic_step_spawns_on_a_multi_threaded_runtime() {
    let store = Arc::new(MemoryStore::new());
    assert_eq!(step(Arc::clone(&store)).await, Ok(1));
    assert_eq!(
        store
            .head(main_stream("ledger", 1))
            .await
            .unwrap()
            .next_sequence,
        1
    );
    let source = main_stream("account", 1);
    assert_eq!(
        store
            .position(PositionKey {
                handler: "account-ledger",
                stream: source,
            })
            .await
            .map(|at| at.next),
        Ok(1)
    );
}

/// A store shared behind an `Arc` answers its drivers' record and its
/// listing of streams through it, as the store itself does (decision
/// 14.68).
#[tokio::test]
async fn a_shared_store_answers_its_record_and_its_listing() {
    use angzarr_ports::{ListStreams, Processed};
    let store = Arc::new(MemoryStore::new());
    let stream = main_stream("account", 1);
    store
        .write(Write::append(stream.aggregate, stream, 0, &[page(0, 1)]))
        .await
        .unwrap();
    let marks = [Mark {
        stream,
        expected: 0,
        next: 1,
        waiting: None,
    }];
    store.write(Write::marks("h", &marks)).await.unwrap();
    assert_eq!(store.processed("h").await, Ok(vec![(stream.to_cover(), 1)]));
    assert_eq!(
        store.list_streams(None).await,
        Ok(vec![(stream.to_cover(), 1)])
    );
}
