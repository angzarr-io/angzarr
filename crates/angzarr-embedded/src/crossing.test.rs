//! A store crossing proto generations (decision 14.130, ruling A17): the
//! export angzarr `82f01b8` wrote of a small synthetic store
//! (`fixtures/schema-1`, its PROVENANCE says how), imported by this build
//! and folded by this kernel, gives the fold the older build's kernel gave
//! of the source, stream by stream.

use crate::Settings;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{EventStore, Imported, StreamRef};
use angzarr_store_transfer::generations::{LeftOut, Omission};
use angzarr_store_transfer::{compare_digests, descriptor_pool, import, write_digest, Digested};
use std::sync::Arc;

use crate::toys::{registry, Account};
use crate::Kernel;

const EXPORT: &[u8] = include_bytes!("../fixtures/schema-1/every-kind.jsonl");
const DIGEST: &[u8] = include_bytes!("../fixtures/schema-1/every-kind.digest.jsonl");
const APP: &[u8] = include_bytes!("../fixtures/schema-1/app.binpb");

/// WHY: ctxloom's store was written by 82f01b8, which this build cannot
/// open; the crossing is an export there and an import here. Every row
/// must land where it was, what has no counterpart must be named and left
/// out, and every aggregate must fold to the state it had: the purged
/// stream from its tombstone, the edition through main below its fork.
#[tokio::test]
async fn a_store_exported_at_82f01b8_imports_and_folds_as_it_did_there() {
    let pool = descriptor_pool(&[APP]).unwrap();
    let store = MemoryStore::new();
    let report = import(&store, &pool, EXPORT).await.unwrap();
    assert_eq!(
        (report.from, report.applied.as_slice()),
        (1, &[1, 2, 3, 4, 5, 6, 7][..])
    );
    assert_eq!(
        report.imported,
        Imported {
            streams: 3,
            pages: 8,
            snapshots: 1,
            positions: 2,
            reactor_states: 0,
            dead_letters: 3,
            suspensions: 0,
        }
    );
    let left_out = |line, why| LeftOut { line, why };
    assert_eq!(
        report.left_out,
        [
            left_out(9, Omission::EditionRemoval),
            left_out(11, Omission::RejectedFact),
            left_out(13, Omission::ReactionFact),
        ]
    );

    let mut root = [0x0a; 16];
    root[15] = 2;
    let purged = StreamRef::main("account", angzarr_ports::Uuid::from_bytes(root));
    let read = store.read(purged, 0, None).await.unwrap().pages;
    assert!(
        angzarr_ports::tombstone::is(&read[0]),
        "the tombstone, as the spec's: {read:?}"
    );

    let registry = Arc::new(registry());
    let folded = Kernel::new(Settings::new(registry.clone()))
        .fold_digest::<Account, _>(&store)
        .await
        .unwrap();
    let digested: Vec<Digested> = (folded.into_iter())
        .map(|f| Digested {
            cover: f.cover,
            head: f.head,
            state: f.state,
        })
        .collect();
    let mut digest = Vec::new();
    write_digest(&digested, &pool, &mut digest).unwrap();
    let verdict = compare_digests(DIGEST, 1, digest.as_slice(), &pool).unwrap();
    assert_eq!(verdict.equal.len(), 3, "{verdict:?}");
    assert!(verdict.all_equal(), "{verdict:?}");
}
