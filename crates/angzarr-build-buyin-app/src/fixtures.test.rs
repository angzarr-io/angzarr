//! What the tests share: roots, streams and the store the kernel runs on
//! in memory.

use angzarr_embedded::testing::{MemoryStore, block_on_ready};
use angzarr_embedded::v1::{Cover, EventPage, Uuid};
use angzarr_embedded::{EventStore, StreamRef, Timestamp};

/// The store the kernel runs on in these tests: angzarr-ports' in memory.
pub type Mem = MemoryStore;

/// The `n`th root.
pub fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

pub fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// The stream of `aggregate` at `root`.
pub fn cover_of(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// The stored pages of the stream at `cover`; none when it has none.
pub fn pages(store: &Mem, cover: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(cover).unwrap();
    block_on_ready(store.read(stream, 0, None)).unwrap().pages
}
