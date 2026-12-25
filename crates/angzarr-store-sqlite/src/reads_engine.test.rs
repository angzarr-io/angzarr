//! The read engine (angzarr-reads) over a SQLite store: its listing of
//! the streams, run on the real store, not on the in-memory one alone.

use angzarr_ports::angzarr_proto::v1::{Cover, Uuid};
use angzarr_ports::contract::{append, edition_stream, main_stream, page};
use angzarr_reads::Reads;

use crate::test_database::open_in_memory;
use crate::SqliteStore;

fn cover(aggregate: &str, n: u8, edition: Option<&str>) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid {
            value: vec![n; 16].into(),
        }),
        edition: edition.map(str::to_string),
    }
}

/// A store with `player` 1 holding two events on main.
async fn player() -> Reads<SqliteStore> {
    let store = open_in_memory().await.unwrap();
    append(
        &store,
        main_stream("player", 1),
        0,
        &[page(0, 1), page(1, 1)],
    )
    .await
    .unwrap();
    Reads::new(store)
}

/// Why: ListStreams names a stream by its whole key: main's and each
/// edition's of the same root, each with its head (decision 14.166).
#[tokio::test]
async fn list_streams_names_each_edition_stream_beside_main() {
    let reads = player().await;
    append(
        reads.store(),
        edition_stream("player", 1, "x"),
        0,
        &[page(0, 1)],
    )
    .await
    .unwrap();
    assert_eq!(
        reads.list_streams(None).await.unwrap(),
        [
            (cover("player", 1, None), 2),
            (cover("player", 1, Some("x")), 1)
        ]
    );
}

/// Why: ListStreams' aggregate filter (decision 14.128) answers that aggregate's
/// streams alone, every timeline's.
#[tokio::test]
async fn list_streams_for_a_domain_names_only_its_streams() {
    let reads = player().await;
    append(reads.store(), main_stream("order", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(
        reads.store(),
        edition_stream("player", 1, "x"),
        0,
        &[page(0, 1)],
    )
    .await
    .unwrap();
    assert_eq!(
        reads.list_streams(Some("player")).await.unwrap(),
        [
            (cover("player", 1, None), 2),
            (cover("player", 1, Some("x")), 1)
        ]
    );
    assert_eq!(
        reads.list_streams(Some("order")).await.unwrap(),
        [(cover("order", 1, None), 1)]
    );
}
