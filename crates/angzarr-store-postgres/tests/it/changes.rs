//! The change feed's contract on Postgres: one database a fixture's
//! handles share (each over a pool of its own, as processes are), another
//! database for another store, a reopen as a new pool over the same one.

use angzarr_ports::contract::changes::ChangesFixture;
use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::{EventStore, Write};
use angzarr_store_postgres::{PostgresStore, Settings};

use crate::server::{server, Server};

/// How many changes the fixture's feed keeps: small, so `expire` ages it
/// with a few hundred commits, and above what any other check commits
/// between a cursor and its read.
const KEPT: u64 = 256;

/// A database of a server of its own, and the settings its stores keep.
pub struct Feed {
    server: Server,
    database: String,
}

impl Feed {
    pub async fn new() -> Feed {
        let server = server().await;
        let database = server.database().await;
        Feed { server, database }
    }

    fn settings() -> Settings {
        Settings {
            changes_kept: KEPT,
            ..Settings::default()
        }
    }
}

impl ChangesFixture for Feed {
    type Store = PostgresStore;

    async fn handle(&self) -> PostgresStore {
        self.server.open(&self.database, Feed::settings()).await
    }

    async fn another(&self) -> PostgresStore {
        let other = self.server.database().await;
        self.server.open(&other, Feed::settings()).await
    }

    /// More commits than the feed keeps, each touching a stream of its
    /// own: the feed forgets what came before them.
    async fn expire(&self) {
        let store = self.handle().await;
        let aging = main_stream("aging", 250);
        for sequence in 0..KEPT + KEPT / 4 {
            store
                .write(Write::append(
                    "aging",
                    aging,
                    sequence,
                    &[page(sequence, 250)],
                ))
                .await
                .expect("an aging write lands");
        }
    }

    async fn reopen(&self) -> PostgresStore {
        self.handle().await
    }
}

angzarr_ports::changes_contract!(#[tokio::test], Feed::new().await);
angzarr_ports::changes_contract!(retention, #[tokio::test], Feed::new().await);
angzarr_ports::changes_contract!(editions, #[tokio::test], Feed::new().await);

#[cfg(feature = "purge")]
mod purge {
    use super::Feed;
    angzarr_ports::changes_contract!(purge, #[tokio::test], Feed::new().await);
}
