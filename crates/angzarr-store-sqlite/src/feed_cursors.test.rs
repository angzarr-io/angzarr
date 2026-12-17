//! The SQLite store's feed cursors (migration 0015, table `feed_cursors`)
//! held to angzarr-ports' feed cursors suite: in memory and on a file, and,
//! on a file, kept across a reopen (the `feed` arm), which is what the
//! bus's restart cursor exists for.

use std::path::PathBuf;

use angzarr_ports::contract::cursors::CursorsFixture;

use super::SqliteStore;
use crate::test_database::{database, open, open_in_memory, Database};

mod in_memory {
    use super::*;
    angzarr_ports::feed_cursors_contract!(#[tokio::test], open_in_memory().await.unwrap());
}

mod on_a_file {
    use super::*;
    angzarr_ports::feed_cursors_contract!(#[tokio::test], open(&database()).await.unwrap());
}

/// One database file, opened again at each handle and reopen.
struct File {
    path: Database,
}

impl File {
    fn at(&self) -> PathBuf {
        self.path.to_path_buf()
    }
}

impl CursorsFixture for File {
    type Store = SqliteStore;

    async fn handle(&self) -> SqliteStore {
        open(&self.at()).await.expect("the database opens")
    }

    async fn reopen(&self) -> SqliteStore {
        self.handle().await
    }
}

mod across_a_reopen {
    use super::*;
    angzarr_ports::feed_cursors_contract!(feed, #[tokio::test], File { path: database() });
}
