//! The ports' conformance suite on Postgres: every section the store's
//! ports imply, each check on a server and database of its own. Not run:
//! `migrate_to`, `migrate_on_open` and `migrate_on_open_backup` (the set
//! has no down migration, and an open never migrates: `migrations.rs`
//! holds the open's refusal), `backup` and `backup_changes` (a backup is
//! the operator's), and `import_keeps_no_runtime_state` (the store keeps
//! the runtime's state).

use crate::server::{pair, sharing, store};

mod base {
    use super::*;
    angzarr_ports::store_contract!(base, #[tokio::test], store().await);
}

mod editions {
    use super::*;
    angzarr_ports::store_contract!(editions, #[tokio::test], store().await);
}

mod read_one_handle {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle, #[tokio::test], store().await);
}

mod read_forks {
    use super::*;
    angzarr_ports::store_contract!(read_forks, #[tokio::test], store().await);
}

mod watch {
    use super::*;
    angzarr_ports::store_contract!(watch, #[tokio::test], store().await);
}

mod notify {
    use super::*;
    angzarr_ports::store_contract!(notify, #[tokio::test], store().await);
}

mod until_time {
    use super::*;
    angzarr_ports::store_contract!(until_time, #[tokio::test], store().await);
}

mod correlation {
    use super::*;
    angzarr_ports::store_contract!(correlation, #[tokio::test], store().await);
}

mod list_streams {
    use super::*;
    angzarr_ports::store_contract!(list_streams, #[tokio::test], store().await);
}

mod processed {
    use super::*;
    angzarr_ports::store_contract!(processed, #[tokio::test], store().await);
}

mod outbox {
    use super::*;
    angzarr_ports::store_contract!(outbox, #[tokio::test], store().await);
}

mod outbox_watch {
    use super::*;
    angzarr_ports::store_contract!(outbox_watch, #[tokio::test], store().await);
}

mod dead_letters {
    use super::*;
    angzarr_ports::store_contract!(dead_letters, #[tokio::test], store().await);
}

mod dead_letters_watch {
    use super::*;
    angzarr_ports::store_contract!(dead_letters_watch, #[tokio::test], store().await);
}

mod export {
    use super::*;
    angzarr_ports::store_contract!(export, #[tokio::test], store().await);
}

mod export_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(export_dead_letters, #[tokio::test], store().await);
}

mod export_every_kind {
    use super::*;
    angzarr_ports::store_contract!(export_every_kind, #[tokio::test], store().await);
}

mod import {
    use super::*;
    angzarr_ports::store_contract!(import, #[tokio::test], store().await);
}

mod import_dead_letters {
    use super::*;
    angzarr_ports::store_contract!(import_dead_letters, #[tokio::test], store().await);
}

mod import_watch {
    use super::*;
    angzarr_ports::store_contract!(import_watch, #[tokio::test], store().await);
}

mod export_import {
    use super::*;
    angzarr_ports::store_contract!(export_import, #[tokio::test], store().await);
}

mod migrations {
    use super::*;
    angzarr_ports::store_contract!(migrations, #[tokio::test], store().await);
}

#[cfg(feature = "purge")]
mod purge {
    use super::*;
    angzarr_ports::store_contract!(purge, #[tokio::test], store().await);
}

#[cfg(feature = "purge")]
mod editions_purge {
    use super::*;
    angzarr_ports::store_contract!(editions_purge, #[tokio::test], store().await);
}

#[cfg(feature = "purge")]
mod read_one_handle_purge {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle_purge, #[tokio::test], store().await);
}

#[cfg(feature = "purge")]
mod processed_purge {
    use super::*;
    angzarr_ports::store_contract!(processed_purge, #[tokio::test], store().await);
}

#[cfg(feature = "purge")]
mod dead_letters_purge {
    use super::*;
    angzarr_ports::store_contract!(dead_letters_purge, #[tokio::test], store().await);
}

#[cfg(not(feature = "purge"))]
mod purge_not_enabled {
    use super::*;
    angzarr_ports::store_contract!(purge_not_enabled, #[tokio::test], store().await);
}

mod shared_handles {
    use super::*;
    angzarr_ports::store_contract!(shared_handles, #[tokio::test], pair().await);
}

mod shared_handles_read {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_read, #[tokio::test], pair().await);
}

mod shared_handles_watch {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_watch, #[tokio::test], pair().await);
}

mod shared_handles_export {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_export, #[tokio::test], pair().await);
}

#[cfg(feature = "purge")]
mod shared_handles_read_purge {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_read_purge, #[tokio::test], pair().await);
}

mod shared_handles_notify {
    use super::*;
    angzarr_ports::store_contract!(shared_handles_notify, #[tokio::test], sharing().await);
}

/// The runtime's operational state, on its own section's checks.
mod runtime {
    use super::*;

    mod one {
        use super::*;
        angzarr_ports::runtime_store_contract!(#[tokio::test], store().await);
    }

    mod shared_handles {
        use super::*;
        angzarr_ports::runtime_store_contract!(shared_handles, #[tokio::test], pair().await);
    }

    mod export {
        use super::*;
        angzarr_ports::runtime_store_contract!(export, #[tokio::test], store().await);
    }

    mod import {
        use super::*;
        angzarr_ports::runtime_store_contract!(import, #[tokio::test], store().await);
    }
}
