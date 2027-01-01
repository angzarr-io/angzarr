//! The ports' conformance suite on Postgres: every section of the ports the store
//! implements, each check on a database of its own. Not run: `watch`,
//! `shared_handles_watch`, `dead_letters_watch` and `import_watch`, `backup`,
//! `migrate_on_open_backup` (the store has neither port), `migrate_on_open` (an
//! open never migrates: `migrations.rs` holds its refusal) and `migrate_to` (no
//! migration of the set has a down), and `callers_time` (the server has a clock: `races.rs`
//! holds the store to it). The sections of rows that others reach are in `underfoot.rs`,
//! `races_delete` in `races.rs`.

use crate::server::{pair, sharing, store};

/// A section of `store_contract!` in a module of its name, over what `$f` makes.
macro_rules! sections {
    ($f:expr; $($section:ident)+) => {$(
        mod $section {
            use super::*;
            angzarr_ports::store_contract!($section, #[tokio::test], $f);
        }
    )+};
}

/// The same of `runtime_store_contract!`.
macro_rules! runtime_sections {
    ($f:expr; $($section:ident)+) => {$(
        mod $section {
            use super::*;
            angzarr_ports::runtime_store_contract!($section, #[tokio::test], $f);
        }
    )+};
}

pub(crate) use {runtime_sections, sections};

sections!(store().await;
    base read_one_handle notify follow follow_letters follow_import until_time
    list_streams processed dead_letters export export_dead_letters export_every_kind
    import export_import migrations buffer buffer_export_import
);
sections!(pair().await; shared_handles shared_handles_read shared_handles_export);
sections!(pair().await; shared_handles_buffer);
sections!(sharing().await; shared_handles_notify);

#[cfg(feature = "delete")]
sections!(store().await;
    delete read_one_handle_delete follow_delete list_streams_delete processed_delete
    dead_letters_delete
);
#[cfg(feature = "delete")]
sections!(pair().await; shared_handles_read_delete);

#[cfg(not(feature = "delete"))]
sections!(store().await; delete_not_enabled);

/// The runtime's operational state.
mod runtime {
    use super::*;

    mod base {
        use super::*;
        angzarr_ports::runtime_store_contract!(#[tokio::test], store().await);
    }
    runtime_sections!(store().await; export import follow counted counted_import);
    runtime_sections!(pair().await; shared_handles);

    #[cfg(feature = "delete")]
    runtime_sections!(store().await; counted_delete);
}
