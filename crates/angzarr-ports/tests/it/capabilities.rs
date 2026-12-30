//! The shared-handles capability: what a store that is correct only within
//! one process (its handles never see one another's commits) is held to,
//! and what it is not.
//!
//! The fixture is a handle pair whose two handles are INDEPENDENT stores,
//! as a store with per-handle state hands out: nothing one commits is seen
//! by the other. It passes the base section, and fails every check of the
//! `shared_handles` sections. `MemoryStore`, whose handles share one store,
//! passes every section (`tests/it/contract.rs`).

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("the suite runs on MemoryStore: run `just test` (every feature)");

use angzarr_ports::memory::MemoryStore;

/// Two handles that share nothing: a single-process store's idea of a pair.
fn isolated_pair() -> (MemoryStore, MemoryStore) {
    (MemoryStore::new(), MemoryStore::new())
}

/// The base section, named explicitly: it needs no shared handles, so the
/// isolated store's single handle passes it.
mod base_without_the_capability {
    use super::*;
    angzarr_ports::store_contract!(base, #[tokio::test], MemoryStore::new());
}

/// Each isolated handle is correct alone: the one-handle read-unit sections
/// pass on it.
mod one_handle_read_units_pass_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle, #[tokio::test], isolated_pair().0);
}

#[cfg(feature = "delete")]
mod one_handle_read_unit_deletes_pass_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(read_one_handle_delete, #[tokio::test], isolated_pair().1);
}

mod shared_handles_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

mod shared_handles_read_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_read,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

#[cfg(feature = "delete")]
mod shared_handles_read_delete_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_read_delete,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

mod shared_handles_notify_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_notify,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

/// Each isolated handle pushes its own commits: the one-handle `notify`
/// section passes on it.
mod one_handle_notify_passes_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(notify, #[tokio::test], isolated_pair().0);
}

mod shared_handles_watch_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_watch,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

mod shared_handles_export_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_export,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

mod shared_handles_buffer_fails_on_isolated_handles {
    use super::*;
    angzarr_ports::store_contract!(
        shared_handles_buffer,
        #[tokio::test]
        #[should_panic],
        isolated_pair()
    );
}

/// The one-store export sections need no shared handles: an isolated
/// handle passes them.
mod one_handle_export_passes_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(export, #[tokio::test], isolated_pair().0);
}

mod one_handle_export_every_kind_passes_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(export_every_kind, #[tokio::test], isolated_pair().0);
}

mod one_handle_export_dead_letters_passes_on_an_isolated_handle {
    use super::*;
    angzarr_ports::store_contract!(export_dead_letters, #[tokio::test], isolated_pair().0);
}

/// The capability's checks, by name, are the ones the sections run: fifteen
/// with the `delete` feature (two read-unit checks delete), thirteen without.
#[test]
fn the_capability_lists_the_checks_each_flavour_runs() {
    let expected = if cfg!(feature = "delete") { 15 } else { 13 };
    assert_eq!(angzarr_ports::contract::SHARED_HANDLES.len(), expected);
    let mut names = angzarr_ports::contract::SHARED_HANDLES.to_vec();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), expected, "no check twice");
}
