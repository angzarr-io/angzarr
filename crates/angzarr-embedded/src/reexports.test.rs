//! The crates angzarr-embedded re-exports at its root, so an application
//! pins none of them itself and names each through it: the very crates the
//! kernel is built on, not copies.

#[test]
fn angzarr_proto_is_the_kernels_own() {
    let _: Option<::angzarr_embedded::angzarr_proto::v1::Cover> = None::<angzarr_proto::v1::Cover>;
    let _: Option<::angzarr_embedded::angzarr_proto::v1::Cover> =
        None::<::angzarr_embedded::v1::Cover>;
}

#[test]
fn angzarr_ports_and_angzarr_diagnostic_are_the_kernels_own() {
    let _: Option<::angzarr_embedded::angzarr_ports::StoreError> =
        None::<::angzarr_embedded::StoreError>;
    assert_eq!(
        ::angzarr_embedded::angzarr_ports::EN_US,
        angzarr_ports::EN_US
    );
    let _: Option<Box<dyn ::angzarr_embedded::coded_diagnostic::Diagnostic>> =
        None::<Box<dyn coded_diagnostic::Diagnostic>>;
}

#[test]
fn the_types_of_payloads_and_of_time_are_the_kernels_own() {
    let _: Option<::angzarr_embedded::Any> = None::<angzarr_proto::Any>;
    let _: Option<::angzarr_embedded::Timestamp> = None::<angzarr_proto::time::Timestamp>;
    let _: Option<::angzarr_embedded::SignedDuration> = None::<angzarr_proto::time::SignedDuration>;
}

/// With the `sqlite` feature (on in this crate's tests).
#[test]
fn angzarr_store_sqlite_is_the_workspaces_own() {
    let _: Option<::angzarr_embedded::angzarr_store_sqlite::SqliteStore> =
        None::<angzarr_store_sqlite::SqliteStore>;
    assert_eq!(
        ::angzarr_embedded::angzarr_store_sqlite::EN_US,
        angzarr_store_sqlite::EN_US
    );
}

/// Why: a component written by hand names its service's trait, its error,
/// its future and its deadline, and an application should find all four at
/// the root rather than know which crate generates them.
#[test]
fn a_components_service_is_named_from_the_root() {
    fn same(service: &dyn ::angzarr_embedded::ProjectorService) {
        let _: &dyn angzarr_router::cpb::ProjectorService = service;
    }
    let _ = same;
    let _: Option<::angzarr_embedded::CodedError> = None::<angzarr_proto::CodedError>;
    let _: ::angzarr_embedded::Deadline = angzarr_router::Deadline::NONE;
    let _: Option<::angzarr_embedded::BoxFuture<'_, ()>> =
        None::<angzarr_router::send::BoxFuture<'_, ()>>;
}
