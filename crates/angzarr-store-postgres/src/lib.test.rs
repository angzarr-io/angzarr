//! The crate's shape: a leaf, beside angzarr-store-sqlite.

/// The Postgres store is the distributed runtime's: it depends on
/// angzarr-ports and SQL, and on no crate of angzarr-embedded, so the
/// distributed runtime takes it without the in-process one.
#[test]
fn a_store_depends_on_nothing_of_angzarr_embedded() {
    let manifest = include_str!("../Cargo.toml");
    let dependencies: Vec<&str> = manifest
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with('#') && !line.starts_with('['))
        .filter_map(|line| line.split_once('=').map(|(name, _)| name.trim()))
        .collect();
    let ours: Vec<&&str> = dependencies
        .iter()
        .filter(|name| name.starts_with("angzarr-embedded"))
        .collect();
    assert!(ours.is_empty(), "depends on {ours:?}");
    assert!(dependencies.contains(&"angzarr-ports"));
}

/// The migration's tombstone column finds a purge's tombstone by its type
/// URL in the stored page: the text it searches for is the one the
/// tombstone's `Any` carries, or a purge would keep the events after it.
#[cfg(feature = "purge")]
#[test]
fn the_tombstone_column_searches_for_the_tombstones_type_url() {
    let schema = include_str!("../migrations/postgres/0001_schema.sql");
    use prost::Name;
    let url = angzarr_ports::tombstone::StreamClosed::type_url();
    let suffix = url.rsplit_once('/').map_or(url.as_str(), |(_, name)| name);
    assert!(
        schema.contains(&format!("'/{suffix}'::bytea")),
        "the migration searches pages for /{suffix}"
    );
}
