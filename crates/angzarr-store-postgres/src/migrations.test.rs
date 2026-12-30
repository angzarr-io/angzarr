//! The build's migration set and its ledger, as the port has them.

use super::{applied, build, MIGRATOR};

/// Each migration shipped, pinned at its bytes: one edited after it
/// shipped breaks every database that applied it, which then refuses to
/// open (`angzarr-ports-store-migration-changed`). A file added without a
/// pin fails too, so a new migration's pin is written with it, and a
/// pinned file gone from the build fails, since databases have applied it.
#[test]
fn every_shipped_migration_is_pinned_at_its_bytes() {
    let built: Vec<(String, String)> = MIGRATOR
        .iter()
        .map(|m| {
            let name = format!("{:04}_{}.sql", m.version, m.description.replace(' ', "_"));
            (
                name,
                m.checksum.iter().map(|b| format!("{b:02x}")).collect(),
            )
        })
        .collect();
    let pinned: Vec<(String, String)> = PINNED
        .iter()
        .map(|(name, sum)| (name.to_string(), sum.to_string()))
        .collect();
    assert_eq!(
        built, pinned,
        "a shipped migration is never edited: write the change as a new migration after \
         the last, and pin it here (its checksum is `sha384sum`'s)"
    );
}

/// Every migration shipped, with its sha384 checksum.
const PINNED: &[(&str, &str)] = &[("0001_schema.sql", "01245a8ae974f7094452938509acf95bfb2439b64b2f5251b3d1435dcab7a2ee98dbc4a06c1faade74eaa38c4c778350"), ("0002_event_outbox.sql", "891894313f14128e30c4962d39cb201fec3a0d0985f8a589fe8db4b80fbac682fa871786b60786dbeffa102624cbd814"), ("0003_letters_behind.sql", "4f9bcd7edaa3aac38dc63b0ca30eced843406b8c4fbe29034764d1c6d250e81f0879626ef1afdfa8741968bc44277022"), ("0004_reactor_starts.sql", "3158ee57c8785a54d833a9443ba10edcecd090a0bcf9dc67d43c26f37715378672b058db8460958ef1cc3f4211171e87"), ("0005_compensations.sql", "bc1fa33a724c368accd014955b415a12c4ed0c2af35362f67a6241219971602acba4608ecac88dfe8afdf07689239a2d"), ("0006_ingest_buffer.sql", "9469131bc537f75db6bb691218724e202128bc978d0fc15bd5bde2afe4be455bfd3805f70dcfd58c5a2922fa10bc3697")];

/// No migration has a down: an undo is refused as irreversible, never
/// attempted.
#[test]
fn no_migration_is_reversible() {
    assert!(build().iter().all(|m| !m.reversible));
    assert!(!build().is_empty());
}

/// The ledger's install time, stored as microseconds since the epoch,
/// reaches the port as a timestamp of the same instant, before the epoch
/// included.
#[test]
fn a_ledger_rows_install_time_is_its_instant() {
    let row = applied((1, "schema".to_string(), 1_500_001, true, vec![1], 7));
    assert_eq!(row.installed_on.as_nanosecond(), 1_500_001_000);
    assert_eq!(row.execution_time.as_nanos(), 7);
    let before = applied((1, "schema".to_string(), -1, true, vec![1], -5));
    assert_eq!(before.installed_on.as_nanosecond(), -1_000);
    assert_eq!(before.execution_time.as_nanos(), 0);
}
