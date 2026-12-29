//! What a store's format is refused as, the same over every SQL store.

use angzarr_ports::angzarr_proto::wire::WireVersion;
use angzarr_ports::{AppliedMigration, Migration, SignedDuration, StoreError, Timestamp};

use super::{all_applied, pending, stamped, unchanged};

const CURRENT: u8 = WireVersion::CURRENT.0;

fn migration(version: u64) -> Migration {
    Migration {
        version,
        description: "x".to_string(),
        checksum: vec![1],
        reversible: false,
    }
}

fn applied(version: u64) -> AppliedMigration {
    AppliedMigration {
        version,
        description: "x".to_string(),
        checksum: vec![1],
        success: true,
        installed_on: Timestamp::UNIX_EPOCH,
        execution_time: SignedDuration::ZERO,
    }
}

/// Why (decision 14.164): a store that is behind its build is refused at open with the
/// port's own variant, no retry mending it, and an operator is told how many are to
/// come: those of the set, whose versions may skip.
#[test]
fn migrations_pending_are_refused_naming_how_many() {
    let build = [1, 2, 7, 9].map(migration);
    let found = pending(&build, &[1, 2].map(applied));
    assert_eq!(found, Ok(2));
    let refused = all_applied(2);
    assert_eq!(refused, Err(StoreError::MigrationsPending { pending: 2 }));
    assert_eq!(pending(&build, &[1, 2, 7, 9].map(applied)), Ok(0));
    assert_eq!(all_applied(0), Ok(()));
}

/// Why: a row of a package that this build does not know would be misread, so the
/// store is refused whole before one is read, whatever its number; one that notes no
/// format may hold any.
#[test]
fn a_store_of_a_newer_wire_package_or_of_none_is_refused() {
    let build = CURRENT;
    assert_eq!(stamped(Some(build.into())), Ok(()));
    assert_eq!(stamped(None), Err(StoreError::WireUnrecognised));
    for (newest, stamped_as) in [(i64::from(build) + 1, build + 1), (1000, u8::MAX)] {
        let stamped_as = StoreError::WireNewerThanBuild {
            stamped: stamped_as,
            build,
        };
        assert_eq!(stamped(Some(newest)), Err(stamped_as));
    }
}

/// Why: a process that is still up when a newer one migrates its store would write in
/// the old format, so its next write is refused, by the ledger or by the stamp.
#[test]
fn a_write_to_a_store_brought_to_a_newer_format_is_refused() {
    let current = Some(i64::from(CURRENT));
    let next = Some(i64::from(CURRENT) + 1);
    let changed = Err(StoreError::FormatChanged);
    assert_eq!(unchanged(Some(9), current, 9), Ok(()));
    assert_eq!(unchanged(None, None, 9), Ok(()));
    assert_eq!(unchanged(Some(10), current, 9), changed);
    assert_eq!(unchanged(Some(9), next, 9), changed);
}
