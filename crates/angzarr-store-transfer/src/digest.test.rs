//! The digest's own steps.

use super::*;

/// WHY: a digest is stepped as its export is; a version added to the
/// export without the digest's step would leave old digests unreadable,
/// so the digest's chain is built from the same oldest to the same
/// current version.
#[test]
fn the_digest_registry_runs_as_the_exports_does() {
    let digests = registry();
    let exports = generations::registry();
    assert_eq!(
        (digests.oldest(), digests.current()),
        (exports.oldest(), exports.current())
    );
}

/// WHY: the one change a digest line sees between versions is the cover's
/// `domain`, which version 3 calls `aggregate`; the head and the state
/// (an application's payload) pass untouched.
#[test]
fn a_version_1_digest_line_is_stepped_to_name_its_aggregate() {
    let line = serde_json::json!({"cover": {"domain": "tasks"}, "head": "2",
        "state": {"@type": "/app.v1.State", "domain": "kept"}});
    let digest = parsed::<v1::Cover>(&[(1, line)]).unwrap();
    let current = registry().migrate_from(digest, 1).unwrap().object;
    let record = &current.lines[0].record;
    assert_eq!(record.cover.aggregate, "tasks");
    assert_eq!(record.head, Count(2));
    assert_eq!(
        record.state.as_ref().unwrap()["domain"],
        "kept",
        "a payload's field is the application's"
    );
}
