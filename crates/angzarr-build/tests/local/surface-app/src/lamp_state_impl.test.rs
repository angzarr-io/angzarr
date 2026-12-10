//! The lamp keeps its interface's `snapshot` and `restore`: it takes no
//! snapshots, and refuses one.

use angzarr_embedded::coded_diagnostic::{Diagnostic as _, Report};
use angzarr_embedded::v1::{Sequence, Snapshot};
use angzarr_embedded::{KernelError, NotSnapshotted, State, Stream, pack};

use crate::adapters;
use crate::domain::*;
use crate::fixtures::*;
use crate::wire;

/// An implementation keeping its interface's defaults takes no snapshot:
/// every load replays. Its state is registered as its anchor all the
/// same.
#[test]
fn an_implementation_keeping_the_defaults_takes_no_snapshot() {
    let registry = registry();
    let mut lamp = stream::<adapters::LampState>();

    let on = run(&mut lamp, &registry, 1, any(SwitchOn {}));

    assert_eq!(on, Ok(vec![any(SwitchedOn {})]));
    assert!(lamp.snapshot(&registry).is_none());
    assert_eq!(State::snapshot(lamp.state()), None);
    assert_eq!(
        registry.catalog().state("lamp").map(|s| s.type_name),
        Some("surface.v1.LampState".to_string())
    );
}

/// The default restore refuses a snapshot, naming the anchor, so a stream
/// holding one (an earlier build offered it) does not resume from it: the
/// snapshot is unreadable.
#[test]
fn the_default_restore_refuses_a_snapshot() {
    let registry = registry();
    let refused = State::restore(
        &mut adapters::LampState::default(),
        wire::LampState { on: true },
    );
    assert_eq!(
        refused,
        Err(Report::of(&NotSnapshotted {
            anchor: "surface.v1.LampState".to_string()
        }))
    );
    assert_eq!(
        refused.unwrap_err().code(),
        "angzarr-embedded-not-snapshotted"
    );

    let snapshot = Snapshot {
        sequence: Some(Sequence::at(0)),
        state: Some(pack(&wire::LampState { on: true })),
        rules_version: env!("CARGO_PKG_VERSION").to_string(),
    };
    let cover = stream::<adapters::LampState>().cover().clone();
    let resumed = Stream::<adapters::LampState>::resume(cover, &snapshot, None, &[], &registry);
    assert!(
        matches!(resumed, Err(KernelError::Unreadable { .. })),
        "{:?}",
        resumed.err()
    );
}
