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
    let mut lamp = stream::<adapters::Lamp>();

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
        &mut <adapters::Lamp>::default(),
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
    let cover = stream::<adapters::Lamp>().cover().clone();
    let resumed = Stream::<adapters::Lamp>::resume(cover, &snapshot, None, &[], &registry);
    assert!(
        matches!(resumed, Err(KernelError::Unreadable { .. })),
        "{:?}",
        resumed.err()
    );
}

/// A second implementation of the lamp's interface, written beside the
/// first: it records a switch on every time, lit or not.
#[derive(Clone, Debug, Default)]
struct Flickering;

impl Lamp for Flickering {
    fn switch_on(
        &self,
        _cmd: &SwitchOn,
        _ctx: &Context,
    ) -> Result<SwitchOnEmits<Self>, Failed<Unrefusable>> {
        Ok(SwitchedOn {}.into())
    }

    fn apply_switched_on(_state: &mut Self, _event: &SwitchedOn) {}
}

/// The generated adapter is generic over its implementation, its first
/// (`DefaultLamp`) by default (Scheme A): another implementation of the
/// interface registers under the same generated descriptor, through the
/// same adapter, and decides in its place, with no generated code edited.
/// Run twice, the default records the switch once and the other twice.
#[test]
fn another_implementation_registers_through_the_generic_adapter() {
    use angzarr_embedded::GeneratedDescriptors as _;
    let descriptor = || crate::descriptors::DESCRIPTORS.descriptor("lamp").unwrap();
    let mut flickering = angzarr_embedded::Registry::new();
    flickering
        .aggregate::<adapters::Lamp<Flickering>>(
            descriptor(),
            <adapters::Lamp<Flickering>>::default,
        )
        .unwrap();
    let mut other = stream::<adapters::Lamp<Flickering>>();
    let mut first = stream::<adapters::Lamp>();
    let default = registry();
    for n in 1..=2 {
        assert_eq!(
            run(&mut other, &flickering, n, any(SwitchOn {})),
            Ok(vec![any(SwitchedOn {})])
        );
        let recorded = run(&mut first, &default, n, any(SwitchOn {})).unwrap();
        assert_eq!(recorded.len(), usize::from(n == 1), "{recorded:?}");
    }
}
