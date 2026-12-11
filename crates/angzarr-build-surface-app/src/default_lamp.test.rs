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

    fn aim(&self, cmd: &Aim, _ctx: &Context) -> Result<AimEmits<Self>, Failed<Unrefusable>> {
        Ok(Aimed { at: cmd.at.clone() }.into())
    }

    fn apply_switched_on(_state: &mut Self, _event: &SwitchedOn, _page: &PageContext<'_>) {}

    fn apply_aimed(_state: &mut Self, _event: &Aimed, _page: &PageContext<'_>) {}
}

/// The generated adapter is generic over its implementation, its first
/// (`DefaultLamp`) by default (Scheme A): another implementation of the
/// interface registers by the generated `register_lamp`, under the same
/// generated descriptor and through the same adapter, and decides in its
/// place, with no generated code edited.
/// Run twice, the default records the switch once and the other twice.
#[test]
fn another_implementation_registers_through_the_generic_adapter() {
    let mut flickering = angzarr_embedded::Registry::new();
    crate::register_lamp(&mut flickering, || Flickering).unwrap();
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

/// A component addressing another stream holds angzarr's own `Cover` (as
/// the spec's scheduler does): the command's cover reaches the decision,
/// is recorded in the event on the wire as angzarr-proto's `Cover`, and is
/// folded into the state.
#[test]
fn a_cover_field_crosses_the_wire_as_angzarrs_own_type() {
    let registry = registry();
    let mut lamp = stream::<adapters::Lamp>();
    let at = angzarr_embedded::v1::Cover {
        aggregate: "wallet".to_string(),
        root: Some(angzarr_embedded::v1::Uuid::from_bytes([0x07; 16])),
        edition: Some("trial".to_string()),
    };

    let aimed = run(&mut lamp, &registry, 1, any(Aim { at: at.clone() }));

    assert_eq!(aimed, Ok(vec![any(Aimed { at: at.clone() })]));
    let wire: wire::Aimed = Aimed { at: at.clone() }.into();
    assert_eq!(
        wire.at,
        Some(at.clone()),
        "the wire holds angzarr-proto's Cover"
    );
    assert_eq!(lamp.state().0.aimed_at, Some(at));
}

/// A generated applier reads its page (the router's contract: the same
/// meta at decide time and on replay), so a state may fold an event's
/// sequence and its recorded instant without copying them into the
/// payload: the lamp lit by its first event at 3 s holds (0, 3 s) as the
/// decision folds it, as the kernel's command path leaves it, and as the
/// stored stream replays it.
#[test]
fn an_applier_folds_its_pages_sequence_and_recorded_instant() {
    use angzarr_embedded::testing::block_on_ready;
    let registry = registry();
    let lit = Some((0, at(3)));

    let mut decided = stream::<adapters::Lamp>();
    run(&mut decided, &registry, 3, any(SwitchOn {})).unwrap();
    assert_eq!(decided.state().0.lit, lit, "folded at decide time");

    let store = Mem::new();
    let log = angzarr_embedded::MemoryDeadLetters::new();
    let book = send("lamp", 3, any(SwitchOn {}), None);
    let cover = book.cover.clone().unwrap();
    let kernel = angzarr_embedded::Kernel::new(&registry).log_with(&log);
    let angzarr_embedded::Answer::Accepted(handled) =
        block_on_ready(kernel.handle_any(&store, book, &sampled(3))).unwrap()
    else {
        panic!("a lamp is switched on");
    };
    let left = handled.state::<adapters::Lamp>(&cover, &registry).unwrap();
    assert_eq!(
        left.map(|lamp| lamp.0.lit),
        Some(lit),
        "as the call left it"
    );

    let (replayed, head) =
        block_on_ready(kernel.load::<adapters::Lamp, _>(&store, &cover)).unwrap();
    assert_eq!(head, 1);
    assert_eq!(replayed.state().0.lit, lit, "replayed from the store");
}
