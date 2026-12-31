//! The lamp declares no state: it takes no snapshots, and refuses one
//! (decision 14.170).

use angzarr_embedded::Settings;
use angzarr_embedded::coded_diagnostic::{Diagnostic as _, Report};
use angzarr_embedded::testing::Ready as _;
use angzarr_embedded::v1::{Sequence, Snapshot};
use angzarr_embedded::{KernelError, NotSnapshotted, State, Stream, pack};
use angzarr_proto::time::WireTime;
use std::sync::Arc;

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;
use crate::wire::surface::v1 as wire;

/// An aggregate declaring no state takes no snapshot: every load
/// replays, and its descriptor registers no state type to snapshot.
#[test]
fn an_aggregate_declaring_no_state_takes_no_snapshot() {
    let registry = Arc::new(registry());
    let mut lamp = stream::<adapters::Lamp>();

    let on = run(&mut lamp, &registry, 1, any(SwitchOn {}));

    assert_eq!(on, Ok(vec![any(SwitchedOn {})]));
    assert!(lamp.snapshot(&registry).is_none());
    assert_eq!(State::snapshot(lamp.state()), None);
    assert_eq!(registry.catalog().state("lamp"), None);
}

/// The default restore refuses a snapshot, naming the anchor (a lamp's holds
/// nothing), so a stream holding one (an earlier build offered it) does not
/// resume from it: the snapshot is unreadable.
#[test]
fn the_default_restore_refuses_a_snapshot() {
    let registry = registry();
    let refused = State::restore(&mut <adapters::Lamp>::default(), ());
    assert_eq!(
        refused,
        Err(Report::of(&NotSnapshotted {
            anchor: "google.protobuf.Empty".to_string()
        }))
    );
    assert_eq!(
        refused.unwrap_err().code(),
        "angzarr-embedded-not-snapshotted"
    );

    let snapshot = Snapshot {
        sequence: Some(Sequence::at(0)),
        state: Some(pack(&wire::LegacySwitchedOn { lit: true })),
        program_version: env!("CARGO_PKG_VERSION").to_string(),
        serialization: None,
    };
    let cover = stream::<adapters::Lamp>().cover().clone();
    let resumed = Stream::<adapters::Lamp>::resume(cover, &snapshot, None, &[], &registry).ready();
    assert!(
        matches!(resumed, Err(KernelError::Unreadable { .. })),
        "{:?}",
        resumed.err()
    );
}

/// Why: an aggregate may record an event, and say in its refusal an enum, that
/// another package declares; the package of types alone writes and reads the event.
/// Named where it is not, neither would build or be read back.
#[test]
fn an_event_and_a_refusals_enum_of_another_package_are_the_lamps() {
    use crate::domain::surface::alarms::v1::Severity;
    let registry = Arc::new(registry());
    let mut lamp = stream::<adapters::Lamp>();
    let severity = Severity::High;

    let dark = LampDark { severity };
    assert!(dark.to_string().contains("HIGH"), "{dark}");

    run(&mut lamp, &registry, 1, any(SwitchOn {})).unwrap();
    let warned = run(&mut lamp, &registry, 2, any(Warn { severity }));
    assert_eq!(warned, Ok(vec![any(Warned { severity })]));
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

    fn warn(&self, _cmd: &Warn, _ctx: &Context) -> Result<WarnEmits<Self>, Failed<LampDark>> {
        Ok(WarnEmits::none())
    }

    fn apply_switched_on(_state: &mut Self, _event: &SwitchedOn, _page: &PageContext<'_>) {}

    fn apply_warned(_state: &mut Self, _event: &Warned, _page: &PageContext<'_>) {}

    fn apply_aimed(_state: &mut Self, _event: &Aimed, _page: &PageContext<'_>) {}
}

/// The generated adapter is generic over its implementation, its first
/// (`DefaultLamp`) by default: another implementation of the
/// interface registers by the generated `register_lamp`, under the same
/// generated descriptor and through the same adapter, and decides in its
/// place, with no generated code edited.
/// Run twice, the default records the switch once and the other twice.
#[test]
fn another_implementation_registers_through_the_generic_adapter() {
    let mut flickering = angzarr_embedded::Registry::new();
    flickering.with(crate::adapters::Lamp(Flickering)).unwrap();
    let flickering = Arc::new(flickering);
    let mut other = stream::<adapters::Lamp<Flickering>>();
    let mut first = stream::<adapters::Lamp>();
    let default = Arc::new(registry());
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
    let registry = Arc::new(registry());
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
    let registry = Arc::new(registry());
    let lit = Some((0, at(3)));

    let mut decided = stream::<adapters::Lamp>();
    run(&mut decided, &registry, 3, any(SwitchOn {})).unwrap();
    assert_eq!(decided.state().0.lit, lit, "folded at decide time");

    let store = Mem::new();
    let book = send("lamp", 3, any(SwitchOn {}), None);
    let cover = book.cover.clone().unwrap();
    let kernel = angzarr_embedded::Kernel::new(Settings::new(registry.clone()));
    let angzarr_embedded::Answer::Accepted(handled) =
        block_on_ready(kernel.handle_any(&store, book, now(3))).unwrap()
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

/// A generated aggregate's old events are read through the one upcaster
/// registered for it (decision 14.39: angzarr applies an aggregate's
/// upcaster on every reader), by the command path and by typed replay
/// alike.
mod upcast {
    use angzarr_embedded::testing::block_on_ready;
    use angzarr_embedded::v1::{
        ClientCause, CommandCause, EventMeta, EventPage, Sequence, Uuid, command_cause, event_meta,
        event_page,
    };
    use angzarr_embedded::{
        Answer, EventStore as _, Kernel, ReplayFixture, StreamRef, Upcaster, Write,
        assert_replay_fixtures,
    };

    use super::*;
    use crate::default_lamp::DefaultLamp;

    /// The lamp's upcaster: its retired `LegacySwitchedOn` to `SwitchedOn`.
    fn upcaster() -> Upcaster {
        Upcaster::new("lamp-upcaster", "lamp").rule(
            |_old: wire::LegacySwitchedOn| -> Result<wire::SwitchedOn, Report> {
                Ok(wire::SwitchedOn {})
            },
        )
    }

    /// The registry, its lamp upcast through [`upcaster`].
    fn upcast_registry() -> angzarr_embedded::Registry {
        let mut registry = registry();
        registry.upcast_with("lamp", upcaster()).unwrap();
        registry
    }

    /// The lamp's stream as an earlier build stored it: switched on, at
    /// 5 s, under the retired type.
    fn old_log() -> Vec<EventPage> {
        vec![EventPage {
            body: Some(event_page::Body::Event(pack(&wire::LegacySwitchedOn {
                lit: true,
            }))),
            meta: Some(EventMeta {
                causation: Some(event_meta::Causation::Command(CommandCause {
                    command_id: Some(Uuid::from_bytes([0x05; 16])),
                    provenance: Some(command_cause::Provenance::Client(ClientCause {})),
                })),
                correlation_id: Some(Uuid::from_bytes([0x05; 16])),
                recorded_at: Some(WireTime::of(at(5))),
                program_version: env!("CARGO_PKG_VERSION").to_string(),
            }),
            sequence: Some(Sequence::at(0)),
            serialization: None,
        }]
    }

    fn stored(log: &[EventPage]) -> (Mem, angzarr_embedded::v1::Cover) {
        let store = Mem::new();
        let cover = stream::<adapters::Lamp>().cover().clone();
        let at = StreamRef::try_from(&cover).unwrap();
        block_on_ready(store.write(Write::append(at.aggregate, at, 0, log))).unwrap();
        (store, cover)
    }

    /// The lamp the old log folds to: on, lit by event 0 at 5 s.
    fn lit() -> DefaultLamp {
        DefaultLamp {
            on: true,
            lit: Some((0, at(5))),
            ..DefaultLamp::default()
        }
    }

    #[test]
    fn a_load_reads_the_old_events_through_the_upcaster() {
        let registry = Arc::new(upcast_registry());
        let (store, cover) = stored(&old_log());
        let (lamp, head) = block_on_ready(
            Kernel::new(Settings::new(registry.clone())).load::<adapters::Lamp, _>(&store, &cover),
        )
        .unwrap();
        assert_eq!(head, 1);
        assert_eq!(lamp.state().0, lit());
    }

    /// The command path decides on the upcast history (the lamp, lit
    /// already, records nothing), and the state the call leaves is folded
    /// from the same history.
    #[test]
    fn a_command_decides_and_leaves_the_state_on_the_upcast_history() {
        let registry = Arc::new(upcast_registry());
        let (store, cover) = stored(&old_log());
        let book = send("lamp", 6, any(SwitchOn {}), None);
        let Answer::Accepted(handled) = block_on_ready(
            Kernel::new(Settings::new(registry.clone())).handle_any(&store, book, now(6)),
        )
        .unwrap() else {
            panic!("a lamp is switched on");
        };
        assert!(
            handled.books().iter().all(|book| book.pages.is_empty()),
            "lit already: {:?}",
            handled.books()
        );
        let left = handled.state::<adapters::Lamp>(&cover, &registry).unwrap();
        assert_eq!(left.map(|lamp| lamp.0), Some(lit()));
    }

    #[test]
    fn a_replay_fixture_of_the_old_log_replays_through_the_upcaster() {
        let registry = upcast_registry();
        let cover = stream::<adapters::Lamp>().cover().clone();
        assert_replay_fixtures::<adapters::Lamp>(
            &registry,
            &[ReplayFixture {
                name: "lit under the retired type",
                stream: cover,
                log: old_log(),
                states: vec![(0, adapters::Lamp(lit()))],
            }],
        )
        .ready();
    }

    /// The upcaster registered is checked against the generated lamp's
    /// types (decision 14.155): a chain ending at a type the lamp does not
    /// decode is refused when it is registered, before anything is read.
    #[test]
    fn the_upcaster_registered_is_checked() {
        let mut registry = registry();
        let dead_end = Upcaster::new("lamp-upcaster", "lamp").rule(
            |_old: wire::LegacySwitchedOn| -> Result<wire::BuyInFailed, Report> {
                Ok(wire::BuyInFailed::default())
            },
        );
        assert!(
            matches!(
                registry.upcast_with("lamp", dead_end),
                Err(angzarr_embedded::Misconfigured::UpcastChainNotCurrent { .. })
            ),
            "a dead end is refused"
        );
        assert_eq!(
            upcast_registry().check(),
            Ok(angzarr_embedded::UpcastersChecked::default())
        );
    }

    /// The registry, its lamp upcast through [`upcaster`] as a sidecar,
    /// described with its rules as its coordinator describes it (decision
    /// 14.155).
    fn sidecar_registry() -> angzarr_embedded::Registry {
        let mut registry = registry();
        let component = registry.catalog().component_name("lamp").unwrap();
        let rules = upcaster().rules();
        let description = registry
            .upcast_sidecar("lamp", "lamp-sidecar", upcaster())
            .unwrap();
        description
            .replace(angzarr_embedded::v1::ComponentDescriptor {
                name: component.clone(),
                program_version: "s1".to_string(),
                kind: Some(angzarr_embedded::v1::component_descriptor::Kind::Upcaster(
                    angzarr_embedded::v1::UpcasterDescriptor { component, rules },
                )),
            })
            .unwrap();
        registry
    }

    /// A load awaits the sidecar, as the command path does: the old
    /// events are read through it, never refused as unreadable for want
    /// of an in-process upcaster.
    #[test]
    fn a_load_reads_the_old_events_through_a_sidecar() {
        let registry = Arc::new(sidecar_registry());
        let (store, cover) = stored(&old_log());
        let (lamp, head) = block_on_ready(
            Kernel::new(Settings::new(registry.clone())).load::<adapters::Lamp, _>(&store, &cover),
        )
        .unwrap();
        assert_eq!(head, 1);
        assert_eq!(lamp.state().0, lit());
    }

    /// The state a call leaves is folded from the history the command was
    /// decided on, which the sidecar upcast: one upcaster for both.
    #[test]
    fn a_command_leaves_the_state_on_the_history_a_sidecar_upcast() {
        let registry = Arc::new(sidecar_registry());
        let (store, cover) = stored(&old_log());
        let book = send("lamp", 6, any(SwitchOn {}), None);
        let Answer::Accepted(handled) = block_on_ready(
            Kernel::new(Settings::new(registry.clone())).handle_any(&store, book, now(6)),
        )
        .unwrap() else {
            panic!("a lamp is switched on");
        };
        assert!(
            handled.books().iter().all(|book| book.pages.is_empty()),
            "lit already: {:?}",
            handled.books()
        );
        let left = handled.state::<adapters::Lamp>(&cover, &registry).unwrap();
        assert_eq!(left.map(|lamp| lamp.0), Some(lit()));
    }

    /// The generated lamp's one upcaster, a sidecar, is typed replay's too
    /// (decision 14.39; hungry-employee): its replay fixture reads the old
    /// log through it, and the check holds the sidecar's described rules
    /// to the generated lamp's current types (decision 14.155).
    #[test]
    fn a_replay_fixture_reads_the_old_log_through_a_sidecar() {
        let registry = sidecar_registry();
        let cover = stream::<adapters::Lamp>().cover().clone();
        block_on_ready(assert_replay_fixtures::<adapters::Lamp>(
            &registry,
            &[ReplayFixture {
                name: "lit under the retired type, through the sidecar",
                stream: cover,
                log: old_log(),
                states: vec![(0, adapters::Lamp(lit()))],
            }],
        ));
        assert_eq!(
            registry.check(),
            Ok(angzarr_embedded::UpcastersChecked::default())
        );
    }
}
