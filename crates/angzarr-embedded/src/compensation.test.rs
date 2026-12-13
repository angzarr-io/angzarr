//! The compensation tooling's edges, beside the handler-contract tier's
//! `compensation.feature` (the conformance crate's): a rollback's events
//! and undos kept apart, a reply of no step's, a step whose undo is a
//! command refused at registration (decision 14.83), and the refusal as a
//! diagnostic. A toy order process manager with two steps, each undone by
//! a fact of its destination's; `Ship` is the destination's command.

use coded_diagnostic::Diagnostic as _;

use super::*;
use crate::markup::{CommandTarget, DomainMessage, TypeName};
use crate::WireError;

macro_rules! toy {
    ($($name:ident),*) => {$(
        #[derive(Clone, PartialEq, ::prost::Message)]
        struct $name {}

        impl ::prost::Name for $name {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = "toy.v1";
        }

        impl DomainMessage for $name {
            type Wire = $name;

            fn to_wire(&self) -> $name {
                self.clone()
            }

            fn from_wire(wire: $name) -> Result<Self, WireError> {
                Ok(wire)
            }
        }
    )*};
}

toy!(Reserved, Charged, Unrelated, Release, Refund, Ship);

/// A destination deciding `Ship`, taking every other type as a fact.
struct Warehouse;

impl CommandTarget for Warehouse {
    const AGGREGATE: &'static str = "warehouse";

    fn command_types() -> Vec<String> {
        vec![TypeName::of::<Ship>().full_name()]
    }
}

#[derive(Default)]
struct State {
    reserved: bool,
    charged: bool,
    failed: bool,
}

#[derive(Clone, PartialEq, Debug)]
enum Event {
    Reserved,
    Charged,
    Unrelated,
    Failed(&'static str),
}

/// What the toy sends: each step's undo, a fact.
#[derive(Clone, PartialEq, Debug)]
enum Undo {
    Release,
    Refund,
}

impl From<Charged> for Event {
    fn from(_: Charged) -> Event {
        Event::Charged
    }
}

impl From<Unrelated> for Event {
    fn from(_: Unrelated) -> Event {
        Event::Unrelated
    }
}

impl From<Reserved> for Event {
    fn from(_: Reserved) -> Event {
        Event::Reserved
    }
}

fn order() -> Compensation<State, Event, Undo, &'static str> {
    Compensation::new(
        |_: &State, reason| Event::Failed(reason),
        |state: &State| state.failed,
    )
    .step::<Warehouse, Release, _>(
        "reserve",
        |s: &State| s.reserved.then_some(Reserved {}),
        |_| Undo::Release,
    )
    .and_then(|order| {
        order.step::<Warehouse, Refund, _>(
            "charge",
            |s: &State| s.charged.then_some(Charged {}),
            |_| Undo::Refund,
        )
    })
    .expect("both undos become facts")
}

/// The answer's two parts: `events` its own, `outputs` what it sends.
fn answered(events: Vec<Event>, outputs: Vec<Undo>) -> Compensated<Event, Undo> {
    Compensated { events, outputs }
}

/// A rollback records the failure as the PM's own event and sends each
/// completed step's undo itself, a fact, newest first (decision 14.118;
/// the owner's ruling Q6): no undo is an event an outbound policy turns
/// into a fact.
#[test]
fn a_rollback_records_the_failure_and_sends_the_recorded_steps_undos_newest_first() {
    let state = State {
        reserved: true,
        charged: true,
        failed: false,
    };
    assert_eq!(
        order().rollback(&state, "no"),
        answered(vec![Event::Failed("no")], vec![Undo::Refund, Undo::Release])
    );
    let only_charged = State {
        charged: true,
        ..State::default()
    };
    assert_eq!(
        order().rollback(&only_charged, "no"),
        answered(vec![Event::Failed("no")], vec![Undo::Refund])
    );
    assert_eq!(
        order().rollback(&State::default(), "no"),
        answered(vec![Event::Failed("no")], Vec::new())
    );
}

/// A step that completes after the rollback (steps in flight together) is
/// recorded and undone at once; before it, recorded alone; a reply of no
/// step's is never undone.
#[test]
fn a_reply_is_undone_only_once_rolled_back_and_only_for_its_step() {
    let live = State::default();
    assert_eq!(
        order().reply(&live, Charged {}),
        answered(vec![Event::Charged], Vec::new())
    );
    let failed = State {
        failed: true,
        ..State::default()
    };
    assert_eq!(
        order().reply(&failed, Charged {}),
        answered(vec![Event::Charged], vec![Undo::Refund])
    );
    assert_eq!(
        order().reply(&failed, Reserved {}),
        answered(vec![Event::Reserved], vec![Undo::Release])
    );
    assert_eq!(
        order().reply(&failed, Unrelated {}),
        answered(vec![Event::Unrelated], Vec::new())
    );
}

/// A step whose undo becomes one of its destination's commands is refused
/// at registration, naming the step and the command (decision 14.83): no
/// undo is ever refused.
#[test]
fn registering_a_step_whose_undo_becomes_a_command_is_refused() {
    let refused = order()
        .step::<Warehouse, Ship, _>("ship", |_: &State| None::<Unrelated>, |_| Undo::Release)
        .expect_err("Ship is the warehouse's command");
    assert_eq!(
        (refused.step, refused.command.as_str()),
        ("ship", "toy.v1.Ship")
    );
}

/// Why: a step whose undo targets a command is a misconfiguration
/// refused under its spec key, naming the step and the command's type, as
/// the key declares them (decision 14.157): never a code of
/// angzarr-embedded's own.
#[test]
fn the_refusal_is_a_diagnostic_naming_its_step_and_command() {
    let warning = UndoTargetsCommand {
        step: "ship",
        command: "toy.v1.Ship".to_string(),
    };
    assert_eq!(warning.code(), "ANGZARR_REASON_UNDO_TARGETS_COMMAND");
    let args: Vec<(&str, String)> = warning
        .args()
        .into_iter()
        .map(|(name, arg)| match arg {
            coded_diagnostic::Arg::Str(text) => (name, text),
            other => panic!("{name}: {other:?}"),
        })
        .collect();
    assert_eq!(
        args,
        [
            ("step", "ship".to_string()),
            ("command_type", "toy.v1.Ship".to_string())
        ]
    );
    assert!(warning.to_string().contains("toy.v1.Ship"), "{warning}");
}

#[test]
fn a_compensation_shows_its_steps() {
    let shown = format!("{:?}", order());
    assert!(shown.contains("[\"reserve\", \"charge\"]"), "{shown}");
}
