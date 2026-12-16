//! The handler-contract tier's `compensation.feature` (angzarr decision
//! 14.74; the owner's ruling Q6), run against the markup's compensation
//! tooling ([`Compensation`]): the shipment process manager of the tier's
//! `fixture/compensation.proto`, its messages written here as prost
//! declares them, its destinations as their stand-ins declare them (the
//! inventory takes ReleaseStock as a fact and RestockItems as a command;
//! the payment aggregate RefundPayment as a fact). The shipment's React and
//! ReactToRefusal are written here as an author writes them, each answering
//! what the tooling builds.

use std::fmt;

use angzarr_embedded::markup::{
    CommandTarget, Compensated, Compensation, DomainMessage, EventSource, Ingests, TypeName,
    UndoTargetsCommand,
};
use angzarr_embedded::WireError;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};

/// The fixture's package.
const PACKAGE: &str = "test.compensation";

/// A fixture message: its prost declaration under `test.compensation`, an
/// aggregate message of its own wire type.
macro_rules! message {
    ($name:ident { $($field:ident: $tag:literal),* }) => {
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub(crate) struct $name {
            $(#[prost(string, tag = $tag)] pub(crate) $field: String,)*
        }

        impl ::prost::Name for $name {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = PACKAGE;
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
    };
}

message!(StockReserved {
    reservation_id: "1"
});
message!(PaymentCharged { charge_id: "1" });
message!(AddressUndeliverable {});
message!(ReservationRecorded {
    reservation_id: "1"
});
message!(ChargeRecorded { charge_id: "1" });
message!(ReleaseStock {
    reservation_id: "1"
});
message!(RestockItems {
    reservation_id: "1"
});
message!(RefundPayment { charge_id: "1" });
message!(OutOfStock {});
message!(PaymentDeclined {});

/// The shipment's state: the journal, folded.
#[derive(Clone, Debug, Default)]
pub(crate) struct ShipmentState {
    reservation_id: String,
    charge_id: String,
    failed: bool,
}

/// The shipment's own events, as a scenario names them.
#[derive(Clone, PartialEq, Debug)]
pub(crate) enum Event {
    ReservationRecorded,
    ChargeRecorded,
    ShipmentFailed(String),
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::ShipmentFailed(reason) => write!(f, "ShipmentFailed {reason:?}"),
            other => write!(f, "{other:?}"),
        }
    }
}

impl From<ReservationRecorded> for Event {
    fn from(_: ReservationRecorded) -> Event {
        Event::ReservationRecorded
    }
}

impl From<ChargeRecorded> for Event {
    fn from(_: ChargeRecorded) -> Event {
        Event::ChargeRecorded
    }
}

/// What the shipment sends: a fact, by its full type name.
#[derive(Clone, PartialEq, Debug)]
pub(crate) struct Sent(String);

impl Sent {
    fn of<M: DomainMessage>() -> Sent {
        Sent(TypeName::of::<M::Wire>().full_name())
    }
}

/// The inventory, as its stand-in declares it: RestockItems a command,
/// ReleaseStock a fact.
pub(crate) struct Inventory;

impl CommandTarget for Inventory {
    const AGGREGATE: &'static str = "inventory";

    fn command_types() -> Vec<String> {
        vec![TypeName::of::<RestockItems>().full_name()]
    }
}

impl EventSource for Inventory {
    const AGGREGATE: &'static str = "inventory";

    fn event_types() -> Vec<String> {
        Vec::new()
    }
}

impl Ingests<ReleaseStock> for Inventory {}

/// The payment aggregate: RefundPayment a fact.
pub(crate) struct Payment;

impl CommandTarget for Payment {
    const AGGREGATE: &'static str = "payment";

    fn command_types() -> Vec<String> {
        Vec::new()
    }
}

impl EventSource for Payment {
    const AGGREGATE: &'static str = "payment";

    fn event_types() -> Vec<String> {
        Vec::new()
    }
}

impl Ingests<RefundPayment> for Payment {}

/// The shipment's tooling, its steps registered.
type Shipped = Compensation<ShipmentState, Event, Sent>;

/// Which call answered.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Call {
    React,
    ReactToRefusal,
}

/// One scenario: the shipment's state, which undo "reserve stock" sends,
/// its compensation once registered (or registration's refusal), and the
/// call that answered with what.
#[derive(Default, cucumber::World)]
pub(crate) struct Shipment {
    state: ShipmentState,
    /// "reserve stock"'s undo sends RestockItems, a command, not
    /// ReleaseStock.
    restocks: bool,
    registered: Option<Result<Shipped, UndoTargetsCommand>>,
    answered: Option<(Call, Compensated<Event, Sent>)>,
}

impl fmt::Debug for Shipment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shipment")
            .field("state", &self.state)
            .field("answered", &self.answered)
            .finish()
    }
}

/// The shipment's steps, in order, with "reserve stock"'s undo sending
/// RestockItems where `restocks`, else ReleaseStock; refused at
/// registration where an undo is a command.
fn steps(restocks: bool) -> Result<Shipped, UndoTargetsCommand> {
    let compensation = Compensation::new(
        |_: &ShipmentState, reason: String| Event::ShipmentFailed(reason),
        |state: &ShipmentState| state.failed,
    );
    let reserved = |state: &ShipmentState| {
        (!state.reservation_id.is_empty()).then(|| ReservationRecorded {
            reservation_id: state.reservation_id.clone(),
        })
    };
    let compensation = if restocks {
        compensation.step::<Inventory, RestockItems, _>("reserve stock", reserved, |_| {
            Sent::of::<RestockItems>()
        })
    } else {
        compensation.step::<Inventory, ReleaseStock, _>("reserve stock", reserved, |_| {
            Sent::of::<ReleaseStock>()
        })
    }?;
    compensation.step::<Payment, RefundPayment, _>(
        "charge payment",
        |state: &ShipmentState| {
            (!state.charge_id.is_empty()).then(|| ChargeRecorded {
                charge_id: state.charge_id.clone(),
            })
        },
        |_| Sent::of::<RefundPayment>(),
    )
}

/// An event of another aggregate the shipment handles.
enum Handed {
    StockReserved(StockReserved),
    PaymentCharged(PaymentCharged),
    AddressUndeliverable(AddressUndeliverable),
}

/// A refusal of a command the shipment sent.
enum Refusal {
    OutOfStock(OutOfStock),
    PaymentDeclined(PaymentDeclined),
}

impl Shipment {
    /// Its steps' registration, on first use (the shipment starting).
    fn registration(&mut self) -> &Result<Shipped, UndoTargetsCommand> {
        let restocks = self.restocks;
        self.registered.get_or_insert_with(|| steps(restocks))
    }

    /// Its compensation, registered.
    fn compensation(&mut self) -> &Shipped {
        match self.registration() {
            Ok(compensation) => compensation,
            Err(refused) => panic!("registration refused: {refused}"),
        }
    }

    /// The step `name` completed in the state.
    fn complete(&mut self, name: &str) {
        match name {
            "reserve stock" => self.state.reservation_id = "r1".to_string(),
            "charge payment" => self.state.charge_id = "c1".to_string(),
            other => panic!("no step {other:?}"),
        }
    }

    /// The shipment's React, as its author writes it: a step's completion
    /// recorded, or the work that cannot finish rolled back.
    fn react(&mut self, handed: Handed) {
        let state = self.state.clone();
        let compensation = self.compensation();
        let answer = match handed {
            Handed::StockReserved(e) => compensation.reply(
                &state,
                ReservationRecorded {
                    reservation_id: e.reservation_id,
                },
            ),
            Handed::PaymentCharged(e) => compensation.reply(
                &state,
                ChargeRecorded {
                    charge_id: e.charge_id,
                },
            ),
            Handed::AddressUndeliverable(_) => {
                compensation.rollback(&state, "address undeliverable".to_string())
            }
        };
        self.answered = Some((Call::React, answer));
    }

    /// The shipment's ReactToRefusal, as its author writes it: a refused step
    /// rolls the shipment back.
    fn react_to_refusal(&mut self, refusal: Refusal) {
        let reason = match refusal {
            Refusal::OutOfStock(_) => "out of stock",
            Refusal::PaymentDeclined(_) => "payment declined",
        };
        let state = self.state.clone();
        let answer = self.compensation().rollback(&state, reason.to_string());
        self.answered = Some((Call::ReactToRefusal, answer));
    }

    /// The answer of `call`.
    fn answer(&self, call: Call) -> &Compensated<Event, Sent> {
        match &self.answered {
            Some((answered, answer)) if *answered == call => answer,
            other => panic!("not answered by {call:?}: {other:?}"),
        }
    }

    /// The answer, whichever call gave it.
    fn any_answer(&self) -> &Compensated<Event, Sent> {
        &self.answered.as_ref().expect("answered").1
    }
}

/// `name` as the fixture's full type name.
fn fixture(name: &str) -> Sent {
    Sent(format!("{PACKAGE}.{name}"))
}

/// `listed`, "A then B" or "A", as each fact sent.
fn facts(listed: &str) -> Vec<Sent> {
    listed.split(" then ").map(fixture).collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Shipment>] = &[
    given(
        r"^the shipment process manager's steps, registered at startup$",
        |w, _| {
            registered(w);
            done()
        },
    ),
    given(
        r#"^"reserve stock" is registered with an undo that sends "([^"]+)"$"#,
        |w, c| {
            undo_sends(w, c.arg(0));
            done()
        },
    ),
    given(
        r"^the shipment has (?:completed no step and )?sent (?:ReserveStock|ChargePayment)$",
        |w, _| {
            sent(w);
            done()
        },
    ),
    given(
        r#"^the shipment has completed "([^"]+)"(?: and "([^"]+)")?$"#,
        |w, c| {
            completed(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^the shipment has completed "([^"]+)" and sent ChargePayment$"#,
        |w, c| {
            completed_and_sent(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^the shipment has completed "([^"]+)", sent ChargePayment, and rolled back$"#,
        |w, c| {
            rolled_back(w, c.arg(0));
            done()
        },
    ),
    when(
        r"^the inventory's StockReserved event is handed to the shipment$",
        |w, _| {
            stock_reserved(w);
            done()
        },
    ),
    when(
        r"^the payment aggregate's PaymentCharged event is handed to the shipment$",
        |w, _| {
            payment_charged(w);
            done()
        },
    ),
    when(
        r"^the shipping aggregate's AddressUndeliverable event is handed to the shipment$",
        |w, _| {
            undeliverable(w);
            done()
        },
    ),
    when(
        r"^the payment aggregate refuses ChargePayment with PaymentDeclined$",
        |w, _| {
            declined(w);
            done()
        },
    ),
    when(
        r"^the inventory refuses ReserveStock with OutOfStock$",
        |w, _| {
            out_of_stock(w);
            done()
        },
    ),
    when(r"^the shipment process manager starts$", |w, _| {
        starts(w);
        done()
    }),
    then(r"^it records (\w+) alone, and sends nothing$", |w, c| {
        records_alone(w, c.arg(0));
        done()
    }),
    then(
        r#"^its answer records ShipmentFailed "([^"]+)"$"#,
        |w, c| {
            react_records_failed(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^its answer sends the facts (.+), in one write with ShipmentFailed$",
        |w, c| {
            react_sends(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^the shipment's ReactToRefusal answer records ShipmentFailed "([^"]+)"( alone, and sends nothing)?$"#,
        |w, c| {
            translate_records_failed(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^it sends the fact (\w+) alone$", |w, c| {
        sends_alone(w, c.arg(0));
        done()
    }),
    then(
        r"^it records (\w+) and sends the fact (\w+) at once$",
        |w, c| {
            records_and_undoes(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^registration succeeds$", |w, _| {
        registration_succeeds(w);
        done()
    }),
    then(
        r#"^registration is refused with reason ([A-Z_]+), naming the step "([^"]+)" and its undo's target, the command "([^"]+)"$"#,
        |w, c| {
            registration_refused(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
];

fn registered(_: &mut Shipment) {}

fn undo_sends(w: &mut Shipment, target: String) {
    w.restocks = match target.as_str() {
        "test.compensation.RestockItems" => true,
        "test.compensation.ReleaseStock" => false,
        other => panic!("no fixture type {other}"),
    };
}

/// A command sent and not yet answered completes no step: the state has
/// nothing of it.
fn sent(_: &mut Shipment) {}

fn completed(w: &mut Shipment, first: String, second: String) {
    w.complete(&first);
    if !second.is_empty() {
        w.complete(&second);
    }
}

fn completed_and_sent(w: &mut Shipment, done: String) {
    w.complete(&done);
}

fn rolled_back(w: &mut Shipment, done: String) {
    w.complete(&done);
    w.state.failed = true;
}

fn stock_reserved(w: &mut Shipment) {
    w.react(Handed::StockReserved(StockReserved {
        reservation_id: "r1".to_string(),
    }));
}

fn payment_charged(w: &mut Shipment) {
    w.react(Handed::PaymentCharged(PaymentCharged {
        charge_id: "c1".to_string(),
    }));
}

fn undeliverable(w: &mut Shipment) {
    w.react(Handed::AddressUndeliverable(AddressUndeliverable {}));
}

fn declined(w: &mut Shipment) {
    w.react_to_refusal(Refusal::PaymentDeclined(PaymentDeclined {}));
}

fn out_of_stock(w: &mut Shipment) {
    w.react_to_refusal(Refusal::OutOfStock(OutOfStock {}));
}

fn starts(w: &mut Shipment) {
    let _ = w.registration();
}

fn records_alone(w: &mut Shipment, event: String) {
    let answer = w.answer(Call::React);
    let recorded: Vec<String> = answer.events.iter().map(Event::to_string).collect();
    assert_eq!(recorded, [event]);
    assert!(answer.outputs.is_empty(), "{:?}", answer.outputs);
}

fn react_records_failed(w: &mut Shipment, reason: String) {
    assert_eq!(
        w.answer(Call::React).events,
        [Event::ShipmentFailed(reason)]
    );
}

fn react_sends(w: &mut Shipment, listed: String) {
    let answer = w.answer(Call::React);
    assert!(
        matches!(answer.events[..], [Event::ShipmentFailed(_)]),
        "{answer:?}"
    );
    assert_eq!(answer.outputs, facts(&listed));
}

fn translate_records_failed(w: &mut Shipment, reason: String, alone: String) {
    let answer = w.answer(Call::ReactToRefusal);
    assert_eq!(answer.events, [Event::ShipmentFailed(reason)]);
    if !alone.is_empty() {
        assert!(answer.outputs.is_empty(), "{:?}", answer.outputs);
    }
}

fn sends_alone(w: &mut Shipment, fact: String) {
    assert_eq!(w.any_answer().outputs, [fixture(&fact)]);
}

fn records_and_undoes(w: &mut Shipment, event: String, fact: String) {
    let answer = w.answer(Call::React);
    let recorded: Vec<String> = answer.events.iter().map(Event::to_string).collect();
    assert_eq!(recorded, [event]);
    assert_eq!(answer.outputs, [fixture(&fact)]);
}

fn registration_succeeds(w: &mut Shipment) {
    if let Err(refused) = w.registration() {
        panic!("registration refused: {refused}");
    }
}

fn registration_refused(w: &mut Shipment, key: String, name: String, command: String) {
    use angzarr_embedded::coded_diagnostic::{Arg, Diagnostic as _};
    let Err(refused) = w.registration() else {
        panic!("registration succeeded: {w:?}");
    };
    assert_eq!(refused.code(), key);
    let args: Vec<(&str, String)> = (refused.args().into_iter())
        .map(|(arg, value)| match value {
            Arg::Str(text) => (arg, text),
            other => panic!("{arg}: {other:?}"),
        })
        .collect();
    assert_eq!(args, [("step", name), ("command_type", command)]);
}
