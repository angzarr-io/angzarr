//! A message that a policy or a reactor builds step by step: it is what the same
//! message is that is sent whole, and one with a field that nobody gave is the
//! event's failure (rulings 786 and 787).

use std::sync::Arc;

use angzarr_embedded::markup::Sends;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::diagnostic_arg::Value;
use angzarr_embedded::v1::{AngzarrReason, Uuid};
use angzarr_embedded::{Letter, Registry, Why};

use crate::adapters;
use crate::domain::surface::alarms::v1::{RecordAlarm, RecordAlarmOutputs as _};
use crate::domain::surface::v1::*;
use crate::fixtures::*;

fn stock() -> StockRoot {
    StockRoot::of(Uuid::from_bytes([5; 16]))
}

fn order() -> OrderRoot {
    OrderRoot::of(root())
}

/// Why: a policy is a pure function, tested by what it answers. Both forms are one answer:
/// the same messages, to the same streams, in the order that they are written in.
#[test]
fn a_built_message_is_the_message_that_is_sent_whole() {
    type Sent = Outputs<ShipmentBookerSends>;
    let booking = "b".to_string();
    let reserve = ReserveStock {
        booking: booking.clone(),
    };
    let whole = Sent::new()
        .send_to(stock(), reserve.clone())
        .send_to(order(), RecordBooking { booking });
    let built = (Sent::new().reserve_stock(stock()).booking("b").send())
        .record_booking(order())
        .booking("b")
        .send();
    assert_eq!(built, whole);
    let one_of_each = (Sent::new().send_to(stock(), reserve))
        .record_booking(order())
        .booking("b")
        .send();
    assert_eq!(one_of_each, whole);

    let hold = Hold {
        cents: 5,
        wallet: root(),
    };
    let built = Outputs::<BuyInWalletPolicySends>::new().hold().cents(5);
    assert_eq!(built.wallet(root()).send(), Outputs::new().send(hold));

    let alarm = || RecordAlarm {
        note: "n".to_string(),
    };
    let whole = Outputs::<AlarmPolicySends>::new()
        .send_to_any(stock(), alarm())
        .send_to_any(order(), alarm());
    let built = Outputs::new().record_alarm(stock()).note("n").send();
    assert_eq!(built.record_alarm(order()).note("n").send(), whole);
}

/// Who sends a restock, as the marker of a policy that declares it.
enum Restocks {}
impl Sends<Restock> for Restocks {}

/// Why (787, the price that its author is told of): a field that may be left out, and a
/// list or a map, is empty where nobody gave it, and nothing says so. A test that compares
/// the whole message is what finds it.
#[test]
fn an_optional_field_that_nobody_gave_is_left_out_without_a_word() {
    let market = || MarketRoot::of(root());
    let restock = Restock {
        call: "c".to_string(),
        note: None,
        shelves: Vec::new(),
        counts: Default::default(),
        expected_sequence: 1,
        correlation_id: "d".to_string(),
        wait_for: 2,
    };
    let built = |note: Option<&str>| {
        let call = Outputs::<Restocks>::new().restock(market()).call("c");
        let call = call.note(note.map(str::to_string)).expected_sequence(1);
        call.correlation_id("d").wait_for(2).send()
    };
    let sent = |note: Option<&str>| {
        let note = note.map(str::to_string);
        Outputs::<Restocks>::new().send_to(
            market(),
            Restock {
                note,
                ..restock.clone()
            },
        )
    };
    assert_eq!(built(None), sent(None));
    assert_eq!(built(Some("n")), sent(Some("n")));
    let without = Outputs::<Restocks>::new().restock(market()).call("c");
    let without = without.expected_sequence(1).correlation_id("d").wait_for(2);
    assert_eq!(without.send(), sent(None));
}

/// Why each letter below was kept, and what it names.
fn named(letters: &[Letter]) -> (String, Vec<(String, String)>) {
    let [letter] = letters else {
        panic!("one dead letter: {letters:?}");
    };
    let Why::Reasons(reasons) = &letter.latest.why else {
        panic!("an answer: {letter:?}");
    };
    let reason = &reasons.items[0];
    let args = reason.typed_args.iter().map(|arg| match &arg.value {
        Some(Value::Text(text)) => (arg.name.clone(), text.clone()),
        other => panic!("a text: {other:?}"),
    });
    let mut args: Vec<_> = args.collect();
    args.sort();
    (reason.code.clone(), args)
}

/// The buy-in's policy, which forgets a hold's cents.
struct Forgets;

impl BuyInWalletPolicy for Forgets {
    fn buy_in_started(
        &self,
        _event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new().hold().wallet(root()).send())
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<HoldLost>, Bug> {
        Ok(None)
    }
}

/// Why (787): the compiler does not find a field that nobody gave, so the first event
/// must, by its name, and nothing may be sent without it: a hold of no cents would pass
/// for a hold. It is a bug as any other: kept at once, and handled once it is mended.
#[test]
fn a_field_that_a_policy_forgets_is_the_events_dead_letter() {
    let mut registry = Registry::new();
    let wallet = crate::default_wallet::DefaultWallet::default();
    registry.with(adapters::Wallet(wallet)).unwrap();
    let buy_in = crate::default_buy_in::DefaultBuyIn::default();
    registry.with(adapters::BuyIn(buy_in)).unwrap();
    registry.with(adapters::BuyInWalletPolicy(Forgets)).unwrap();
    let (store, registry) = (Mem::new(), Arc::new(registry));
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 8,
    };
    accept::<adapters::BuyIn>(&store, &registry, 2, any(start), Uuid::from_bytes([12; 16]))
        .unwrap();
    let letters = letters(&store);
    let wanted = [
        ("cause", "angzarr-embedded-wire-missing"),
        ("cause.field", "cents"),
        ("cause.message", "surface.v1.Hold"),
    ];
    let wanted = wanted.map(|(name, value)| (name.to_string(), value.to_string()));
    let (reason, args) = named(&letters);
    assert_eq!(reason, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    for one in wanted {
        assert!(args.contains(&one), "{one:?}: {args:?}");
    }
    assert_eq!(letters[0].failures, 1, "no wait mends it");
    let wallet = crate::fixtures::pages(&store, &WalletRoot::of(root()).stream());
    assert_eq!(wallet.unwrap().len(), 2, "opened, and nothing held");
}

/// The shipment booker, whose act was done already, and which forgets the booking as it
/// says so.
struct Skips;

impl ShipmentBooker for Skips {
    async fn order_placed_verdict(
        &self,
        _event: &OrderPlaced,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {
        let told = Outputs::new().record_booking(order()).booking("b").send();
        Ok(Verdict::Skip(told.reserve_stock(stock()).send()))
    }

    async fn order_placed(
        &self,
        _event: &OrderPlaced,
        _ctx: &ReactorContext,
    ) -> Result<Outputs<ShipmentBookerSends>, Bug> {
        panic!("the act is done already")
    }

    async fn refused_verdict(
        &self,
        _command: ShipmentBookerCommand,
        _refusal: ShipmentBookerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> {
        Ok(Verdict::Skip(None))
    }

    async fn refused(
        &self,
        _command: ShipmentBookerCommand,
        _refusal: ShipmentBookerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Option<ShipmentBookerCompensation>, Bug> {
        Ok(None)
    }
}

/// Why: a reactor's verdict holds the same outputs as its act. With one message whole and
/// the next one not, neither goes: the event is handled again once the reactor is mended,
/// and both go then.
#[test]
fn a_field_that_a_verdict_forgets_holds_back_what_is_sent_beside_it() {
    let mut registry = Registry::new();
    let order = crate::default_order::DefaultOrder;
    registry.with(adapters::Order(order)).unwrap();
    let stock = crate::default_stock::DefaultStock::default();
    registry.with(adapters::Stock(stock)).unwrap();
    registry.with(adapters::ShipmentBooker(Skips)).unwrap();
    let (store, registry) = (Mem::new(), Arc::new(registry));
    let address = "Elm Street 1".to_string();
    let placed = any(PlaceOrder { address });
    block_on_ready(async {
        accept::<adapters::Order>(&store, &registry, 1, placed, root()).unwrap();
    });
    let (reason, args) = named(&letters(&store));
    assert_eq!(reason, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    let named = (
        "cause.message".to_string(),
        "surface.v1.ReserveStock".to_string(),
    );
    assert!(args.contains(&named), "{args:?}");
    let order = pages(&store, &OrderRoot::of(root()).stream());
    assert_eq!(order.unwrap().len(), 1, "no booking recorded");
}

/// Why: a compensation goes nowhere that could name its forgotten field, so `refused` fails
/// with it, and the event is kept as after any other bug.
#[test]
fn a_field_that_a_compensation_forgets_is_the_answers_bug() {
    let answer = |short: Option<i64>| -> Result<Option<HoldLost>, Bug> {
        let lost = Compensation::new().hold_lost();
        Ok(match short {
            Some(short) => lost.short(short).send()?,
            None => lost.send()?,
        })
    };
    assert_eq!(answer(Some(3)), Ok(Some(HoldLost { short: 3 })));
    let bug = answer(None).expect_err("how much it is short");
    let told = bug.to_string();
    for named in ["short", "surface.v1.HoldLost"] {
        assert!(told.contains(named), "{named}: {told}");
    }
}

/// Why: only a message that has a function of `Outputs` for its name has no builder, and
/// the reason that a forgotten field gives is not the reason of an empty stream.
#[test]
fn an_empty_stream_field_is_another_mistake_than_a_forgotten_one() {
    let empty = Outputs::<BuyInWalletPolicySends>::new();
    let empty = empty.hold().cents(1).wallet(Uuid::default()).send();
    let error = empty.into_outputs().unwrap_err();
    use angzarr_embedded::coded_diagnostic::Diagnostic as _;
    assert_eq!(error.code(), AngzarrReason::RootFieldEmpty.as_str_name());
}
