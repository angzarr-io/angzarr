//! The shop's reactor, which has a receipt printed for each order by a printer outside:
//! several copies of it, one that dies as it acts, and one that is added late.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use angzarr_component_serve_app::adapters;
use angzarr_component_serve_app::default_receipts::DefaultReceipts;
use angzarr_component_serve_app::printer::Printer;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::{Logic, Misconfigured, Register as _, Registry, Time as _};
use angzarr_embedded_host::TokioTime;

use crate::ports::free;
use crate::program::{Lines, Program, until};
use crate::world::{Broker, World, program};

const RECEIPTS: &str = "reactor-order-receipt";
const POLICY: &str = "policy-order-stock";

/// The printer, which runs.
struct Print {
    at: SocketAddr,
    lines: Lines,
    _program: Program,
}

impl Print {
    /// One that takes `takes` milliseconds for a receipt.
    fn taking(takes: u32) -> Print {
        let (at, lines) = (free(), Lines::default());
        let mut printer = program("printer");
        printer
            .env("PRINTER_LISTEN", at.to_string())
            .env("PRINTER_TAKES", takes.to_string());
        Print {
            at,
            _program: Program::started(&mut printer, &lines),
            lines,
        }
    }

    /// What the reactor's program is told of it.
    fn told(&self) -> Vec<(&'static str, String)> {
        vec![("PRINTER", self.at.to_string())]
    }

    /// What each line that begins with `word` says of a receipt: its number, and the rest.
    fn said(&self, word: &str) -> Vec<(String, String)> {
        let lines = self.lines.all();
        let of = lines.iter().filter_map(|line| {
            let (number, rest) = line.strip_prefix(word)?.trim_start().split_once(' ')?;
            Some((number.to_string(), rest.to_string()))
        });
        of.collect()
    }

    /// How often each receipt was printed, by its text.
    fn printed(&self) -> BTreeMap<String, usize> {
        let mut printed = BTreeMap::new();
        for (_, receipt) in self.said("printed ") {
            *printed.entry(receipt).or_default() += 1;
        }
        printed
    }

    /// The receipts that are being printed, by number.
    fn in_print(&self) -> BTreeSet<String> {
        let numbers = |word| self.said(word).into_iter().map(|(number, _)| number);
        let printed: BTreeSet<String> = numbers("printed ").collect();
        numbers("begins ")
            .filter(|number| !printed.contains(number))
            .collect()
    }

    /// The receipts of which the reactor was told that they are printed, by number.
    fn known(&self) -> BTreeSet<String> {
        let asked = self.said("asked ").into_iter();
        let known = asked.filter(|(_, answer)| answer == "yes");
        known.map(|(number, _)| number).collect()
    }
}

/// `quantities` of lamps, each once.
fn each_once(quantities: impl IntoIterator<Item = u32>) -> BTreeMap<String, usize> {
    let receipts = quantities.into_iter();
    receipts.map(|n| (format!("{n} of lamp"), 1)).collect()
}

/// Why (HANDLER-ACT-001, HANDLER-ACT-002): two pods run in every release, and any may
/// die. Were a receipt printed by both, or by the second because the first died with the
/// printer at work, the customer would hold two; were it given up, none.
async fn a_receipt_is_printed_once(name: &str, broker: Broker) {
    let mut world = World::open(name, broker).await;
    let printer = Print::taking(2000);
    // A start holds for two of these and 10 s, and nobody takes over before.
    world.settings = vec![("ANGZARR_LOGIC_WITHIN", "4s".to_string())];
    for pod in ["first-receipt", "second-receipt"] {
        world.adds(pod, RECEIPTS, printer.told()).await;
    }
    world.callers.receives("lamp", 100_000).await;
    for n in 1..=12 {
        world.callers.orders(n, "lamp", n).await;
    }
    let all = async || (printer.printed().len() == 12).then_some(());
    until("two copies had them printed", all).await;
    assert_eq!(printer.printed(), each_once(1..=12));

    // All that is in print is the first copy's, which dies.
    world.stop("second-receipt").await;
    for n in 21..=30 {
        world.callers.orders(n, "lamp", n).await;
    }
    let busy = async || (!printer.in_print().is_empty()).then_some(());
    until("it is at some", busy).await;
    world.start("second-receipt");
    world.kill("first-receipt");
    let midst = printer.in_print();
    assert!(!midst.is_empty(), "it died too late");
    // The printer finished them. The other copy asks, and has none printed again.
    let known = async || printer.known().is_superset(&midst).then_some(());
    until("the other copy asked about each", known).await;
    let all = async || (printer.printed().len() == 22).then_some(());
    until("the other copy had the rest printed", all).await;
    let quantities = (1..=12).chain(21..=30);
    assert_eq!(printer.printed(), each_once(quantities));
    println!("{} were in print as the copy died", midst.len());
    world.close().await;
}

// @spec C-2420, C-2423
#[tokio::test(flavor = "multi_thread")]
async fn a_receipt_is_printed_once_over_nats() {
    a_receipt_is_printed_once("receipts_nats", Broker::nats()).await;
}

// @spec C-2420, C-2423
#[tokio::test(flavor = "multi_thread")]
async fn a_receipt_is_printed_once_over_rabbitmq() {
    a_receipt_is_printed_once("receipts_rabbitmq", Broker::RabbitMq).await;
}

/// The shop's reactor, which says that its acts may be repeated.
fn idempotent(registry: &mut Registry, printer: &Print) -> Result<(), Misconfigured> {
    let mut usual = Registry::new();
    let printer = Printer::at(printer.at.to_string());
    adapters::Receipts(DefaultReceipts { printer }).register(&mut usual)?;
    let mut descriptor = usual.descriptors()[0].clone();
    let Some(Kind::Reactor(reactor)) = &mut descriptor.kind else {
        panic!("a reactor");
    };
    reactor.idempotent = true;
    let Some(Logic::Reactor(logic)) = usual.logic() else {
        panic!("a reactor");
    };
    registry.idempotent_reactor(descriptor, logic).map(drop)
}

/// Why (C-1127): a coordinator that went on asking a reactor for a verdict that it says it
/// needs none of, or no longer asked one that says it does, would print twice. A release
/// that says otherwise is taken as one that follows more: by the coordinator's next start.
// @spec C-1127
#[tokio::test(flavor = "multi_thread")]
async fn a_reactor_that_is_idempotent_from_now_on_has_its_coordinator_start_anew() {
    let mut world = World::open("idempotent", Broker::nats()).await;
    let printer = Print::taking(0);
    world.adds(RECEIPTS, RECEIPTS, printer.told()).await;
    world.callers.receives("lamp", 100).await;
    world.callers.orders(1, "lamp", 1).await;
    let first = async || (printer.printed() == each_once([1])).then_some(());
    until("the first is printed", first).await;
    assert_eq!(printer.said("asked ").len(), 1, "asked for its verdict");

    let lines = Lines::default();
    world.restart_coordinator(RECEIPTS, &lines).await;
    world.stand_in(RECEIPTS, |registry: &mut Registry| {
        idempotent(registry, &printer)
    });
    assert_eq!(world.ended(RECEIPTS).await.code(), Some(1));
    let said = async || (lines.all().into_iter()).find(|said| said.starts_with("angzarr-c"));
    let said = until("it says why", said).await;
    assert!(said.contains(RECEIPTS), "{said}");

    world.restart_coordinator(RECEIPTS, &lines).await;
    world.callers.orders(2, "lamp", 2).await;
    let second = async || (printer.printed() == each_once([1, 2])).then_some(());
    until("the second is printed", second).await;
    assert_eq!(printer.said("asked ").len(), 1, "asked for no verdict");
}

/// What is printed by a reactor that is added to a shop with an old order, told to begin
/// `from_now` or nothing, once the old order has a new event and a new order is placed.
async fn printed_by_a_new_one(name: &str, from_now: bool) -> BTreeMap<String, usize> {
    let mut world = World::open(name, Broker::nats()).await;
    let printer = Print::taking(0);
    world.callers.receives("lamp", 5).await;
    // The old order's next event is the policy's answer, which is held back.
    world.kill(POLICY);
    world.callers.orders(1, "lamp", 9).await;
    if from_now {
        let now = TokioTime::new().now().to_string();
        world.settings = vec![("ANGZARR_HANDLE_FROM", now)];
    }
    world.adds(RECEIPTS, RECEIPTS, printer.told()).await;
    world.settings.clear();
    world.start(POLICY);
    let told = async || (world.callers.events(1).await).filter(|events| events.len() > 1);
    until("the old order has a new event", told).await;
    world.callers.orders(2, "lamp", 2).await;
    let new = async || printer.printed().contains_key("2 of lamp").then_some(());
    until("the new order's is printed", new).await;
    // Time for the old one's.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let printed = printer.printed();
    world.close().await;
    printed
}

/// Why (ruling 580): a reactor that is added to a shop with a history must not have every
/// old receipt printed. Told nothing, it does (ruling 596: that is said, not prevented).
// @spec C-1449
#[tokio::test(flavor = "multi_thread")]
async fn a_new_reactor_acts_from_the_time_that_it_is_given() {
    let printed = printed_by_a_new_one("since", true).await;
    assert_eq!(printed, each_once([2]));
    let printed = printed_by_a_new_one("ever", false).await;
    assert_eq!(printed, each_once([2, 9]));
}

/// Why (ruling 580): a view that lacks its older half is wrong, and says nothing of it. An
/// operator who gives a projector or an aggregate a start time is told, in words.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_time_for_a_projector_or_an_aggregate_is_refused_in_words() {
    let mut world = World::open("untimely", Broker::nats()).await;
    world.settings = vec![("ANGZARR_HANDLE_FROM", "2027-01-01T00:00:00Z".to_string())];
    for (component, is) in [
        ("projector-stock-reservations", "a projector"),
        ("stock", "an aggregate"),
    ] {
        let lines = Lines::default();
        world.replace_coordinator(component, &lines).await;
        assert_eq!(world.ended(component).await.code(), Some(1));
        let told = format!("ANGZARR_HANDLE_FROM is set for \"{component}\", {is}, which takes");
        let said = async || (lines.all().into_iter()).find(|said| said.contains(&told));
        until("it says why", said).await;
    }
}

/// Why (BUS-FEED-008): the reactor waits for its printer nearly all the time, so receipts
/// come out sooner only if it has more of them printed at once. No receipt of these is
/// ever done, so twenty are in print only where it works on twenty streams at once. The
/// printer is told how many calls it will get: each copy keeps to its number, however many
/// orders wait and however long.
async fn twenty_are_printed_at_once(name: &str, broker: Broker, copies: &[&'static str]) {
    let mut world = World::open(name, broker).await;
    let printer = Print::taking(u32::MAX);
    world.settings = vec![
        ("ANGZARR_STREAMS_AT_ONCE", "20".to_string()),
        ("ANGZARR_LOGIC_WITHIN", "24h".to_string()),
    ];
    for copy in copies {
        world.adds(copy, RECEIPTS, printer.told()).await;
    }
    world.callers.receives("lamp", 100_000).await;
    let all = copies.len() * 20;
    // Each copy is brought more than its twenty.
    for n in 1..=100 {
        world.callers.orders(n, "lamp", 1).await;
    }
    let busy = async || (printer.in_print().len() >= all).then_some(());
    until("each copy has twenty in print", busy).await;
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert_eq!(printer.in_print().len(), all, "and no more");
}

// @spec C-2604
#[tokio::test(flavor = "multi_thread")]
async fn twenty_are_printed_at_once_over_nats() {
    twenty_are_printed_at_once("streams_nats", Broker::nats(), &["one-copy", "other-copy"]).await;
}

// @spec C-2604
#[tokio::test(flavor = "multi_thread")]
async fn twenty_are_printed_at_once_over_rabbitmq() {
    twenty_are_printed_at_once("streams_rabbitmq", Broker::RabbitMq, &[RECEIPTS]).await;
}

/// Why (BUS-FEED-008): an operator who gives an aggregate a number of streams at once
/// believes that he made it faster, and one who gives it a number of crashes that its work
/// waits. He is told, in words, that it has neither.
// @spec C-2605
#[tokio::test(flavor = "multi_thread")]
async fn what_an_aggregate_has_no_use_for_is_refused_in_words() {
    let mut world = World::open("unhandled", Broker::nats()).await;
    for (setting, is) in [
        ("ANGZARR_STREAMS_AT_ONCE", "\"stock\""),
        (
            "ANGZARR_DEAD_LETTER_AFTER_CRASHES",
            "the aggregate \"stock\"",
        ),
    ] {
        world.settings = vec![(setting, "20".to_string())];
        let lines = Lines::default();
        world.replace_coordinator("stock", &lines).await;
        assert_eq!(world.ended("stock").await.code(), Some(1));
        let told = format!("{setting} is set for {is}, which handles no events");
        let said = async || (lines.all().into_iter()).find(|said| said.contains(&told));
        until("it says why", said).await;
    }
}
