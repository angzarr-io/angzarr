//! The balances projector on the generated surface, registered by the
//! generated registration: run after the commit by the kernel, one
//! instance for every stream, the events its interface lists alone, and
//! its `Bug` dead-lettered, at once, or, marked retryable, retried to the
//! kernel's cap, inline and on a bus; or caught up from the store, built
//! from its generated descriptor.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use angzarr_embedded::Driven;
use angzarr_embedded::Projector;
use angzarr_embedded::angzarr_bus::{self, Bus as _};
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::Projected;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::AngzarrDeadLetter;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::{
    Answer, Bus, CatchUp, Failure, GeneratedDescriptors as _, Host, Kernel, MemoryDeadLetters,
    Registry, StreamRef,
};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The generated registration, the balances projector handed a port the
/// test holds, which it returns.
fn registered() -> (Arc<Registry>, BalancePort) {
    let port = BalancePort::default();
    let projectors = Projectors {
        balances: DefaultBalances::writing_to(&port),
        ..Projectors::default()
    };
    (Arc::new(generated_with(projectors)), port)
}

/// One instance per process: two streams' deposits reach the same
/// instance, which numbers them on.
#[test]
fn one_instance_serves_every_stream() {
    let (registry, port) = registered();
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let other = Uuid::from_bytes([0x0b; 16]);
    accept::<adapters::Wallet>(&store, &registry, 2, any(Open { bonus: 7 }), other).unwrap();
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5), (2, 7)]);
}

/// An event its interface does not list (Withdrew) is skipped.
#[test]
fn an_event_its_interface_does_not_list_is_skipped() {
    let (registry, port) = registered();
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    accept::<adapters::Wallet>(&store, &registry, 2, any(Withdraw { cents: 5 }), root()).unwrap();
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5)]);
}

/// A generated projector's `Err(Bug)` is a bug, as a remote projector's
/// is (one port, one rule, decision 14.41): dead-lettered at once, keyed
/// by the events' stream, and reported by the bus (never the caller's,
/// decision 14.171), its report UNHANDLED_HANDLER_ERROR, the projector's
/// own code its cause; the events stay committed.
#[test]
fn a_projectors_bug_is_dead_lettered() {
    let (registry, port) = registered();
    port.fail.store(true, Ordering::SeqCst);
    let store = Mem::new();
    let (log, reports) = (Arc::new(MemoryDeadLetters::new()), Reports::new());
    let book = send("wallet", 1, any(Open { bonus: 5 }), None);
    let answered = reported::<adapters::Wallet>(&store, &registry, &log, 1, book, &reports);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].source_component, "projector-balances");
    let wallet = stream::<adapters::Wallet>();
    assert_eq!(kept_letters(&store), letters, "kept at the wallet's stream");
    let failures = reports.of("projector-balances");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(
        failures[0].cause.code(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"
    );
    let report = failures[0].cause.to_string();
    assert!(report.contains("cause=surface-balances-down"), "{report}");
    assert!(
        pages(&store, wallet.cover()).is_some(),
        "the events stay committed"
    );
}

/// A generated projector is the port, so it is caught up as any
/// projector is: built from its proto's descriptor (its name and its
/// sources), its one instance is handed each stream's events from the
/// store, as it would have been on each commit. The registry it reads the
/// store with has no projector, so nothing was projected on commit.
#[test]
fn a_generated_projector_is_caught_up_from_the_store() {
    let registry = Arc::new(registry());
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let other = Uuid::from_bytes([0x0b; 16]);
    accept::<adapters::Wallet>(&store, &registry, 2, any(Open { bonus: 7 }), other).unwrap();
    let descriptor = crate::descriptors::DESCRIPTORS
        .descriptor("projector-balances")
        .unwrap();
    let Some(Kind::Projector(declared)) = &descriptor.kind else {
        panic!("a projector's descriptor, not {:?}", descriptor.kind);
    };
    let sources: Vec<&str> = declared
        .input_aggregates
        .iter()
        .map(String::as_str)
        .collect();
    let port = BalancePort::default();
    let projector = adapters::Balances(DefaultBalances {
        port: port.clone(),
        written: 0,
    });
    let mut catch_up = CatchUp::new(descriptor.name, &sources, Projected::new(projector)).unwrap();
    let caught = block_on_ready(catch_up.step(&store, registry.catalog())).unwrap();
    assert!(caught.failures().is_empty(), "{:?}", caught.failures());
    assert_eq!(caught.handed().len(), 2, "{:?}", caught.handed());
    let mut lines = port.lines.lock().unwrap().clone();
    lines.sort_by_key(|(_, cents)| *cents);
    assert_eq!(lines.iter().map(|(_, c)| *c).collect::<Vec<_>>(), [5, 7]);
}

// ------------------------------------------------------------ retryable

/// What [`opened_retrying`] came to: what the call answered, the bus's
/// reports, its dead letters and the waits.
struct Opened {
    answered: Result<Answer, Failure<Infallible>>,
    failed: Vec<angzarr_bus::Failed>,
    letters: Vec<AngzarrDeadLetter>,
    waited: Vec<Duration>,
}

/// The wallet at [`root`] opened with a bonus of 5 through a kernel
/// retrying as [`two_retries`], the balances projector on `port`
/// registered, its bus driven with a served bus's semantics.
fn opened_retrying(port: &BalancePort) -> Opened {
    let projectors = Projectors {
        balances: DefaultBalances::writing_to(port),
        ..Projectors::default()
    };
    let registry = Arc::new(generated_with(projectors));
    let (store, log, waits) = (
        Mem::new(),
        Arc::new(MemoryDeadLetters::new()),
        Arc::new(Waits::default()),
    );
    let reports = Reports::new();
    let kernel = Driven::serving(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(two_retries())
            // SKIP, so a dead-lettered trigger is passed, never held for
            // its letter's operator (PARK, the default).
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let book = send("wallet", 1, any(Open { bonus: 5 }), None);
    let answered = block_on(kernel.handle::<adapters::Wallet, _>(&store, book, &sampled(1)));
    Opened {
        answered,
        failed: reports.failed(),
        letters: log.letters(),
        waited: waits.waited(),
    }
}

/// Why: a projector whose port is down for now marks its bug retryable
/// (`Bug::retryable`, UNAVAILABLE), and the kernel runs it again after
/// each backoff rather than dead-lettering an event a retry would have
/// projected: two failed tries, then the balance written, no letter.
#[test]
fn a_retryable_bug_is_retried_until_the_projector_recovers() {
    let port = BalancePort::default();
    port.down.store(2, Ordering::SeqCst);
    let Opened {
        answered,
        letters,
        waited,
        ..
    } = opened_retrying(&port);
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(
        port.tries.load(Ordering::SeqCst),
        3,
        "a try and two retries"
    );
    assert_eq!(
        waited,
        [Duration::from_millis(10), Duration::from_millis(20)]
    );
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5)]);
    assert!(letters.is_empty(), "{letters:?}");
}

/// Why: a retryable bug is retried to the cap, never forever: then the
/// event is dead-lettered with the retries it had, its cause the
/// projector's own code, reported by the bus, never the caller's.
#[test]
fn a_retryable_bug_is_dead_lettered_at_the_cap() {
    let port = BalancePort::default();
    port.down.store(u32::MAX, Ordering::SeqCst);
    let Opened {
        answered,
        failed: failures,
        letters,
        waited,
    } = opened_retrying(&port);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let report = failures.last().expect("the last try").cause.to_string();
    assert!(
        report.contains("cause=surface-balances-unavailable"),
        "{report}"
    );
    assert_eq!(
        port.tries.load(Ordering::SeqCst),
        3,
        "a try and two retries"
    );
    assert_eq!(waited.len(), 2);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 2);
    assert_eq!(letters[0].source_component, "projector-balances");
}

/// Why: a plain `Bug` keeps its meaning, a defect: with retrying on it
/// is still dead-lettered at once, tried once, never waited on.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_with_retrying_on() {
    let port = BalancePort::default();
    port.fail.store(true, Ordering::SeqCst);
    let Opened {
        answered,
        failed: failures,
        letters,
        waited,
    } = opened_retrying(&port);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    assert_eq!(failures.len(), 1, "reported once: {failures:?}");
    assert_eq!(port.tries.load(Ordering::SeqCst), 1, "tried once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 0);
}

/// The wallet at [`root`] opened with a bonus of 5 with no projector,
/// then the balances projector on `port` served on a bus over the store,
/// retrying as [`two_retries`], until it is at the wallet's head, over
/// `store`: what the bus reported and its backoffs.
fn served_retrying(
    port: &BalancePort,
    store: &Mem,
) -> (angzarr_embedded::testing::Tally, Vec<Duration>) {
    let registry = Arc::new(registry());
    accept::<adapters::Wallet>(store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let waits = Arc::new(Waits::default());
    // SKIP, so a dead-lettered trigger is passed and the drain reaches the
    // head; under PARK (the default) the parked stream waits for its
    // letter's operator.
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(two_retries())
            .on_handler_failure(angzarr_embedded::OnHandlerFailure::Skip)
            .time_with(waits.clone()),
    );
    let every = Duration::from_secs(3600);
    let host = Host::new(
        store,
        &kernel,
        &waits,
        every,
        angzarr_bus::Following::FullScan,
    );
    let mut bus = Bus::new(host);
    let projector = adapters::Balances(DefaultBalances::writing_to(port));
    let projector = Projector::new("projector-balances", Projected::new(projector));
    let scope = angzarr_bus::Scope::aggregate("wallet");
    let credit = angzarr_bus::Credit::new(NonZeroUsize::MIN);
    bus.subscribe(angzarr_bus::Subscription::projector(
        scope.clone(),
        credit,
        projector,
    ))
    .unwrap();
    let served = block_on(async {
        let subscriptions = [("projector-balances", &scope)];
        let standing = bus.standing();
        let (stop, watching) =
            angzarr_embedded::testing::drain_to_heads(store, &standing, &subscriptions)
                .await
                .unwrap();
        let served = angzarr_embedded::testing::Tally::new();
        bus.serve(stop, served.and(watching)).await.unwrap();
        served
    });
    // The backoffs alone: the transport's polls wait `every`.
    let waited = waits.waited().into_iter().filter(|w| *w < every);
    (served, waited.collect())
}

/// The wallet's dead letters, as the store keeps them.
fn kept_letters(store: &Mem) -> Vec<AngzarrDeadLetter> {
    use angzarr_embedded::DeadLetterStore as _;
    let wallet = stream::<adapters::Wallet>();
    let stream = StreamRef::try_from(wallet.cover()).unwrap();
    block_on_ready(store.dead_letters(stream))
        .unwrap()
        .into_iter()
        .map(|kept| kept.letter)
        .collect()
}

/// Why: a served projector's retryable bug holds its event and the bus
/// hands it again on the kernel's backoff; at the cap it is dead-lettered,
/// its letter kept at the event, and the stream passes it.
#[test]
fn a_retryable_bug_is_held_on_the_bus_then_dead_lettered_at_the_cap() {
    let port = BalancePort::default();
    port.down.store(u32::MAX, Ordering::SeqCst);
    let store = Mem::new();
    let (served, waited) = served_retrying(&port, &store);
    assert_eq!(
        port.tries.load(Ordering::SeqCst),
        3,
        "a try and two retries"
    );
    assert_eq!(served.failures().len(), 3, "{:?}", served.failures());
    assert!(!waited.is_empty(), "held on a backoff");
    let letters = kept_letters(&store);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 2);
    assert!(port.lines.lock().unwrap().is_empty());
}

/// Why: a served projector that recovers before the cap projects the
/// held event, with nothing dead-lettered.
#[test]
fn a_retryable_bug_is_held_on_the_bus_until_the_projector_recovers() {
    let port = BalancePort::default();
    port.down.store(1, Ordering::SeqCst);
    let store = Mem::new();
    let (served, _) = served_retrying(&port, &store);
    assert_eq!(port.tries.load(Ordering::SeqCst), 2, "a try and a retry");
    assert_eq!(served.handled(), 2, "the wallet's two events");
    assert_eq!(*port.lines.lock().unwrap(), [(1, 5)]);
    assert!(kept_letters(&store).is_empty());
}

/// Why: on the bus too, a plain `Bug` is dead-lettered at once, tried
/// once, never held for a retry.
#[test]
fn a_plain_bug_is_dead_lettered_at_once_on_the_bus() {
    let port = BalancePort::default();
    port.fail.store(true, Ordering::SeqCst);
    let store = Mem::new();
    let (_, waited) = served_retrying(&port, &store);
    assert_eq!(port.tries.load(Ordering::SeqCst), 1, "tried once");
    assert!(waited.is_empty(), "{waited:?}");
    let letters = kept_letters(&store);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 0);
}
