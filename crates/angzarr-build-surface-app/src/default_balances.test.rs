//! The balances projector on the generated surface, registered by the
//! generated registration: run after the commit by the kernel, one
//! instance for every stream, the events its interface lists alone, and
//! its `Bug` dead-lettered, at once, or, marked retryable, retried to the
//! kernel's cap; and caught up from the store.

use angzarr_embedded::Settings;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use angzarr_embedded::angzarr_bus;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    CatchUpBehind, catch_up_request::Scope,
};
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::testing::Attended;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::{Answer, Failure, Kernel, Letter, Registry};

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
    let reports = Reports::new();
    let book = send("wallet", 1, any(Open { bonus: 5 }), None);
    let answered = reported::<adapters::Wallet>(&store, &registry, 1, book, &reports);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    let letters = letters(&store);
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].handler, "projector-balances");
    let wallet = stream::<adapters::Wallet>();
    assert_eq!(letters[0].stream, *wallet.cover());
    let failures = reports.of("projector-balances");
    assert_eq!(failures.len(), 2, "its try and its letter: {failures:?}");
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

/// A generated projector new to a store that already holds events is handed
/// them, each stream's, at the operator's catch-up, as it would have been on
/// each commit. The registry that wrote them has no projector.
#[test]
fn a_generated_projector_is_caught_up_from_the_store() {
    let plain = Arc::new(registry());
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &plain, 1, any(Open { bonus: 5 }), root()).unwrap();
    let other = Uuid::from_bytes([0x0b; 16]);
    accept::<adapters::Wallet>(&store, &plain, 2, any(Open { bonus: 7 }), other).unwrap();
    let (registry, port) = registered();
    let kernel = Attended::new(Kernel::new(Settings::new(registry)));
    let behind = Scope::Behind(CatchUpBehind { aggregate: None });
    let caught = kernel.catch_up(&store, "projector-balances", behind);
    let caught = block_on_ready(caught).unwrap();
    assert_eq!(caught.len(), 2, "{caught:?}");
    let mut cents: Vec<_> = (port.lines.lock().unwrap().iter())
        .map(|(_, cents)| *cents)
        .collect();
    cents.sort_unstable();
    assert_eq!(cents, [5, 7]);
}

// ------------------------------------------------------------ retryable

/// What [`opened_retrying`] came to: what the call answered, the bus's
/// reports, its dead letters and the waits.
struct Opened {
    answered: Result<Answer, Failure<Infallible>>,
    failed: Vec<angzarr_bus::Failed>,
    letters: Vec<Letter>,
    waited: Vec<Duration>,
}

/// The wallet at [`root`] opened with a bonus of 5 through a kernel
/// retrying as [`two_retries`], the balances projector on `port`
/// registered, its handlers running.
fn opened_retrying(port: &BalancePort) -> Opened {
    let projectors = Projectors {
        balances: DefaultBalances::writing_to(port),
        ..Projectors::default()
    };
    let registry = Arc::new(generated_with(projectors));
    let (store, waits) = (Mem::new(), Arc::new(Waits::default()));
    let reports = Reports::new();
    let kernel = Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .on_retryable(two_retries())
            .time_with(waits.clone()),
    ))
    .told(reports.told());
    let book = send("wallet", 1, any(Open { bonus: 5 }), None);
    let answered = block_on(kernel.handle::<adapters::Wallet, _>(&store, book, now(1)));
    Opened {
        answered,
        failed: reports.failed(),
        letters: letters(&store),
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
/// event is dead-lettered, its cause the projector's own code,
/// reported to the host, never the caller's.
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
    assert!(
        waited.starts_with(&[10, 20].map(Duration::from_millis)),
        "{waited:?}"
    );
    assert_eq!(letters[0].failures, 3, "{letters:?}");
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
        ..
    } = opened_retrying(&port);
    assert!(answered.is_ok(), "the call's own answer: {answered:?}");
    assert_eq!(failures.len(), 2, "its try and its letter: {failures:?}");
    assert_eq!(port.tries.load(Ordering::SeqCst), 1, "tried once");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].failures, 1);
}

/// Why (ruling 676): two seats, two regions or two prices are one component with
/// two values, not two declarations of the same. Each stands under a name of its
/// own, which its positions and its dead letters are kept under; the declared name
/// is the one it has unless another is given. One name for two is refused.
#[test]
fn one_projector_stands_twice_each_with_its_own_name_and_value() {
    let (near, far) = (BalancePort::default(), BalancePort::default());
    let mut registry = Registry::new();
    let twice = |registry: &mut Registry| -> Result<(), angzarr_embedded::Misconfigured> {
        let far = adapters::Balances(DefaultBalances::writing_to(&far));
        registry
            .with(adapters::Wallet(
                crate::default_wallet::DefaultWallet::default(),
            ))?
            .with(adapters::Balances(DefaultBalances::writing_to(&near)))?
            .with_name("projector-balances-far", far)?;
        Ok(())
    };
    registry.with(twice).unwrap();
    for name in ["projector-balances", "projector-balances-far"] {
        assert_eq!(
            registry.kind_of(name),
            Some(angzarr_embedded::v1::ComponentKind::Projector)
        );
    }
    let again = adapters::Balances(DefaultBalances::default());
    let refused = registry.with_name("projector-balances-far", again).err();
    assert!(
        matches!(&refused, Some(angzarr_embedded::Misconfigured::DuplicateComponent { component })
            if component == "projector-balances-far"),
        "{refused:?}"
    );
    // With no name it would keep its positions where nobody looks for them.
    let nameless = adapters::Balances(DefaultBalances::default());
    let refused = registry.with_name("", nameless).err();
    let unnamed = angzarr_embedded::Misconfigured::Unnamed;
    assert_eq!(refused, Some(unnamed));
    far.fail.store(true, Ordering::SeqCst);

    let registry = Arc::new(registry);
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    assert_eq!(*near.lines.lock().unwrap(), [(1, 5)]);
    assert_eq!(*far.lines.lock().unwrap(), []);
    let letters = letters(&store);
    let failed: Vec<_> = letters.iter().map(|letter| &letter.handler).collect();
    assert_eq!(failed, ["projector-balances-far"]);
}
