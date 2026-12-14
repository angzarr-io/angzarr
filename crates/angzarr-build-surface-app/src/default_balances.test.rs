//! The balances projector on the generated surface, registered by the
//! generated registration: run after the commit by the kernel, one
//! instance for every stream, the events its interface lists alone, and
//! its `Bug` dead-lettered, at once, or, marked retryable, retried to the
//! kernel's cap, inline and on a bus; or caught up from the store, built
//! from its generated descriptor.

use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{self, Bus as _};
use angzarr_embedded::angzarr_router::router::DynProjectorHandler;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::markup::Projected;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::AngzarrDeadLetter;
use angzarr_embedded::v1::Uuid;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::{
    Answer, Bus, CatchUp, Failure, GeneratedDescriptors as _, Host, Kernel, MemoryDeadLetters,
    OnRetryable, Registry, StreamRef, Wait,
};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The generated registration, the balances projector handed a port the
/// test holds, which it returns.
fn registered() -> (Registry, BalancePort) {
    let port = BalancePort::default();
    let projectors = Projectors {
        balances: DefaultBalances::writing_to(&port),
        ..Projectors::default()
    };
    (generated_with(projectors), port)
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
/// by the events' stream, and answered with the caller's
/// `Failure::Projection`, its report UNHANDLED_HANDLER_ERROR, the
/// projector's own code its cause; the events stay committed.
#[test]
fn a_projectors_bug_is_dead_lettered() {
    let (registry, port) = registered();
    port.fail.store(true, Ordering::SeqCst);
    let store = Mem::new();
    let failed = accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 5 }), root());
    let failure = *failed.expect_err("the projector failed");
    let letters = failure.dead_letters();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].letter.source_component, "projector-balances");
    let wallet = stream::<adapters::Wallet>();
    assert_eq!(&letters[0].stream, wallet.cover());
    let Failure::Projection { failures, .. } = &failure else {
        panic!("a failing projection is the caller's Failure::Projection, not {failure:?}");
    };
    assert_eq!(
        failures[0].1.code(),
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"
    );
    let report = failures[0].1.to_string();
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
    let registry = registry();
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
    let mut catch_up = CatchUp::new(&sources, Projected::new(descriptor.name, projector)).unwrap();
    let caught = block_on_ready(catch_up.step(&store, registry.catalog())).unwrap();
    assert!(caught.failures().is_empty(), "{:?}", caught.failures());
    assert_eq!(caught.handed().len(), 2, "{:?}", caught.handed());
    let mut lines = port.lines.lock().unwrap().clone();
    lines.sort_by_key(|(_, cents)| *cents);
    assert_eq!(lines.iter().map(|(_, c)| *c).collect::<Vec<_>>(), [5, 7]);
}

// ------------------------------------------------------------ retryable

/// Waits that end as soon as everything else ready has run (one yield),
/// each backoff kept: the kernel's and the bus's timer, so every retry
/// runs now and in order, and a bus's poll loop never starves its
/// deliveries.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

/// Pending once, waking itself; then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Waits {
    fn waited(&self) -> Vec<Duration> {
        self.0.lock().unwrap().clone()
    }
}

impl Wait for Waits {
    fn wait(&self, backoff: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(YieldOnce(false))
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// Two retries, 10 ms doubling, no jitter.
fn two_retries() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        initial_backoff: Duration::from_millis(10),
        multiplier: 2.0,
        max_backoff: Duration::from_secs(1),
        jitter: 0.0,
        ..OnRetryable::default()
    }
}

/// The wallet at [`root`] opened with a bonus of 5 through a kernel
/// retrying as [`two_retries`], the balances projector on `port`
/// registered inline: what the call answered, its dead letters and the
/// waits.
fn opened_retrying(
    port: &BalancePort,
) -> (
    Result<Answer, Failure<Infallible>>,
    Vec<AngzarrDeadLetter>,
    Vec<Duration>,
) {
    let projectors = Projectors {
        balances: DefaultBalances::writing_to(port),
        ..Projectors::default()
    };
    let registry = generated_with(projectors);
    let (store, log, waits) = (Mem::new(), MemoryDeadLetters::new(), Waits::default());
    let kernel = Kernel::new(&registry)
        .log_with(&log)
        .on_retryable(two_retries())
        .wait_with(&waits);
    let book = send("wallet", 1, any(Open { bonus: 5 }), None);
    let answered = block_on(kernel.handle::<adapters::Wallet, _>(&store, book, &sampled(1)));
    (answered, log.letters(), waits.waited())
}

/// Why: a projector whose port is down for now marks its bug retryable
/// (`Bug::retryable`, UNAVAILABLE), and the kernel runs it again after
/// each backoff rather than dead-lettering an event a retry would have
/// projected: two failed tries, then the balance written, no letter.
#[test]
fn a_retryable_bug_is_retried_inline_until_the_projector_recovers() {
    let port = BalancePort::default();
    port.down.store(2, Ordering::SeqCst);
    let (answered, letters, waited) = opened_retrying(&port);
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
/// projector's own code, and the caller answered `Failure::Projection`.
#[test]
fn a_retryable_bug_is_dead_lettered_inline_at_the_cap() {
    let port = BalancePort::default();
    port.down.store(u32::MAX, Ordering::SeqCst);
    let (answered, letters, waited) = opened_retrying(&port);
    let Err(Failure::Projection { failures, .. }) = &answered else {
        panic!("a projection failed to its cap, not {answered:?}");
    };
    let report = failures[0].1.to_string();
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
    let (answered, letters, waited) = opened_retrying(&port);
    assert!(
        matches!(answered, Err(Failure::Projection { .. })),
        "{answered:?}"
    );
    assert_eq!(port.tries.load(Ordering::SeqCst), 1, "tried once");
    assert!(waited.is_empty(), "{waited:?}");
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].retry_count, 0);
}

/// Run `future` on this thread to its end, parked while it waits, woken
/// by its own wakes: the bus needs no runtime of angzarr's.
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
}

/// The wallet at [`root`] opened with a bonus of 5 with no projector,
/// then the balances projector on `port` served on a bus over the store,
/// retrying as [`two_retries`], until it is at the wallet's head, over
/// `store`: what the bus served and its backoffs.
fn served_retrying(port: &BalancePort, store: &Mem) -> (angzarr_bus::Served, Vec<Duration>) {
    let registry = registry();
    accept::<adapters::Wallet>(store, &registry, 1, any(Open { bonus: 5 }), root()).unwrap();
    let waits = Waits::default();
    let kernel = Kernel::new(&registry)
        .on_retryable(two_retries())
        .wait_with(&waits);
    let clock = || at(50);
    let every = Duration::from_secs(3600);
    let host = Host::new(
        store,
        &kernel,
        &clock,
        &waits,
        every,
        angzarr_bus::Following::FullScan,
    );
    let mut bus = Bus::new(host);
    let projector = adapters::Balances(DefaultBalances::writing_to(port));
    let projector: Box<dyn DynProjectorHandler> =
        Box::new(Projected::new("projector-balances", projector));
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
        let (stop, watching) = angzarr_bus::drain_to_heads(store, &subscriptions)
            .await
            .unwrap();
        bus.serve(stop, watching).await.unwrap()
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
