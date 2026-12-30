//! What the tests share: the registry of the app's components, books as a
//! client sends them, and two ways to run them: the pipeline on one stream
//! in memory, with no store (`Stream::execute`, test support), and the
//! kernel over angzarr-ports' in-memory store, as an application does;
//! and the timer and runner a retry test drives the kernel with.

use angzarr_embedded::Settings;
use angzarr_proto::time::SignedDuration;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use angzarr_embedded::angzarr_bus;
use angzarr_embedded::markup::{self, DomainMessage};
use angzarr_embedded::testing::Attended;
use angzarr_embedded::testing::{MemoryStore, block_on_ready};
use angzarr_embedded::v1::{
    ClientProvenance, CommandBook, CommandPage, Cover, EventPage, Uuid, command_page,
};
use angzarr_embedded::{
    Aggregate, Answer, Any, EventStore, Executed, Failure, Kernel, Letter, OnRetryable, Payload,
    Registry, Rejected, Stream, StreamRef, Time, Timestamp, Upcaster,
};

use crate::adapters;
use crate::default_wallet::{DefaultWallet, WalletConfig};
use crate::domain::surface::v1::WalletRefused;

/// The stream every test runs on, unless it says otherwise.
pub fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
}

pub fn at(seconds: i64) -> Timestamp {
    Timestamp::constant(seconds, 0)
}

/// A domain value as the `Any` it travels as.
pub fn any<M: DomainMessage>(message: M) -> Any {
    markup::pack_message(message)
}

/// The generated aggregates, each registered through its adapter,
/// the wallet's over its implementation built with
/// `config` (the dependency the host builds, IoC audit F23), and the
/// tally, written by hand, by its proto name.
pub fn configured(config: WalletConfig) -> Registry {
    use angzarr_embedded::GeneratedDescriptors as _;
    let mut registry = Registry::new();
    registry
        .with(crate::adapters::Wallet(DefaultWallet::with(config.clone())))
        .unwrap();
    registry
        .with(crate::adapters::Lamp(
            crate::default_lamp::DefaultLamp::default(),
        ))
        .unwrap();
    registry
        .with(crate::adapters::Pot(
            crate::default_pot::DefaultPot::default(),
        ))
        .unwrap();
    registry
        .register::<crate::tally::Tally>(
            crate::descriptors::DESCRIPTORS.descriptor("tally").unwrap(),
            Upcaster::new("tally-upcaster", "tally"),
            crate::tally::handlers,
        )
        .unwrap();
    registry
}

/// The projectors the host builds, each with the port it writes to.
#[derive(Default)]
pub struct Projectors {
    pub balances: crate::default_balances::DefaultBalances,
    pub lights: crate::default_lights::DefaultLights,
}

/// Every generated component, each registered through its adapter
/// (IoC audit F23): the projectors the ones `projectors` holds, built by
/// the test with the ports it reads, every other its first implementation.
pub fn generated_with(projectors: Projectors) -> Registry {
    let mut registry = Registry::new();
    registry
        .with(crate::adapters::Wallet(DefaultWallet::default()))
        .unwrap();
    registry
        .with(crate::adapters::Lamp(
            crate::default_lamp::DefaultLamp::default(),
        ))
        .unwrap();
    registry
        .with(crate::adapters::Pot(
            crate::default_pot::DefaultPot::default(),
        ))
        .unwrap();
    registry
        .with(crate::adapters::BuyIn(
            crate::default_buy_in::DefaultBuyIn::default(),
        ))
        .unwrap();
    registry
        .with(crate::adapters::BuyInWalletPolicy(
            crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy,
        ))
        .unwrap();
    registry
        .with(crate::adapters::LampPolicy(
            crate::default_lamp_policy::DefaultLampPolicy,
        ))
        .unwrap();
    registry
        .with(crate::adapters::Balances(projectors.balances))
        .unwrap();
    registry
        .with(crate::adapters::Lights(projectors.lights))
        .unwrap();
    registry
}

/// [`configured`] with the wallet's default configuration.
pub fn registry() -> Registry {
    configured(WalletConfig::default())
}

/// Command `n` to `aggregate`'s stream at [`root`], as a client sends it,
/// with `correlation` if given.
pub fn send(aggregate: &str, n: u8, payload: Any, correlation: Option<Uuid>) -> CommandBook {
    CommandBook {
        cover: Some(Cover {
            aggregate: aggregate.to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(payload),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            correlation_id: correlation,
            serialization: None,
        }),
    }
}

/// Execute `book` (command `n`, handled at `n` seconds) on `stream`: the
/// events it committed, as the `Any`s they are stored as, or why it was
/// refused.
pub fn execute<D: Aggregate>(
    stream: &mut Stream<D>,
    registry: &Registry,
    n: u8,
    book: CommandBook,
) -> Result<Vec<Any>, Failure<Rejected>> {
    let executed = block_on_ready(stream.execute(book, registry, now(n)));
    match executed? {
        Executed::Applied(events) => Ok(events
            .iter()
            .map(|e| e.event().clone().into_any())
            .collect()),
        Executed::Duplicate(_) => panic!("command {n} is new"),
    }
}

/// Run command `n` on `stream`, as [`execute`], with no correlation.
pub fn run<D: Aggregate>(
    stream: &mut Stream<D>,
    registry: &Arc<Registry>,
    n: u8,
    payload: Any,
) -> Result<Vec<Any>, Failure<Rejected>> {
    execute(stream, registry, n, send(D::NAME, n, payload, None))
}

/// A fresh stream of `D` at [`root`].
pub fn stream<D: Aggregate>() -> Stream<D> {
    Stream::new(root(), None).unwrap()
}

/// A wallet opened with `bonus` by command 1.
pub fn opened(registry: &Arc<Registry>, bonus: i64) -> Stream<adapters::Wallet> {
    let mut wallet = stream();
    run(
        &mut wallet,
        registry,
        1,
        any(crate::domain::surface::v1::Open { bonus }),
    )
    .unwrap();
    wallet
}

/// The wallet's typed refusal `failure` holds, decoded from the object it
/// travels as. Panics on any other failure.
#[track_caller]
pub fn refusal(failure: Failure<Rejected>) -> WalletRefused {
    match failure {
        Failure::Rejected(rejected) => {
            let refused = rejected.refusal::<WalletRefused>();
            std::sync::Arc::unwrap_or_clone(refused.expect("the wallet's typed refusal"))
        }
        other => panic!("refused by the aggregate, not {other:?}"),
    }
}

/// The store the kernel runs on in these tests: angzarr-ports' in memory.
pub type Mem = MemoryStore;

/// When the call `n` is handled: at `n` seconds.
pub fn now(n: u8) -> Timestamp {
    at(i64::from(n))
}

/// Handle `book` (at `n` seconds) through the kernel and `store`,
/// its handlers running, every reaction run before this returns, retrying
/// nothing.
pub fn handle<D: Aggregate>(
    store: &Mem,
    registry: &Arc<Registry>,
    n: u8,
    book: CommandBook,
) -> Result<Answer, Failure<Infallible>> {
    reported::<D>(store, registry, n, book, &Reports::new())
}

/// [`handle`], the handlers' failures kept in `reports`.
pub fn reported<D: Aggregate>(
    store: &Mem,
    registry: &Arc<Registry>,
    n: u8,
    book: CommandBook,
    reports: &Reports,
) -> Result<Answer, Failure<Infallible>> {
    let kernel = Attended::new(Kernel::new(Settings::new(registry.clone()).on_retryable(
        angzarr_embedded::OnRetryable {
            max_retries: 0,
            ..angzarr_embedded::OnRetryable::default()
        },
    )))
    .told(reports.told());
    block_on_ready(kernel.handle::<D, _>(store, book, now(n)))
}

/// Command `n`, `payload`, to the `D` stream at `root`, handled as
/// [`handle`] handles it; panics if it is refused.
pub fn accept<D: Aggregate>(
    store: &Mem,
    registry: &Arc<Registry>,
    n: u8,
    payload: Any,
    root: Uuid,
) -> Result<(), Failure<Infallible>> {
    let mut book = send(D::NAME, n, payload, None);
    book.cover.as_mut().unwrap().root = Some(root);
    match handle::<D>(store, registry, n, book)? {
        Answer::Accepted(_) => Ok(()),
        Answer::Refused(rejected) => panic!("command {n} is accepted, not {rejected:?}"),
    }
}

/// Every dead letter `store` holds.
pub fn letters(store: &Mem) -> Vec<Letter> {
    use angzarr_embedded::DeadLetterStore as _;
    block_on_ready(store.letters(None, None, None, 10)).expect("read")
}

/// The stored pages of the stream at `cover`; `None` when it has none.
pub fn pages(store: &Mem, cover: &Cover) -> Option<Vec<EventPage>> {
    let stream = StreamRef::try_from(cover).unwrap();
    let slice = block_on_ready(store.read(stream, 0, None)).unwrap();
    (!slice.pages.is_empty()).then_some(slice.pages)
}

// ------------------------------------------------------------ retries

/// Waits that end as soon as everything else ready has run (one yield),
/// each backoff kept: the kernel's timer, so every retry runs now and in
/// order.
#[derive(Default)]
pub struct Waits(Mutex<Vec<Duration>>);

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
    pub fn waited(&self) -> Vec<Duration> {
        self.0.lock().unwrap().clone()
    }
}

impl Time for Waits {
    fn sleep(&self, backoff: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(YieldOnce(false))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> angzarr_embedded::Timestamp {
        angzarr_embedded::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// Two retries, 10 ms doubling, no jitter.
pub fn two_retries() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        backoff: angzarr_embedded::Backoff {
            initial: SignedDuration::from_millis(10),
            multiplier: 2.0,
            max: SignedDuration::from_secs(1),
            jitter: 0.0,
        },
        ..OnRetryable::default()
    }
}

/// Run `future` on this thread to its end, parked while it waits, woken
/// by its own wakes: the kernel needs no runtime of angzarr's.
pub fn block_on<F: Future>(future: F) -> F::Output {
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

/// The failures the handlers of an [`Attended`] reported, kept in the order
/// reported ([`Reports::told`] is its observer): a reaction's failure is
/// read here, never in a call's answer.
pub(crate) struct Reports {
    kept: Arc<Mutex<Vec<angzarr_bus::Failed>>>,
    told: angzarr_embedded::Telling,
}

impl Reports {
    /// Nothing reported yet.
    pub(crate) fn new() -> Reports {
        let kept = Arc::<Mutex<Vec<angzarr_bus::Failed>>>::default();
        let keeping = Arc::clone(&kept);
        let told = move |report: &angzarr_bus::Report<'_>| {
            let angzarr_bus::Report::Failed(failed) = report else {
                return;
            };
            keeping.lock().unwrap().push((*failed).clone());
        };
        Reports {
            kept,
            told: Arc::new(told),
        }
    }

    /// The observer an [`Attended`] is told its reports by.
    pub(crate) fn told(&self) -> angzarr_embedded::Telling {
        Arc::clone(&self.told)
    }

    /// Every failure reported, in order.
    pub(crate) fn failed(&self) -> Vec<angzarr_bus::Failed> {
        self.kept.lock().unwrap().clone()
    }

    /// The failures of subscription `name`, in order.
    pub(crate) fn of(&self, name: &str) -> Vec<angzarr_bus::Failed> {
        let failed = self.failed().into_iter();
        failed
            .filter(|failed| failed.subscription == name)
            .collect()
    }
}
