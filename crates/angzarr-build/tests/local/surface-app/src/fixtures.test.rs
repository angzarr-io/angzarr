//! What the tests share: the registry of the app's components, books as a
//! client sends them, and two ways to run them: the pipeline on one stream
//! in memory, with no store (`Stream::execute`, test support), and the
//! kernel over angzarr-ports' in-memory store, as an application does.

use std::convert::Infallible;

use angzarr_embedded::markup::{self, DomainMessage};
use angzarr_embedded::testing::{MemoryStore, block_on_ready};
use angzarr_embedded::v1::{
    ClientProvenance, CommandBook, CommandPage, Cover, EventPage, Uuid, command_page,
};
use angzarr_embedded::{
    Aggregate, Answer, Any, EventStore, Executed, Failure, Kernel, MemoryDeadLetters, Payload,
    Registry, Rejected, Sampled, Stream, StreamRef, Timestamp, Upcaster,
};

use crate::adapters;
use crate::default_wallet::{DefaultWallet, WalletConfig};
use crate::domain::WalletRefused;

/// The stream every test runs on, unless it says otherwise.
pub fn root() -> Uuid {
    Uuid::from_bytes([0x0a; 16])
}

pub fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// A domain value as the `Any` it travels as.
pub fn any<M: DomainMessage>(message: M) -> Any {
    markup::pack_message(&message)
}

/// The generated aggregates, each registered by its generated function,
/// the wallet's handed a factory of its implementation built with
/// `config` (the dependency the host builds, IoC audit F23), and the
/// tally, written by hand, by its proto name.
pub fn configured(config: WalletConfig) -> Registry {
    use angzarr_embedded::GeneratedDescriptors as _;
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, move || DefaultWallet::with(config.clone())).unwrap();
    crate::register_lamp(&mut registry, crate::default_lamp::DefaultLamp::default).unwrap();
    crate::register_pot(&mut registry, crate::default_pot::DefaultPot::default).unwrap();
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

/// Every generated component, each registered by its generated function
/// (IoC audit F23): the projectors the ones `projectors` holds, built by
/// the test with the ports it reads, every other its first implementation.
pub fn generated_with(projectors: Projectors) -> Registry {
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, DefaultWallet::default).unwrap();
    crate::register_lamp(&mut registry, crate::default_lamp::DefaultLamp::default).unwrap();
    crate::register_pot(&mut registry, crate::default_pot::DefaultPot::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    crate::register_buy_in_wallet_policy(
        &mut registry,
        crate::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy::default(),
    )
    .unwrap();
    crate::register_balances(&mut registry, projectors.balances).unwrap();
    crate::register_lights(&mut registry, projectors.lights).unwrap();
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
        }),
    }
}

/// Execute `book` (command `n`, sampled at `n` seconds) on `stream`: the
/// events it committed, as the `Any`s they are stored as, or why it was
/// refused.
pub fn execute<D: Aggregate>(
    stream: &mut Stream<D>,
    registry: &Registry,
    n: u8,
    book: CommandBook,
) -> Result<Vec<Any>, Box<Failure<Rejected>>> {
    let sampled = Sampled {
        now: at(i64::from(n)),
        command_id: Uuid::from_bytes([0x07; 16]),
    };
    let log = MemoryDeadLetters::new();
    let executed = block_on_ready(stream.execute(book, registry, &sampled, &log));
    match executed.map_err(Box::new)? {
        Executed::Applied(events) => Ok(events.iter().map(|e| e.event().to_any()).collect()),
        Executed::Duplicate(_) => panic!("command {n} is new"),
    }
}

/// Run command `n` on `stream`, as [`execute`], with no correlation.
/// (Failures are boxed: a `Failure` is large.)
pub fn run<D: Aggregate>(
    stream: &mut Stream<D>,
    registry: &Registry,
    n: u8,
    payload: Any,
) -> Result<Vec<Any>, Box<Failure<Rejected>>> {
    execute(stream, registry, n, send(D::NAME, n, payload, None))
}

/// A fresh stream of `D` at [`root`].
pub fn stream<D: Aggregate>() -> Stream<D> {
    Stream::new(root(), None).unwrap()
}

/// A wallet opened with `bonus` by command 1.
pub fn opened(registry: &Registry, bonus: i64) -> Stream<adapters::Wallet> {
    let mut wallet = stream();
    run(&mut wallet, registry, 1, any(crate::domain::Open { bonus })).unwrap();
    wallet
}

/// The wallet's typed refusal `failure` holds, decoded from the object it
/// travels as. Panics on any other failure.
#[track_caller]
pub fn refusal(failure: Box<Failure<Rejected>>) -> WalletRefused {
    match *failure {
        Failure::Rejected(rejected) => rejected
            .refusal::<WalletRefused>()
            .expect("the wallet's typed refusal"),
        other => panic!("refused by the aggregate, not {other:?}"),
    }
}

/// The store the kernel runs on in these tests: angzarr-ports' in memory.
pub type Mem = MemoryStore;

/// What a call sampled at `n` seconds samples.
pub fn sampled(n: u8) -> Sampled {
    Sampled {
        now: at(i64::from(n)),
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// Handle `book` (sampled at `n` seconds) through the kernel and `store`,
/// as an application does, retrying nothing; `log` gets the dead letters.
pub fn handle<D: Aggregate>(
    store: &Mem,
    registry: &Registry,
    log: &MemoryDeadLetters,
    n: u8,
    book: CommandBook,
) -> Result<Answer, Box<Failure<Infallible>>> {
    let kernel = Kernel::new(registry)
        .log_with(log)
        .on_retryable(angzarr_embedded::OnRetryable {
            max_retries: 0,
            ..angzarr_embedded::OnRetryable::default()
        });
    block_on_ready(kernel.handle::<D, _>(store, book, &sampled(n))).map_err(Box::new)
}

/// Command `n`, `payload`, to the `D` stream at `root`, handled as
/// [`handle`] handles it; panics if it is refused.
pub fn accept<D: Aggregate>(
    store: &Mem,
    registry: &Registry,
    n: u8,
    payload: Any,
    root: Uuid,
) -> Result<(), Box<Failure<Infallible>>> {
    let mut book = send(D::NAME, n, payload, None);
    book.cover.as_mut().unwrap().root = Some(root);
    let log = MemoryDeadLetters::new();
    match handle::<D>(store, registry, &log, n, book)? {
        Answer::Accepted(_) => Ok(()),
        Answer::Refused(rejected) => panic!("command {n} is accepted, not {rejected:?}"),
    }
}

/// The stored pages of the stream at `cover`; `None` when it has none.
pub fn pages(store: &Mem, cover: &Cover) -> Option<Vec<EventPage>> {
    let stream = StreamRef::try_from(cover).unwrap();
    let slice = block_on_ready(store.read(stream, 0, None)).unwrap();
    (slice.next_sequence > 0).then_some(slice.pages)
}
