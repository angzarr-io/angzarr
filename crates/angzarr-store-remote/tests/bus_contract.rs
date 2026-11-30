//! The generic bus's conformance suite, run over a REMOTE PROJECTOR: the
//! bus (`Hub`) is fed by the writer's push (`RemoteProjectorService.Follow`,
//! over loopback gRPC, within credit) through `RemoteProjectorTransport`,
//! catches up and recovers by reading the writer's store through
//! `RemoteStore`'s `EventRead` (`GetEvents`, `ListStreams`), and keeps its
//! own positions, dead letters and policy outputs in a store of its own.
//! The harness is angzarr-bus's reference run (tests/contract.rs there) with
//! the store split by role; every check is the in-process check, unchanged.
//! The writer is a real SQLite file whose commits are published to the hub
//! as the kernel's projector step does.
//!
//! The pull transport's suite (`transport_contract!`) is not run: a remote
//! projector's transport is the push `Transport`, which the bus suite
//! exercises through the hub.

mod support;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::coded_diagnostic::{Arg, Diagnostic, Report};
use angzarr_bus::contract::{
    Brokerish, Carry, Delivery, Domains, Failing, Harness, React, Scripted, Sink, Wake,
};
use angzarr_bus::{
    Admitted, Answer, Dispatch, Handler, Hub, Item, Pumped, Recover, Recovered, Resolve,
    RetryPolicy, Scope, StorePages, StoreRead, Timer, Transport,
};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::{
    Append, BoxFuture, EventStore, PositionKey, PositionStore, Processed, StoreError, StreamRef,
    Write,
};
use angzarr_proto::ids::policy_command_id;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{event_page, CommandCause, Cover, EventMeta, EventPage, EventRef};
use angzarr_store_remote::{RemoteProjectorTransport, RemoteStore};
use angzarr_store_sqlite::SqliteStore;
use prost_types::Any;
use support::{serve, Served};

/// A subscription a bus refuses: a second of a name, or a policy whose
/// positions cannot be committed with its outputs.
#[derive(Debug)]
struct Taken(String, &'static str);

impl Taken {
    fn name(name: &str) -> Taken {
        Taken(name.to_string(), "angzarr-bus-test-taken")
    }

    fn not_atomic(name: &str) -> Taken {
        Taken(name.to_string(), "angzarr-bus-test-not-atomic")
    }
}

impl fmt::Display for Taken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        angzarr_bus::coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Taken {
    fn code(&self) -> &str {
        self.1
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("name", Arg::Str(self.0.clone()))]
    }
}

/// The reference dispatch's policy.
struct Policy {
    name: String,
    source: String,
    react: Arc<dyn React>,
}

/// The subscriber's own store: positions, dead letters, policy outputs.
type Store = FaultyStore<SqliteStore>;

/// The reference dispatch. See the module.
struct Reference<'s> {
    store: &'s Store,
    letters: &'s AtomicUsize,
}

impl Dispatch for Reference<'_> {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Refused = Taken;
    type Error = StoreError;

    fn admit(&self, handler: &Handler<Self::Projector, Policy>) -> Result<Admitted, Taken> {
        Ok(match handler {
            Handler::Projector { scope, projector } => Admitted {
                name: projector.0.clone(),
                scope: scope.clone(),
            },
            Handler::Policy(policy) => Admitted {
                name: policy.name.clone(),
                scope: Scope::domain(&policy.source),
            },
        })
    }

    fn taken(&self, name: &str) -> Taken {
        Taken::name(name)
    }

    fn non_atomic_policy(&self, name: &str) -> Taken {
        Taken::not_atomic(name)
    }

    async fn missing<'a>(
        &'a self,
        _: &'a Handler<Self::Projector, Policy>,
        _: &'a str,
        _: &'a Cover,
        _: u64,
        _: u64,
    ) -> Result<(), StoreError> {
        self.lettered();
        Ok(())
    }

    async fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        _: &'a str,
        item: Item<'a>,
    ) -> Answer {
        let stream = item.stream.clone();
        let delivery = Delivery::Event {
            stream,
            sequence: item.sequence,
        };
        match projector.1.handle(delivery).await {
            Ok(()) => Answer::Handled,
            Err(Failing::Retryable(report)) if !item.last => Answer::Held(report),
            Err(Failing::Retryable(report) | Failing::Bug(report)) => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                Answer::Passed(report)
            }
        }
    }

    async fn react<'a>(&'a self, policy: &'a Policy, name: &'a str, item: Item<'a>) -> Answer {
        let trigger = EventRef {
            stream: Some(item.stream.clone()),
            sequence: item.sequence,
        };
        let position = [(item.stream, item.sequence + 1)];
        let roots = match policy.react.react(&trigger).await {
            Ok(roots) => roots,
            Err(report) => {
                self.letters.fetch_add(1, Ordering::SeqCst);
                return match self.output(name, &position, None).await {
                    Ok(()) => Answer::Passed(report),
                    Err(error) => Answer::Held(Report::of(&error)),
                };
            }
        };
        if roots.is_empty() {
            return match self.output(name, &position, None).await {
                Ok(()) => Answer::Handled,
                Err(error) => Answer::Held(Report::of(&error)),
            };
        }
        let last = roots.len() - 1;
        for (index, root) in roots.into_iter().enumerate() {
            let target = Cover {
                domain: "target".to_string(),
                root: Some(root),
                edition: item.stream.edition.clone(),
            };
            let id = policy_command_id(&trigger, name, index as u32).unwrap_or_default();
            let positions = match index == last {
                true => &position[..],
                false => &[],
            };
            if let Err(error) = self.output(name, positions, Some((&target, id))).await {
                return Answer::Held(Report::of(&error));
            }
        }
        Answer::Handled
    }
}

impl Reference<'_> {
    /// A dead letter kept.
    fn lettered(&self) {
        self.letters.fetch_add(1, Ordering::SeqCst);
    }

    /// One output to `target` under `id`, unless it landed already, with
    /// `positions` (each the policy's next sequence on a stream), as one
    /// write; with no output, the positions alone.
    async fn output(
        &self,
        name: &str,
        positions: &[(&Cover, u64)],
        target: Option<(&Cover, angzarr_proto::v1::Uuid)>,
    ) -> Result<(), StoreError> {
        let keyed: Vec<(PositionKey<'_>, u64)> = (positions.iter())
            .map(|(stream, next)| {
                let stream = StreamRef::try_from(*stream)?;
                Ok((
                    PositionKey {
                        handler: name,
                        stream,
                    },
                    *next,
                ))
            })
            .collect::<Result<_, StoreError>>()?;
        let Some((target, id)) = target else {
            return self.store.write(Write::positions(&keyed)).await.map(drop);
        };
        let sref = StreamRef::try_from(target)?;
        let uuid = angzarr_proto::uuid::Uuid::from_bytes(id.to_bytes().unwrap_or_default());
        if !self.store.find_command(sref, uuid).await?.is_empty() {
            if keyed.is_empty() {
                return Ok(());
            }
            return self.store.write(Write::positions(&keyed)).await.map(drop);
        }
        let head = self.store.read(sref, 0, None).await?.next_sequence;
        let page = [page(head, Some(id))];
        let write = Write {
            events: Some(Append {
                stream: sref,
                expected: head,
                pages: &page,
            }),
            positions: &keyed,
            ..Write::default()
        };
        self.store.write(write).await.map(drop)
    }
}

/// An event at `sequence`, caused by command `id` if any.
fn page(sequence: u64, id: Option<angzarr_proto::v1::Uuid>) -> EventPage {
    EventPage {
        sequence,
        body: Some(event_page::Body::Event(Any {
            type_url: "type.googleapis.com/angzarr.bus.test.Happened".to_string(),
            value: Vec::new(),
        })),
        meta: Some(EventMeta {
            causation: id.map(|id| {
                Causation::Command(CommandCause {
                    command_id: Some(id),
                })
            }),
            ..EventMeta::default()
        }),
    }
}

/// The reference run: the writer's file served, the subscriber's store
/// apart. `served` is last, so it drops after what reads it.
struct Run {
    /// The subscriber's own store (its file, never the writer's).
    store: Arc<Store>,
    remote: RemoteStore,
    /// The next this many reads of the bus's recovery and resolution fail.
    reads_down: AtomicU32,
    letters: AtomicUsize,
    commands: AtomicU64,
    _own: test_dir::TestDir,
    served: Served,
}

/// How long a check may wait: a check takes milliseconds, so a hang is a
/// quick failure.
const DEADLINE: Duration = Duration::from_secs(3);

/// The bus's retry cap in the reference run.
const CAP: u32 = 2;

/// The reference run's retry policy: two retries, each a millisecond after
/// (the bus waits on the runtime's real clock here: the transport is real
/// I/O, so the clock cannot be paused).
fn retry() -> RetryPolicy {
    RetryPolicy {
        cap: Some(CAP),
        initial: Duration::from_millis(1),
        multiplier: 1.0,
        max: Duration::from_millis(1),
        jitter: 0.0,
    }
}

/// A timer on the runtime's clock: the bus's own waits (where it retries
/// what it could not read).
#[derive(Clone, Copy)]
struct Sleeps;

impl Timer for Sleeps {
    fn after(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }
}

/// The reads that recover and resolve for the bus: the writer's, through
/// `RemoteStore`, failing as many times as the run says (the `GetEvents`
/// that cannot be reached).
struct Faulted<'h> {
    inner: StoreRead<'h, RemoteStore>,
    down: &'h AtomicU32,
}

/// Whether one of `down` is left, spending it.
fn spend(down: &AtomicU32) -> bool {
    let spent = down.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        left.checked_sub(1)
    });
    spent.is_ok()
}

fn unreachable() -> StoreError {
    StoreError::Unavailable(angzarr_ports::Cause::new("angzarr-bus-test-store-down", []))
}

/// [`Faulted`]'s recovery.
struct FaultedPages<'a> {
    inner: StorePages<'a, RemoteStore>,
    down: &'a AtomicU32,
}

impl Recover for Faulted<'_> {
    type Error = StoreError;
    type Pages<'a>
        = FaultedPages<'a>
    where
        Self: 'a;

    fn recover<'a>(&'a self, stream: &'a Cover, from: u64, to: u64) -> FaultedPages<'a> {
        FaultedPages {
            inner: self.inner.recover(stream, from, to),
            down: self.down,
        }
    }
}

impl angzarr_bus::Pages for FaultedPages<'_> {
    type Error = StoreError;

    async fn next(&mut self) -> Option<Result<Recovered, StoreError>> {
        match spend(self.down) {
            true => Some(Err(unreachable())),
            false => self.inner.next().await,
        }
    }
}

impl Resolve for Faulted<'_> {
    type Error = StoreError;

    async fn resolve(
        &self,
        stream: &Cover,
        sequence: u64,
    ) -> Result<Option<EventPage>, StoreError> {
        match spend(self.down) {
            true => Err(unreachable()),
            false => self.inner.resolve(stream, sequence).await,
        }
    }
}

impl Run {
    async fn start() -> Run {
        let served = serve("remote-bus").await;
        let own = test_dir::TestDir::new("remote-bus-subscriber");
        let store = Arc::new(FaultyStore::new(
            SqliteStore::open(&own.path().join("own.db")).await.unwrap(),
        ));
        let remote = served.remote().await;
        Run {
            store,
            remote,
            reads_down: AtomicU32::new(0),
            letters: AtomicUsize::new(0),
            commands: AtomicU64::new(0),
            _own: own,
            served,
        }
    }

    /// The subscriber's store, apart from every fault.
    fn own(&self) -> &SqliteStore {
        self.store.inner()
    }

    /// A hub over `transport`, pumped: its positions in the faulty store,
    /// its recovery and resolution reading the memory store beneath, a
    /// reader apart from the position store.
    fn hub<T: Transport>(&self, transport: T, carry: Carry) -> ReferenceBus<'_, T> {
        let reads = Faulted {
            inner: StoreRead::new(&self.remote),
            down: &self.reads_down,
        };
        let carried = Brokerish::new(transport, carry);
        let hub = Hub::reading(carried, &*self.store, self.reference(), reads, Sleeps);
        hub.retrying(retry(), || 0.0)
    }

    fn reference(&self) -> Reference<'_> {
        Reference {
            store: &self.store,
            letters: &self.letters,
        }
    }

    /// The writer's pages of `stream`.
    async fn written(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        let writer = &self.served.writer.store;
        EventStore::read(writer, sref, 0, None).await.unwrap().pages
    }

    /// The subscriber's own pages of `stream` (a policy's outputs).
    async fn pages(&self, stream: &Cover) -> Vec<EventPage> {
        let sref = StreamRef::try_from(stream).unwrap();
        EventStore::read(self.own(), sref, 0, None)
            .await
            .unwrap()
            .pages
    }
}

type ReferenceBus<'h, T> = Hub<'h, Brokerish<T>, Store, Reference<'h>, Faulted<'h>>;

impl Harness for Run {
    type Projector = (String, Arc<dyn Sink>);
    type Policy = Policy;
    type Bus<'h> = ReferenceBus<'h, RemoteProjectorTransport<Store>>;
    type Scripted<'h> = ReferenceBus<'h, Pumped<Scripted>>;

    fn domains(&self) -> Domains {
        Domains {
            first: "first".to_string(),
            second: "second".to_string(),
            target: "target".to_string(),
        }
    }

    /// A push transport has no poll: `wake` is moot, every delivery is the
    /// writer's push (or the catch-up it announces).
    fn bus(&self, _wake: Wake, carry: Carry) -> Self::Bus<'_> {
        self.hub(
            RemoteProjectorTransport::new(&self.remote, Arc::clone(&self.store)),
            carry,
        )
    }

    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_> {
        self.hub(Pumped::new(transport), carry)
    }

    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector {
        (name.to_string(), sink)
    }

    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Policy {
        Policy {
            name: name.to_string(),
            source: source.to_string(),
            react,
        }
    }

    async fn append(&self, stream: &Cover) {
        let head = {
            let sref = StreamRef::try_from(stream).unwrap();
            EventStore::head(&self.served.writer.store, sref)
                .await
                .unwrap()
                .next_sequence
        };
        let n = self.commands.fetch_add(1, Ordering::SeqCst);
        let id = angzarr_proto::v1::Uuid::from_bytes(u128::from(n + 1).to_be_bytes());
        let sref = StreamRef::try_from(stream).unwrap();
        let writer = &self.served.writer;
        let page = [page(head, Some(id))];
        writer
            .store
            .write(Write::append(sref, head, &page))
            .await
            .unwrap();
        // The kernel's projector step: the committed book, to the hub.
        angzarr_bus::RemoteProjector::publish(
            &*self.served.hub,
            &angzarr_proto::v1::EventBook {
                cover: Some(stream.clone()),
                pages: page.to_vec(),
                next_sequence: head + 1,
                snapshot: None,
            },
        );
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        let sref = StreamRef::try_from(stream).unwrap();
        self.served.writer.purge(sref).await;
    }

    /// What landed on `stream`: a policy's outputs (`target`) in the
    /// subscriber's own store, every other stream in the writer's.
    async fn landed(&self, stream: &Cover) -> Vec<EventPage> {
        match stream.domain == "target" {
            true => self.pages(stream).await,
            false => self.written(stream).await,
        }
    }

    async fn position_rows(&self, name: &str) -> usize {
        self.own().processed(name).await.unwrap().len()
    }

    async fn position(&self, name: &str, stream: &Cover) -> u64 {
        let stream = StreamRef::try_from(stream).unwrap();
        let at = PositionKey {
            handler: name,
            stream,
        };
        self.own().position(at).await.unwrap()
    }

    async fn rewind(&self, name: &str, stream: &Cover, to: u64) {
        record(self.own(), name, stream, to).await;
    }

    fn fail_position_commit(&self, outputs: usize) {
        let sound = std::iter::repeat_n(Fault::Sound, outputs.saturating_sub(1));
        self.store.fail(sound.chain([Fault::Unavailable]));
    }

    fn fail_reads(&self, times: u32) {
        self.reads_down.store(times, Ordering::SeqCst);
    }

    fn retry_cap(&self) -> u32 {
        CAP
    }

    async fn dead_letters(&self) -> usize {
        self.letters.load(Ordering::SeqCst)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(tokio::time::sleep(DEADLINE))
    }
}

/// Subscription `name`'s position on `stream` written at `mark`.
async fn record(store: &SqliteStore, name: &str, stream: &Cover, mark: u64) {
    let sref = StreamRef::try_from(stream).unwrap();
    let positions = [(
        PositionKey {
            handler: name,
            stream: sref,
        },
        mark,
    )];
    store.write(Write::positions(&positions)).await.unwrap();
}

mod bus {
    use super::Run;
    angzarr_bus::bus_contract!(#[tokio::test], Run::start().await);
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test], Run::start().await);
}
