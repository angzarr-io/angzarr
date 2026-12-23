//! angzarr core's bus conformance suite (`angzarr_bus::contract`), run
//! against the bus hosted on a kernel over the in-memory store: projector
//! subscriptions of the suite's sink, and policy subscriptions of its
//! policy, whose outputs are ledger records the kernel routes.

use crate::Settings;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::contract::{
    Aggregates, Brokerish, Carry, Delivery, Failing, Harness, React, Scripted, Sink, Wake,
};
use angzarr_bus::{Pumped, RetryPolicy, StoreTransport};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_router::cpb::{self, ProjectRequest, ProjectResponse};
use angzarr_router::cpb::{PolicyService, ProjectorService};
use angzarr_router::error::{CodedError, RetryableStatus};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use coded_diagnostic::Diagnostic as _;

use crate::toys::prelude::*;
use crate::toys::{at, command, instant, ledger, no_retries, Account, AccountCmd, Edit, Shelf};
use crate::v1::{Cover, EventPage, EventRef};
use crate::{
    pack, Bus, Host, Kernel, MemoryDeadLetters, Payload as _, Processed, StoreFed, Time, Timestamp,
};

/// The suite's sink, as the router's projector port.
struct Sinking {
    name: String,
    sink: Arc<dyn Sink>,
}

impl ProjectorService for Sinking {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            let Some(page) = book.pages.first() else {
                return Ok(ProjectResponse::default());
            };
            let delivery = Delivery::Event {
                stream,
                sequence: page.plain_sequence(),
            };
            match self.sink.handle(delivery).await {
                Ok(()) => Ok(ProjectResponse::default()),
                Err(Failing::Bug(report)) => Err(passed_failure(report.code())),
                Err(Failing::Retryable(report)) => Err(CodedError::retryable_bug(
                    RetryableStatus::Unavailable,
                    report.code(),
                    [],
                )),
            }
        })
    }
}

impl crate::toys::Named for Sinking {
    fn name(&self) -> &str {
        &self.name
    }
}

/// The failure of a component's own the served bus dead-letters and passes,
/// which is what the suite states of one: an input it cannot read. Any other
/// parks its stream (decision 14.163), handed nothing more.
fn passed_failure(why: &str) -> CodedError {
    let kind = angzarr_router::error::PayloadKind::Event;
    CodedError::undecodable(kind, "/toy", "toy", why)
}

/// The suite's policy, as the router's policy component: each root it
/// answers a ledger record there.
struct Reacting {
    name: String,
    sources: Vec<String>,
    react: Arc<dyn React>,
}

impl PolicyService for Reacting {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let cause = book.pages.first().and_then(|page| page.sequence);
            let trigger = EventRef {
                stream: book.cover.clone(),
                sequence: cause,
            };
            let roots = (self.react.react(&trigger).await)
                .map_err(|report| passed_failure(report.code()))?;
            let record = pack(&ledger::Record {
                source_sequence: cause.as_ref().map_or(0, |s| s.sequence),
                cents: 0,
            });
            let outputs = roots.into_iter().map(|root| cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: Some(root),
                    ..Default::default()
                }),
                body: Some(cpb::output::Body::Command(record.clone())),
                cause,
                expected_sequence: None,
            });
            Ok(cpb::ReactResponse {
                outputs: outputs.collect(),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-relay-translates-nothing", [])) })
    }
}

impl crate::toys::Named for Reacting {
    fn name(&self) -> &str {
        &self.name
    }

    fn input_aggregates(&self) -> &[String] {
        &self.sources
    }
    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::ledger::Record)
    }
}

/// The poll the suite's buses wake on: at once, as soon as the runtime has
/// run everything else.
struct Soon;

impl Time for Soon {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::task::yield_now())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from(clock())
    }
}

/// A poll that never fires.
struct Never;

impl Time for Never {
    fn sleep(&self, _: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::UnixTime {
        crate::UnixTime::from(clock())
    }
}

/// The bus's retry cap in this run: two retries, a millisecond after.
const CAP: u32 = 2;

fn retry() -> RetryPolicy {
    RetryPolicy {
        cap: Some(CAP),
        backoff: angzarr_bus::Backoff {
            initial: Duration::from_millis(1),
            multiplier: 1.0,
            max: Duration::from_millis(1),
            jitter: 0.0,
        },
    }
}

fn clock() -> Timestamp {
    instant(100)
}

/// The kernel over the toy aggregates, its retries off (a failed commit is
/// handed back at once) and its dead letters logged, the store faulty on
/// demand: the bus's commits go through the faults, the suite's appends
/// and reads straight to the store.
struct Embedded {
    store: FaultyStore<MemoryStore>,
    kernel: Kernel,
    letters: Arc<MemoryDeadLetters>,
    commands: AtomicU64,
    incremental: bool,
}

impl Embedded {
    fn new() -> Embedded {
        let registry = Arc::new(crate::toys::registry());
        let letters = Arc::new(MemoryDeadLetters::new());
        let kernel = Kernel::new(
            Settings::new(registry)
                .log_with(letters.clone())
                .on_retryable(no_retries()),
        );
        Embedded {
            store: FaultyStore::new(MemoryStore::new()),
            kernel,
            letters,
            commands: AtomicU64::new(1),
            incremental: false,
        }
    }

    /// The same, its bus told which streams a commit touched.
    fn incremental() -> Embedded {
        Embedded {
            incremental: true,
            ..Embedded::new()
        }
    }

    fn memory(&self) -> &MemoryStore {
        self.store.inner()
    }
}

impl Harness for Embedded {
    type Projector = crate::Projector;
    type Policy = crate::handle::Subscribed;
    type Bus<'h> =
        crate::Bus<'h, FaultyStore<MemoryStore>, Brokerish<StoreFed<'h, FaultyStore<MemoryStore>>>>;
    type Scripted<'h> = crate::Bus<'h, FaultyStore<MemoryStore>, Brokerish<Pumped<Scripted>>>;

    fn aggregates(&self) -> Aggregates {
        Aggregates {
            first: "account".to_string(),
            second: "shelf".to_string(),
            target: "ledger".to_string(),
        }
    }

    fn bus(&self, wake: Wake, carry: Carry) -> Self::Bus<'_> {
        let wait: &dyn Time = match wake {
            Wake::Poll => &Soon,
            Wake::CommitOnly => &Never,
        };
        let following = match self.incremental {
            true => angzarr_bus::Following::Changes(self.memory()),
            false => angzarr_bus::Following::FullScan,
        };
        let every = Duration::from_secs(1);
        let host = Host::new(&self.store, &self.kernel, wait, every, following)
            .restarting(self.memory(), self.memory());
        let store =
            StoreTransport::new(&self.store, wait, every, following).pushed_by(self.memory());
        let carried = Brokerish::new(Pumped::new(store), carry);
        Bus::over(carried, host.pushed_by(self.memory()).retrying(retry()))
    }

    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_> {
        let host = Host::new(
            &self.store,
            &self.kernel,
            &Soon,
            Duration::from_secs(1),
            angzarr_bus::Following::FullScan,
        )
        .restarting(self.memory(), self.memory());
        Bus::over(
            Brokerish::new(Pumped::new(transport), carry),
            host.retrying(retry()),
        )
    }

    fn standing(&self, bus: &Self::Bus<'_>) -> angzarr_bus::Standing {
        bus.standing()
    }

    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector {
        crate::toys::held(Sinking {
            name: name.to_string(),
            sink,
        })
    }

    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Self::Policy {
        let policy = Reacting {
            name: name.to_string(),
            sources: vec![source.to_string()],
            react,
        };
        let served = crate::toys::serving_component(policy);
        let entry = served.all_policies().next().expect("the policy");
        crate::handle::Subscribed::Policy(entry.clone())
    }

    async fn append(&self, stream: &Cover) {
        let id = u128::from(self.commands.fetch_add(1, Ordering::Relaxed));
        // A new or purged stream (its last event a tombstone) is opened.
        let stored = pages(self.memory(), stream);
        let fresh = stored.last().is_none_or(angzarr_ports::tombstone::is);
        let sampled = at(10 + id as i64);
        let handled = match (stream.aggregate.as_str(), fresh) {
            ("account", true) => {
                let book = command(stream.clone(), AccountCmd::Open.to_any()).id(id);
                self.kernel
                    .handle::<Account, _>(self.memory(), book, &sampled)
                    .await
            }
            ("account", _) => {
                let book = command(stream.clone(), AccountCmd::Deposit(1).to_any()).id(id);
                self.kernel
                    .handle::<Account, _>(self.memory(), book, &sampled)
                    .await
            }
            _ => {
                let book = command(stream.clone(), crate::toys::set("tea", id as i64)).id(id);
                self.kernel
                    .handle::<Shelf, _>(self.memory(), book, &sampled)
                    .await
            }
        };
        assert!(handled.is_ok(), "the suite's append is handled");
    }

    #[cfg(feature = "purge")]
    async fn purge(&self, stream: &Cover) {
        let head = self
            .memory()
            .read(sref(stream), 0, None)
            .await
            .unwrap()
            .next_sequence;
        self.memory().purge(sref(stream), head).await.unwrap();
    }

    async fn landed(&self, stream: &Cover) -> Vec<EventPage> {
        pages(self.memory(), stream)
    }

    async fn position_rows(&self, name: &str) -> usize {
        self.memory().processed(name).ready().unwrap().len()
    }

    async fn position(&self, name: &str, stream: &Cover) -> u64 {
        position(self.memory(), name, stream)
    }

    async fn rewind(&self, name: &str, stream: &Cover, to: u64) {
        crate::testing::mark(self.memory(), name, sref(stream), to)
            .await
            .unwrap();
    }

    fn retry_cap(&self) -> u32 {
        CAP
    }

    fn fail_reads(&self, times: u32) {
        for nth in 1..=times {
            self.store.fail_read(nth);
        }
    }

    fn fail_position_commit(&self, _: usize) {
        self.store.fail([Fault::Unavailable]);
    }

    fn lose_store(&self) {
        angzarr_bus::contract::reference::lose_store(&self.store);
    }

    async fn dead_letters(&self) -> usize {
        self.letters.letters().len()
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        angzarr_bus::contract::hang(tokio::time::sleep(Duration::from_secs(20)))
    }
}

impl angzarr_bus::contract::drive::DriveHarness for Embedded {
    async fn cursor(&self) -> angzarr_ports::ChangeCursor {
        use angzarr_ports::Changes as _;
        self.memory().changes_cursor().await.unwrap()
    }

    async fn drive<'a, 'h: 'a>(
        &'a self,
        bus: &'a Self::Bus<'h>,
        since: angzarr_bus::Since<'a>,
        report: &'a mut (dyn FnMut(&angzarr_bus::Report<'_>) + Send),
    ) -> Result<(), coded_diagnostic::Report>
    where
        Self: 'h,
    {
        let driven = bus.drive(since, report).await;
        driven
            .map(drop)
            .map_err(|error| coded_diagnostic::Report::of(&error))
    }
}

/// The driven driver's checks, on the same harness, its handlers
/// registered as the served checks register them (decision 14.171).
mod driven {
    use super::Embedded;
    angzarr_bus::drive_contract!(#[tokio::test(start_paused = true)], Embedded::new());
}

mod durable_scan {
    use super::Embedded;
    angzarr_bus::bus_contract!(#[tokio::test(start_paused = true)], Embedded::new());
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test(start_paused = true)], Embedded::new());
}

/// The suite again with the bus told which streams a commit touched.
mod incremental_scan {
    use super::Embedded;
    angzarr_bus::bus_contract!(#[tokio::test(start_paused = true)], Embedded::incremental());
    #[cfg(feature = "purge")]
    angzarr_bus::bus_contract!(purge, #[tokio::test(start_paused = true)], Embedded::incremental());
}
