//! An application's own readiness (decision 14.164; angzarr-project's
//! `health.md` §2 to §5): STARTING from its builder to the end of its
//! start, STOPPING from its shutdown, and its calls' store outcomes
//! setting and clearing the store's conditions.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::runtime_readiness::Statuses;
use angzarr_embedded::angzarr_ports::{BoxFuture, Cause};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, RuntimeCondition, StateDescriptor,
    Uuid,
};
use angzarr_embedded::{
    Any, Failure, KernelError, Misconfigured, OnRetryable, Registry, Sampled, StoreError, Time,
    Timestamp,
};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use tokio::sync::Notify;

use crate::App;

const SEAT: &str = "test.table.v1.Seat";
const SEATED: &str = "test.table.v1.Seated";

/// A table that answers its one command with its one event.
struct Table;

impl CommandHandlerService for Table {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![Any {
                        type_url: format!("/{SEATED}"),
                        value: Default::default(),
                    }],
                    state: None,
                })),
                rules_version: "1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("it takes no facts") })
    }
}

fn registry() -> Registry {
    let descriptor = ComponentDescriptor {
        name: "Table".to_string(),
        rules_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "table".to_string(),
            state: Some(StateDescriptor {
                type_name: "test.table.v1.State".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: SEAT.to_string(),
                emits: vec![SEATED.to_string()],
                ..Default::default()
            }],
            ..AggregateDescriptor::default()
        })),
    };
    let mut registry = Registry::new();
    registry
        .command_handler("table", Table, descriptor)
        .unwrap();
    registry
}

/// Command `n` to table `n`'s stream, as a client sends it.
fn seat(n: u8) -> CommandBook {
    CommandBook {
        cover: Some(Cover {
            aggregate: "table".to_string(),
            root: Some(Uuid::from_bytes([n; 16])),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(Any {
                type_url: format!("/{SEAT}"),
                value: Default::default(),
            }),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([n; 16])),
            ..CommandPage::default()
        }),
    }
}

fn sampled(n: u8) -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// The host's timer, its waits over at once: a retry runs straight after
/// its failure, so no test waits out a backoff.
struct Instant;

impl Time for Instant {
    fn sleep(&self, _: std::time::Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

/// The host's timer, its waits held until the test opens it, then over
/// at once: a medium that refused a write is not tested until then, so the
/// only write that can land meanwhile is one the test makes. Not
/// [`Instant`] where a test reads the conditions a refused write set: a
/// test write that never waits races the read, and landing clears them
/// first. Opened before the App's shutdown, which waits out
/// each store's wedge watch, itself waiting on this timer.
#[derive(Clone, Default)]
pub(crate) struct Gated {
    open: Arc<AtomicBool>,
    opened: Arc<Notify>,
}

impl Gated {
    /// Every wait, held or to come, over at once.
    pub(crate) fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.opened.notify_waiters();
    }
}

impl Time for Gated {
    fn sleep(&self, _: std::time::Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            loop {
                let opened = self.opened.notified();
                if self.open.load(Ordering::SeqCst) {
                    return;
                }
                opened.await;
            }
        })
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
}

type Faulty = Arc<FaultyStore<MemoryStore>>;

async fn started() -> App<Faulty> {
    App::builder(
        Arc::new(FaultyStore::new(MemoryStore::new())),
        registry(),
        Instant,
    )
    // Every wait on its time is over at once, a limit's too.
    .logic_within(None)
    .spawn_on(crate::counted::current())
    .start()
    .await
    .unwrap()
}

fn conditions_of(app: &App<Faulty>) -> Vec<i32> {
    app.runtime_readiness().conditions
}

/// C-1185, C-1186, C-1199 (`health.md` §2): the host hands the builder's
/// conditions to its server before it binds, so the runtime reports
/// STARTING (alive, not ready) through its start, then ready,
/// and STOPPING (drained, still alive) from the moment its shutdown
/// begins.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_is_starting_until_started_and_stopping_from_its_shutdown() {
    let builder = App::builder(
        Arc::new(MemoryStore::new()),
        registry(),
        crate::TokioTime::new(),
    )
    .spawn_on(crate::counted::current());
    let conditions = builder.runtime_conditions();
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Starting as i32]
    );
    assert_eq!(
        conditions.statuses(),
        Statuses {
            liveness: true,
            readiness: false,
            overall: false
        }
    );
    let app = builder.start().await.unwrap();
    assert!(app.runtime_readiness().conditions.is_empty());
    assert!(
        conditions.statuses().overall,
        "the host's handle is the App's"
    );
    app.shutdown(std::time::Duration::ZERO).await;
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Stopping as i32]
    );
    assert!(conditions.statuses().liveness, "a stop is no restart");
}

/// C-1194's rule (`health.md` §2): an application whose start is refused
/// never reports ready: it stays STARTING.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_refused_at_start_never_reports_ready() {
    let builder = App::builder(
        Arc::new(MemoryStore::new()),
        registry(),
        crate::TokioTime::new(),
    );
    let conditions = builder.runtime_conditions();
    assert_eq!(
        builder.start().await.err(),
        Some(crate::HostError::Register {
            cause: coded_diagnostic::Report::of(&Misconfigured::NoSpawner)
        })
    );
    assert!(conditions.holds(RuntimeCondition::Starting));
    assert!(!conditions.statuses().readiness);
}

/// A resolver whose one store, opened at start, refuses its open with
/// `refusal`, as a store that cannot be had answers [`Stores::store`].
struct Refusing(StoreError);

impl crate::Stores for Refusing {
    type Key = ();
    type Store = Arc<MemoryStore>;

    async fn store(&self, _: &()) -> Result<Arc<MemoryStore>, StoreError> {
        Err(self.0.clone())
    }

    fn named(&self, _: &()) -> String {
        "refusing".to_string()
    }

    fn at_start(&self) -> Vec<()> {
        vec![()]
    }
}

/// The refusals a store answers its open with (`health.md` §5, refused at
/// open and damaged at open), and a permission denied on its file, which
/// the reference adapter answers in the unwritable class.
fn refusals() -> Vec<StoreError> {
    let cause = |code: &'static str| Cause::new(code, []);
    vec![
        StoreError::MigrationsPending { pending: 2 },
        StoreError::BackupUncreatable {
            target: "/srv/app/store.db.bak".to_string(),
            cause: cause("x-backup-dir-read-only"),
        },
        StoreError::Damaged {
            cause: cause("x-not-a-database"),
        },
        StoreError::unwritable(cause("x-permission-denied")),
    ]
}

/// C-1194, the owner's ruling of 2026-12-16 (decision 14.164; `health.md`
/// §5, refused at open): a store that refuses its open fails the start,
/// the refusal carried whole, and the runtime never reports ready. A
/// store whose open is refused (permission denied among them) is no
/// running store whose medium refused a write: it is never retried, so
/// it never sets UNWRITABLE, and the start does not go on without it.
/// The refusal is the host's store error, as one `run` cannot open is:
/// a store failure, never a registration's.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_refuses_its_open_fails_the_start() {
    for refusal in refusals() {
        let builder = App::builder(Refusing(refusal.clone()), registry(), Instant)
            .spawn_on(crate::counted::current());
        let conditions = builder.runtime_conditions();
        let refused = builder.start().await.err();
        let store_error = crate::HostError::Store {
            cause: coded_diagnostic::Report::of(&refusal),
        };
        assert_eq!(
            refused.as_ref().map(|e| coded_diagnostic::Report::of(e)),
            Some(coded_diagnostic::Report::of(&store_error)),
            "{refusal:?}"
        );
        assert!(conditions.holds(RuntimeCondition::Starting), "{refusal:?}");
        assert!(!conditions.statuses().readiness, "{refusal:?}");
        assert!(
            !conditions.holds(RuntimeCondition::Unwritable),
            "never retried as unwritable: {refusal:?}"
        );
    }
}

/// C-2294 and C-1188: a command whose write the store's
/// medium refuses is answered UNAVAILABLE `ANGZARR_REASON_STORE_UNAVAILABLE`
/// and reported (UNWRITABLE, with the store's failure), the application
/// staying ready and alive; the next command's write that lands clears it. The
/// medium is not tested until the end ([`Gated`]), and the command is not
/// retried in its call (no wait is taken on the held timer), so the condition
/// is read before any write can land.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_the_medium_refuses_is_reported_until_a_write_commits() {
    let timer = Gated::default();
    let once = OnRetryable {
        max_retries: 0,
        ..OnRetryable::default()
    };
    let app = App::builder(
        Arc::new(FaultyStore::new(MemoryStore::new())),
        registry(),
        timer.clone(),
    )
    .spawn_on(crate::counted::current())
    .on_retryable(once)
    .start()
    .await
    .unwrap();
    let full = StoreError::unwritable(Cause::new("x-disk-full", []));
    app.store()
        .fail(std::iter::repeat_n(Fault::Error(full), 16));
    let refused = app.handle(seat(1), &sampled(1)).await;
    let Err(Failure::Kernel(error @ KernelError::Store(StoreError::Unavailable { .. }))) = &refused
    else {
        panic!("not the store's failure: {refused:?}");
    };
    assert_eq!(
        error.as_coded().unwrap().key,
        "ANGZARR_REASON_STORE_UNAVAILABLE"
    );
    assert_eq!(
        conditions_of(&app),
        vec![RuntimeCondition::Unwritable as i32]
    );
    assert!(app.runtime_conditions().statuses().overall);

    app.store().fail([]);
    app.handle(seat(2), &sampled(2)).await.unwrap();
    assert!(conditions_of(&app).is_empty());
    timer.open();
    app.shutdown(std::time::Duration::ZERO).await;
}

/// C-1189 (`health.md` §4): lock contention sets no condition.
#[tokio::test(flavor = "multi_thread")]
async fn contention_sets_no_condition() {
    let app = started().await;
    app.store()
        .fail(std::iter::repeat_n(Fault::Unavailable, 16));
    assert!(app.handle(seat(1), &sampled(1)).await.is_err());
    assert!(conditions_of(&app).is_empty());
    assert!(app.runtime_conditions().statuses().readiness);
    app.shutdown(std::time::Duration::ZERO).await;
}

/// C-1191 (`health.md` §5): a store lost for good is answered
/// UNAVAILABLE `ANGZARR_REASON_STORE_LOST` and takes liveness down; a
/// damaged one is DATA_LOSS `ANGZARR_REASON_STORE_DAMAGED` and takes no
/// status down (C-2294).
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_store_takes_liveness_down_and_a_damaged_one_nothing() {
    for (error, key, condition, live) in [
        (
            StoreError::Lost {
                cause: Cause::new("x-moved", []),
            },
            "ANGZARR_REASON_STORE_LOST",
            RuntimeCondition::StoreLost,
            false,
        ),
        (
            StoreError::Damaged {
                cause: Cause::new("x-corrupt", []),
            },
            "ANGZARR_REASON_STORE_DAMAGED",
            RuntimeCondition::StoreDamaged,
            true,
        ),
    ] {
        let app = started().await;
        app.store()
            .fail(std::iter::repeat_n(Fault::Error(error), 16));
        let Err(Failure::Kernel(refused)) = app.handle(seat(1), &sampled(1)).await else {
            panic!("not a failure");
        };
        assert_eq!(refused.as_coded().unwrap().key, key);
        assert_eq!(conditions_of(&app), vec![condition as i32]);
        assert_eq!(app.runtime_conditions().statuses().liveness, live);
        app.shutdown(std::time::Duration::ZERO).await;
    }
}

/// Decision 14.164 (child-protocol.md §2): the names a runtime serves its
/// readiness and liveness under (angzarr-ports') are the ones the child
/// protocol declares, which a host probes a child by: one spelt otherwise
/// is a child the host finds NOT_FOUND.
#[test]
fn the_runtimes_status_names_are_the_child_protocols() {
    use angzarr_embedded::angzarr_ports::runtime_readiness;
    use angzarr_proto_transport_embedded::child_protocol;
    assert_eq!(
        runtime_readiness::READINESS_SERVICE,
        child_protocol::READINESS_SERVICE
    );
    assert_eq!(
        runtime_readiness::LIVENESS_SERVICE,
        child_protocol::LIVENESS_SERVICE
    );
}
