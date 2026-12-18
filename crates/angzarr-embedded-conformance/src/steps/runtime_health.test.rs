//! runtime_health.feature, C-1194 (decision 14.164; `health.md` §5,
//! refused at open): an embedded runtime is an App (angzarr-embedded-host)
//! started by its host, so "a runtime started on" a store is an
//! `AppBuilder::start` over a resolver whose store answers its open with
//! the refusal the Given names, as the reference adapter does
//! (angzarr-store-sqlite's own tests prove its open answers them). The
//! start fails with `HostError::Store`, carrying the refusal,
//! and the runtime's conditions, which its host serves from before the
//! start, never leave STARTING.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::Cause;
use angzarr_embedded::v1::RuntimeCondition;
use angzarr_embedded::StoreError;
use angzarr_embedded_host::{App, HostError, Stores, TokioSpawn};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(r"^a store that (.+)$", |w, c| {
        a_refusing_store(w, c.arg(0));
        done()
    }),
    when(r"^a runtime is started on it$", |w, _| {
        started_on_it(w);
        done()
    }),
    then(
        r"^the start fails and the runtime never reports ready$",
        |w, _| {
            start_fails(w);
            done()
        },
    ),
];

/// What a runtime-health scenario set up, and what its start came to.
#[derive(Default)]
pub(crate) struct Started {
    /// The refusal the store answers its open with.
    refusal: Option<StoreError>,
    /// The start's refusal, if it was refused, and the runtime's
    /// conditions after it.
    came_to: Option<(Option<HostError>, RuntimeConditions)>,
}

/// One store, resumed at start, that refuses its open.
struct Refusing(StoreError);

impl Stores for Refusing {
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

/// The refusal a store whose state is `refusal` answers its open with.
fn refusal_of(refusal: &str) -> StoreError {
    let cause = |code: &'static str| Cause::new(code, []);
    match refusal {
        "has migrations pending that the open does not run" => {
            StoreError::MigrationsPending { pending: 1 }
        }
        "needs a backup before its open that cannot be created" => StoreError::BackupUncreatable {
            target: "store.db.bak".to_string(),
            cause: cause("conformance-backup-uncreatable"),
        },
        "is damaged" => StoreError::Damaged {
            cause: cause("conformance-not-a-database"),
        },
        other => panic!("no store refusal is spoken of as {other:?}"),
    }
}

fn a_refusing_store(w: &mut Coordinator, refusal: String) {
    w.started.refusal = Some(refusal_of(&refusal));
}

fn started_on_it(w: &mut Coordinator) {
    let refusal = (w.started.refusal.clone()).expect("a Given names the store's refusal");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    let builder = App::builder(Refusing(refusal), w.registry())
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())));
    let conditions = builder.runtime_conditions();
    let refused = runtime.block_on(builder.start()).err();
    w.started.came_to = Some((refused, conditions));
}

fn start_fails(w: &mut Coordinator) {
    let refusal = (w.started.refusal.clone()).expect("a Given names the store's refusal");
    let (refused, conditions) = (w.started.came_to.as_ref()).expect("the runtime was started");
    let Some(HostError::Store { cause }) = refused else {
        panic!("the start fails with the store's refusal: {refused:?}");
    };
    assert_eq!(cause.to_string(), refusal.to_string(), "the refusal whole");
    assert!(conditions.holds(RuntimeCondition::Starting));
    assert!(!conditions.statuses().readiness, "never ready");
}
