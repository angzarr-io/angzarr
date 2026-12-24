//! One open store, with no App around it.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::{Mark, Park, Waiting};
use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
use angzarr_embedded::v1::{Cover, HeldStream, ReadinessCondition};
use angzarr_embedded::{
    DeadLetter, DeadLetterAt, EventStore, Kernel, Registry, Settings, StoreError, StreamRef, Write,
    WriteWatches, Written,
};
use angzarr_ports::contract::{dead_letter, main_stream};
use angzarr_ports::memory::MemoryStore;

use super::{Open, Opening};
use crate::app::tests::fixtures::{descriptor, Meeting, Rendezvous, MET};
use crate::described::Described as _;

/// The policy whose readiness is read, of the aggregate `table`.
const HANDLER: &str = "table-ledger";

/// An application of one aggregate, `table`, and one policy of it.
fn registry() -> Registry {
    let mut registry = Registry::new();
    let table = Meeting(Arc::new(Rendezvous::of(1)));
    registry
        .command_handler("table", table, descriptor("table"))
        .unwrap();
    let met = MET.trim_start_matches('/');
    let policy = PolicyDispatch::new(HANDLER)
        .on_event("table", met, |_, _| unreachable!("no event is handed"));
    registry.dispatch_policy(policy).unwrap();
    registry
}

/// `store`, open, with the application's settings and nothing else of it.
fn opened(store: MemoryStore) -> Open<MemoryStore> {
    let settings = Arc::new(Settings::new(registry()));
    let conditions = RuntimeConditions::new();
    let kernel = Kernel::of_store(&settings, "memory");
    let backoff = settings.retryable().backoff;
    let opening = Opening {
        settings,
        watches: WriteWatches::new(conditions.clone()),
        conditions,
        wedged_write_factor: 1,
        backoff,
        spawn: crate::counted::current(),
        report: crate::report::unheard(),
        may_block: true,
    };
    opening.open("memory", kernel, store)
}

/// What the store says of `HANDLER` at the start of `stream`: it waits
/// there for `waiting`, and `letters` park it.
async fn waits(
    store: &MemoryStore,
    stream: StreamRef<'_>,
    waiting: Waiting,
    letters: &[DeadLetter],
) -> Result<Written, StoreError> {
    let marks = [Mark {
        stream,
        expected: 0,
        next: 0,
        waiting: Some(waiting),
    }];
    let parks: Vec<Park<'_>> = (0..letters.len())
        .map(|letter| Park { stream, letter })
        .collect();
    let write = Write {
        marks: &marks,
        dead_letters: letters,
        parks: &parks,
        ..Write::by(HANDLER)
    };
    store.write(write).await
}

fn held(stream: Cover, code: &str, parked: bool, target: &str) -> HeldStream {
    HeldStream {
        stream: Some(stream),
        code: code.to_string(),
        parked,
        target_aggregate: target.to_string(),
    }
}

/// Why: what one store's readiness says is that store's alone, so a fault
/// in it must show with nothing else built: no start or stores by key.
/// A handler that failed on two streams, one parked by its letter and one
/// to be tried again, its target being away, must report both, each with the code that stopped it,
/// whether a person is awaited and the aggregate it waits for, or an operator reads "ready" from a
/// handler that is stuck. A stream it only has work left on is no failure
/// and is not named, nor is one of an aggregate the application has no
/// more, which would keep it degraded for good.
#[tokio::test]
async fn an_open_store_reports_its_readiness_without_an_app() {
    let store = MemoryStore::new();
    let (parked, away, behind) = (
        main_stream("table", 1),
        main_stream("table", 2),
        main_stream("table", 3),
    );
    let failed = |code: &str| Waiting::Failed(code.to_string());
    let target = || Waiting::of("toy-target-away", Some("kitchen"));
    let letter = [dead_letter(parked, DeadLetterAt::Sequence(0), HANDLER, 1)];
    (waits(&store, parked, failed("toy-broken"), &letter).await).unwrap();
    (waits(&store, away, target(), &[]).await).unwrap();
    (waits(&store, behind, Waiting::Unfinished, &[]).await).unwrap();
    // Its aggregate is no longer the application's: nobody can hand it on.
    let gone = main_stream("chair", 1);
    let letter = [dead_letter(gone, DeadLetterAt::Sequence(0), HANDLER, 2)];
    (waits(&store, gone, failed("toy-broken"), &letter).await).unwrap();
    let open = opened(store);

    let ready = open.readiness(HANDLER).await.unwrap().expect("a policy");

    assert_eq!(
        ready.held,
        [
            held(parked.to_cover(), "toy-broken", true, ""),
            held(away.to_cover(), "toy-target-away", false, "kitchen"),
        ]
    );
    let conditions: Vec<_> = ready.conditions().collect();
    assert_eq!(conditions, [ReadinessCondition::Degraded]);
    assert_eq!(ready.unreplayed_letters, 2);
    assert_eq!(open.readiness("nowhere").await, Ok(None));
}
