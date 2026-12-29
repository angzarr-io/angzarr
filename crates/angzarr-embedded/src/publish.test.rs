//! Why: the live feed carries what the store committed, and only that, in
//! commit order; a broker that will not take a publish never undoes or
//! fails the commit, since the store holds what it did not take. A publish
//! that fails is retried as the kernel retries, then reported (the owner's
//! ruling).

use crate::toys::Declares as _;
use crate::Settings;
use angzarr_proto::time::SignedDuration;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::metrics::{Measure, Recorder as Measured};

use crate::testing::Ready as _;
use crate::toys::{
    at, command, cover, opened, pages, registry, Account, AccountCmd, Bookkeeping, BrokerDown,
    Edit as _,
};
use crate::v1::Cover;
use crate::{Kernel, Payload as _};

/// A broker that records what it is given, and whether the store held each
/// page when it was published.
struct Recorder {
    store: Arc<MemoryStore>,
    failing: bool,
    published: Mutex<Vec<(Cover, Vec<u64>, bool)>>,
}

impl Recorder {
    fn new(store: &Arc<MemoryStore>, failing: bool) -> Recorder {
        Recorder {
            store: Arc::clone(store),
            failing,
            published: Mutex::default(),
        }
    }

    fn published(&self) -> Vec<(Cover, Vec<u64>, bool)> {
        self.published.lock().unwrap().clone()
    }
}

impl angzarr_bus::Publish for Recorder {
    type Error = BrokerDown;

    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        published: &'a [crate::v1::EventPage],
    ) -> impl std::future::Future<Output = Result<(), Self::Error>> + angzarr_ports::MaybeSend + 'a
    {
        let held = pages(&self.store, stream);
        let committed = (published.iter()).all(|page| held.contains(page));
        let sequences = published.iter().map(|page| page.plain_sequence()).collect();
        (self.published.lock().unwrap()).push((stream.clone(), sequences, committed));
        std::future::ready(match self.failing {
            true => Err(BrokerDown::at(
                published
                    .first()
                    .map_or(0, crate::v1::EventPage::plain_sequence),
            )),
            false => Ok(()),
        })
    }
}

fn deposit() -> crate::v1::CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(5).into_any()).id(7)
}

fn ledger() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(crate::toys::ledger_root()),
        edition: None,
    }
}

#[test]
fn every_step_is_published_after_its_commit_in_commit_order() {
    let mut registry = registry();
    registry.declared_policy(Bookkeeping).unwrap();
    let registry = Arc::new(registry);
    let store = Arc::new(MemoryStore::new());
    opened(&store, &registry, 1, 0);
    let recorder = Arc::new(Recorder::new(&store, false));
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).publish_to(recorder.clone()),
    ));
    let account_head = pages(&store, &cover("account", 1)).len() as u64;
    kernel
        .handle::<Account, _>(&store, deposit(), at(30))
        .ready()
        .unwrap();
    let ledger_head = pages(&store, &ledger()).len() as u64;
    assert_eq!(
        recorder.published(),
        [
            (cover("account", 1), vec![account_head], true),
            (ledger(), vec![ledger_head - 1], true),
        ],
        "the command's events, then its policy step's, each once committed"
    );
}

/// Waits that end at once, each kept; no jitter.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

impl crate::Time for Waits {
    fn sleep(&self, backoff: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// Why: the kernel hands the store port its own seams, so a publish the
/// broker refuses is retried with the kernel's retry settings, waited out
/// on the kernel's timer, and alerted at each one whose quick tries are spent; and
/// the commits stand. It is no measure: a broker that is away has one of its own, and
/// what sends to it is no event handler
/// (`docs/design/measures.md` 2 and 5 of angzarr-project).
#[test]
fn a_publish_the_broker_refuses_leaves_the_commit_standing_and_is_reported_through_the_kernel() {
    let registry = Arc::new(registry());
    let store = Arc::new(MemoryStore::new());
    opened(&store, &registry, 1, 0);
    let recorder = Arc::new(Recorder::new(&store, true));
    let (waits, measured) = (Arc::new(Waits::default()), Arc::new(Measured::new()));
    let retry = crate::OnRetryable {
        max_retries: 1,
        backoff: crate::Backoff {
            initial: SignedDuration::from_millis(5),
            jitter: 0.0,
            ..crate::OnRetryable::default().backoff
        },
        ..crate::OnRetryable::default()
    };
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .publish_to(recorder.clone())
            .on_retryable(retry)
            .time_with(waits.clone())
            .metrics(measured.clone()),
    ));
    let before = pages(&store, &cover("account", 1)).len();
    let logged = crate::testing::Logged::new();
    let handled = tracing::dispatcher::with_default(&logged.dispatch(), || {
        kernel
            .handle::<Account, _>(&store, deposit(), at(30))
            .ready()
    });
    assert!(handled.is_ok(), "the commit stands");
    assert_eq!(pages(&store, &cover("account", 1)).len(), before + 1);
    assert_eq!(recorder.published().len(), 2, "tried, and tried again");
    assert_eq!(*waits.0.lock().unwrap(), [Duration::from_millis(5)]);
    let given_up = logged.of(crate::log::PUBLISH);
    assert_eq!(given_up.len(), 1, "{given_up:?}");
    assert_eq!(given_up[0].level, tracing::Level::ERROR);
    assert_eq!(given_up[0].field(crate::log::ATTEMPTS), Some("2"));
    let measures = measured.measures();
    let of_a_message = |one: &Measure| {
        matches!(
            one,
            Measure::CausationDepth { .. } | Measure::MessageTook { .. }
        )
    };
    assert!(measures.iter().all(of_a_message), "{measures:?}");
}

/// Why: the kernel holds a broker as `&dyn Publishes`, so the broker's
/// typed error is erased there, once; erased, it keeps what its reader
/// needs: its code and args (the report's reason and error) and its
/// `source` chain (the client library's own error under it).
#[test]
fn a_brokers_error_is_erased_with_its_code_args_and_source() {
    let store = Arc::new(MemoryStore::new());
    opened(&store, &Arc::new(registry()), 1, 0);
    let account = cover("account", 1);
    let committed = pages(&store, &account);
    let recorder = Recorder::new(&store, true);
    let publishes: &dyn crate::Publishes = &recorder;
    let failed = publishes.publish_committed(&account, &committed).ready();
    let failure = failed.expect_err("the broker refused");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&*failure),
        BrokerDown::CODE
    );
    assert_eq!(failure.to_string(), "toy-broker-down sequence=0");
    let source = std::error::Error::source(&*failure).map(ToString::to_string);
    assert_eq!(source.as_deref(), Some("connection refused"));
}
