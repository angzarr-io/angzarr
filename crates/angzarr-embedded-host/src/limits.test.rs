//! How long an App's business logic may take, and what becomes of a call that
//! takes longer. The clock is the test's, and logic that hangs is a thread that
//! blocks until the test lets it go.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::{Answer, Failure, KernelError, Misconfigured, Registry, Time as _};
use coded_diagnostic::Diagnostic as _;

use super::tests::fixtures::{book, decided, descriptor, no_facts, MET, VERSION};
use super::tests::sampled;
use super::{App, AppBuilder};
use crate::clock::ManualClock;

const MEET: &str = "/test.meet.v1.Meet";

/// Logic that answers each command once `takes` has passed on the clock.
struct Slow {
    clock: Arc<ManualClock>,
    takes: Duration,
}

impl CommandHandlerService for Slow {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async {
            self.clock.sleep(self.takes).await;
            Ok(decided(MET, VERSION))
        })
    }

    fn record<'a>(
        &'a self,
        request: &'a cpb::RecordRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(std::future::ready(no_facts(request)))
    }
}

/// An App on `clock` whose aggregates each take their time.
fn slow(clock: &Arc<ManualClock>, aggregates: &[(&str, Duration)]) -> AppBuilder<Arc<MemoryStore>> {
    let mut registry = Registry::new();
    for (name, takes) in aggregates {
        let logic = Slow {
            clock: Arc::clone(clock),
            takes: *takes,
        };
        registry
            .command_handler(name, logic, descriptor(name))
            .unwrap();
    }
    App::builder(Arc::new(MemoryStore::new()), registry, Arc::clone(clock))
        .spawn_on(crate::counted::current())
}

/// What a command to `aggregate` came to, and when on `clock`.
fn sent(
    app: &Arc<App<Arc<MemoryStore>>>,
    clock: &Arc<ManualClock>,
    aggregate: &str,
) -> impl Future<Output = (Duration, &'static str)> {
    let (app, clock) = (Arc::clone(app), Arc::clone(clock));
    let command = book(aggregate, 1, 1, MEET);
    let sent = tokio::spawn(async move {
        let answered = app.handle(command, &sampled(1)).await;
        let how = match answered {
            Ok(Answer::Accepted(_)) => "accepted",
            Err(Failure::Kernel(KernelError::HandlerUnavailable { cause, .. })) => {
                assert_eq!(cause, "timeout");
                "given up"
            }
            Ok(Answer::Refused(refused)) => panic!("{refused}"),
            Err(failure) => panic!("{failure:?}"),
        };
        (clock.elapsed(), how)
    });
    async { sent.await.expect("answered") }
}

const fn seconds(many: u64) -> Duration {
    Duration::from_secs(many)
}

/// Why (C-2306): one slow component must not have the limit of every other
/// raised for it, and one that takes minutes by design may have none.
#[tokio::test(flavor = "multi_thread")]
async fn a_component_is_given_up_after_its_own_limit_or_the_applications() {
    for (takes, own, how, passed) in [
        (seconds(3), Some(seconds(5)), "accepted", seconds(3)),
        (seconds(10), Some(seconds(5)), "given up", seconds(5)),
        (seconds(600), None, "accepted", seconds(600)),
    ] {
        let clock = ManualClock::new();
        let app = slow(&clock, &[("order", takes), ("payment", takes)])
            .logic_within(Some(seconds(2)))
            .component_within("payment", own);
        let app = Arc::new(app.start().await.expect("the app starts"));
        let order = sent(&app, &clock, "order");
        clock.advance_ending(seconds(2));
        assert_eq!(order.await, (seconds(2), "given up"));
        let began = clock.elapsed();
        let payment = sent(&app, &clock, "payment");
        clock.advance_ending(passed);
        assert_eq!(payment.await, (began + passed, how));
    }
}

/// Why (C-2307): a host that says nothing of a limit must not have a component
/// that hangs hold its callers for good, nor one that is merely slow given up.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_word_of_a_limit_a_call_is_given_up_after_thirty_seconds() {
    for (takes, how, passed) in [
        (seconds(29), "accepted", seconds(29)),
        (seconds(31), "given up", seconds(30)),
    ] {
        let clock = ManualClock::new();
        let app = slow(&clock, &[("order", takes)]).start().await;
        let app = Arc::new(app.expect("the app starts"));
        let order = sent(&app, &clock, "order");
        clock.advance_ending(passed);
        assert_eq!(order.await, (passed, how));
    }
}

/// Why (C-2306): a host that wants no limit has none.
#[tokio::test(flavor = "multi_thread")]
async fn an_application_told_to_have_no_limit_waits_as_long_as_a_call_takes() {
    let clock = ManualClock::new();
    let takes = seconds(600);
    let app = slow(&clock, &[("order", takes)]).logic_within(None);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let order = sent(&app, &clock, "order");
    clock.advance_ending(takes);
    assert_eq!(order.await, (takes, "accepted"));
}

/// Why: a limit set under a name that is misspelt would hold nothing, and nobody
/// would know until a component hangs.
#[tokio::test]
async fn a_limit_for_a_component_that_is_not_there_is_refused_at_start() {
    let clock = ManualClock::new();
    let app = slow(&clock, &[("order", Duration::ZERO)]);
    let refused = app.component_within("ordr", None).start().await;
    let cause = match refused.err().expect("refused") {
        crate::HostError::Register { cause } => cause,
        other => panic!("{other:?}"),
    };
    assert_eq!(cause.code(), "ANGZARR_REASON_COMPONENT_NOT_DECLARED");
    let component = "ordr".to_string();
    let named = Misconfigured::UnknownComponent { component };
    assert_eq!(cause.to_string(), named.to_string());
}
