//! How long an App's business logic may take, and what becomes of a call that
//! takes longer. The clock is the test's, and logic that hangs is a thread that
//! blocks until the test lets it go.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService, IngesterService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, IngesterDescriptor};
use angzarr_embedded::{Answer, Failure, KernelError, Misconfigured, Registry, Time as _};
use coded_diagnostic::Diagnostic as _;

use super::tests::fixtures::{book, decided, descriptor, no_facts, MET, VERSION};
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
        let answered = app.handle(command).await;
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
        let cases = [("order", "given up", seconds(2)), ("payment", how, passed)];
        // On a clock each: what one's call still sleeps would else be taken for
        // the other's.
        for (component, how, passed) in cases {
            let clock = ManualClock::new();
            let app = slow(&clock, &[("order", takes), ("payment", takes)])
                .logic_within(Some(seconds(2)))
                .component_within("payment", own);
            let app = Arc::new(app.start().await.expect("the app starts"));
            let answered = sent(&app, &clock, component);
            clock.advance_ending(passed);
            assert_eq!(answered.await, (passed, how), "{component}");
        }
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
    let app = slow(&clock, &[("order", takes)]).logic_within(None::<TimeLimit>);
    let app = Arc::new(app.start().await.expect("the app starts"));
    let order = sent(&app, &clock, "order");
    clock.advance_ending(takes);
    assert_eq!(order.await, (takes, "accepted"));
}

/// An ingester that nobody runs.
struct Feed;

macro_rules! unasked {
    ($($call:ident($request:ty) -> $answer:ty),+ $(,)?) => {
        $(fn $call<'a>(
            &'a self,
            _: &'a $request,
            _: Deadline,
        ) -> BoxFuture<'a, Result<$answer, CodedError>> {
            unreachable!("the application is refused")
        })+
    };
}

impl IngesterService for Feed {
    unasked! {
        read(cpb::ReadRequest) -> cpb::ReadResponse,
        positions(cpb::FeedPositionsRequest) -> cpb::FeedPositionsResponse,
        advance(cpb::FeedAdvanceRequest) -> cpb::FeedAdvanceResponse,
    }
}

/// Why: a limit set under a name that is misspelt, or an ingester's, whose reads
/// have none, would hold nothing, and nobody would know until a component hangs.
#[tokio::test]
async fn a_limit_for_a_component_that_has_none_is_refused_at_start() {
    for component in ["ordr", "feed"] {
        let clock = ManualClock::new();
        let mut registry = Registry::new();
        let feed = ComponentDescriptor {
            name: "feed".to_string(),
            rules_version: VERSION.to_string(),
            kind: Some(component_descriptor::Kind::Ingester(IngesterDescriptor {
                sends: vec!["test.meet.v1.Met".to_string()],
            })),
        };
        registry.described_ingester(feed, Feed).unwrap();
        let store = Arc::new(MemoryStore::new());
        let app = App::builder(store, registry, clock).spawn_on(crate::counted::current());
        let refused = app
            .component_within(component, None::<TimeLimit>)
            .start()
            .await;
        let cause = match refused.err().expect("refused") {
            crate::HostError::Register { cause } => cause,
            other => panic!("{other:?}"),
        };
        assert_eq!(cause.code(), "ANGZARR_REASON_COMPONENT_NOT_DECLARED");
        let component = component.to_string();
        let named = Misconfigured::UnknownComponent { component };
        assert_eq!(cause.to_string(), named.to_string());
    }
}

/// Why (ruling 544): a negative limit counts as zero, and so is refused as zero
/// is, by the same name: a sum that went wrong is no limit that anyone meant.
#[tokio::test]
async fn a_negative_limit_is_refused_as_zero_is() {
    let negative = Some(SignedDuration::from_nanos(-1));
    let app = |clock| slow(clock, &[("order", seconds(0))]);
    let clock = ManualClock::new();
    for (set, limit) in [
        (app(&clock).logic_within(negative), "logic_within"),
        (app(&clock).sync_within(negative), "sync_within"),
        (
            app(&clock).component_within("order", negative),
            "component_within(order)",
        ),
    ] {
        let refused = set.start().await.err().expect("refused").to_string();
        let expected = format!("angzarr-embedded-zero-limit limit={limit}");
        assert!(refused.contains(&expected), "{refused}");
    }
}

/// Why (ruling 538): a limit of zero gives every call up almost at once, which
/// nobody wants: whoever wants no limit says `None`. Taken, it would look like a
/// component that never answers. The refusal names the limit that is to be changed.
#[tokio::test]
async fn a_limit_of_zero_is_refused_at_start() {
    type Set = fn(AppBuilder<Arc<MemoryStore>>) -> AppBuilder<Arc<MemoryStore>>;
    let zero = Some(Duration::ZERO);
    let cases: [(Set, &str); 3] = [
        (|app| app.logic_within(Some(Duration::ZERO)), "logic_within"),
        (|app| app.sync_within(Some(Duration::ZERO)), "sync_within"),
        (
            |app| app.component_within("order", Some(Duration::ZERO)),
            "component_within(order)",
        ),
    ];
    for (set, limit) in cases {
        let clock = ManualClock::new();
        let refused = set(slow(&clock, &[("order", seconds(0))])).start().await;
        let cause = match refused.err().expect("refused") {
            crate::HostError::Register { cause } => cause,
            other => panic!("{other:?}"),
        };
        let expected = format!("angzarr-embedded-zero-limit limit={limit}");
        assert_eq!(cause.to_string(), expected);
    }
    // What is said last counts, and `None` is no limit.
    let clock = ManualClock::new();
    let app = slow(&clock, &[("order", seconds(0))]);
    let app = app.logic_within(zero).sync_within(zero);
    let app = app.component_within("order", zero);
    let app = app
        .logic_within(None::<TimeLimit>)
        .sync_within(None::<TimeLimit>);
    let app = app
        .component_within("order", None::<TimeLimit>)
        .start()
        .await;
    assert!(app.is_ok(), "{:?}", app.err());
}
