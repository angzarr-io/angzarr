//! The coordinator-contract tier, run: every scenario of the
//! `angzarr-project` package's `features/coordinator-contract/` that
//! is not tagged ([`tags`]) runs against angzarr-embedded's kernel, through
//! the [`world::Coordinator`] world and the step modules; one with a step
//! that matches no binding, or a step that fails, fails the run. A tagged
//! scenario is not run, and the run lists it with its tag; with
//! `SPEC_RUN_TAGGED=1` in the environment every scenario runs, tagged or
//! not, to see which tags no longer hold. And the handler-contract tier's
//! `compensation.feature`, every scenario
//! of it, against the markup's compensation tooling ([`compensation`]).

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use cucumber::writer::Stats as _;
use cucumber::World as _;

#[path = "answer.test.rs"]
mod answer;
#[path = "business.test.rs"]
mod business;
#[path = "compensation.test.rs"]
mod compensation;
#[path = "manager.test.rs"]
mod manager;
#[path = "policy.test.rs"]
mod policy;
#[path = "tags.test.rs"]
mod tags;
#[path = "world.test.rs"]
mod world;

#[path = "steps/admission.test.rs"]
mod admission;
#[path = "steps/answer_declarations.test.rs"]
mod answer_declarations;
#[path = "steps/bus_delivery.test.rs"]
pub(crate) mod bus_delivery;
#[path = "steps/catch_up.test.rs"]
pub(crate) mod catch_up;
#[path = "steps/conflict.test.rs"]
mod conflict;
#[path = "steps/dead_letters.test.rs"]
mod dead_letters;
#[path = "steps/deliveries.test.rs"]
mod deliveries;
#[path = "steps/edition_admin.test.rs"]
pub(crate) mod edition_admin;
#[path = "steps/edition_life.test.rs"]
mod edition_life;
#[path = "steps/editions.test.rs"]
pub(crate) mod editions;
#[path = "steps/facts.test.rs"]
mod facts;
#[path = "steps/history.test.rs"]
mod history;
#[path = "steps/inputs.test.rs"]
mod inputs;
#[path = "steps/logs.test.rs"]
mod logs;
#[path = "steps/metrics.test.rs"]
mod metrics;
#[path = "steps/outcomes.test.rs"]
mod outcomes;
#[path = "steps/pm_events.test.rs"]
pub(crate) mod pm_events;
#[path = "steps/policies.test.rs"]
pub(crate) mod policies;
#[path = "steps/policy_facts.test.rs"]
pub(crate) mod policy_facts;
#[path = "steps/process_managers.test.rs"]
mod process_managers;
#[path = "steps/processed.test.rs"]
pub(crate) mod processed;
#[path = "steps/refusals.test.rs"]
pub(crate) mod refusals;
#[path = "steps/root_fields.test.rs"]
mod root_fields;
#[path = "steps/script.test.rs"]
mod script;
#[path = "steps/streams.test.rs"]
mod streams;
#[path = "steps/subscriptions.test.rs"]
pub(crate) mod subscriptions;
#[path = "steps/sync_modes.test.rs"]
mod sync_modes;
#[path = "steps/upcasting.test.rs"]
mod upcasting;
#[path = "steps/versions.test.rs"]
mod versions;

/// Where the coordinator-contract tier is: the `angzarr-project` package's.
fn features() -> String {
    format!("{}/coordinator-contract", angzarr_project::FEATURES_DIR)
}

/// The handler-contract tier's compensation.feature, the one file of that
/// tier this crate binds.
fn compensation_feature() -> String {
    format!(
        "{}/handler-contract/compensation.feature",
        angzarr_project::FEATURES_DIR
    )
}

/// Wakes the thread blocked in [`block_on`].
struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Run `future` to its end on this thread, parking it while the future
/// waits: cucumber's runner needs no runtime of its own, and the kernel
/// over the in-memory store never waits on I/O.
fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        thread::park();
    }
}

/// Whether this build has the purge capability: the scenarios that purge run
/// only then.
const PURGES: bool = cfg!(feature = "purge");

/// The scenarios whose steps purge a stream (processed_state.feature: the
/// record outliving a purge, a purged stream handed its tombstone, a purge
/// keeping its stream, a repeat purge, an edition's purge).
const PURGE_SCENARIOS: &[&str] = &[
    "C-0771", "C-0772", "C-0773", "C-0880", "C-0881", "C-0882", "C-1087",
];

/// The tier, run: every untagged scenario passes.
#[test]
fn coordinator_contract() {
    let run_tagged = std::env::var_os("SPEC_RUN_TAGGED").is_some();
    let writer = block_on(
        world::Coordinator::cucumber()
            .with_default_cli()
            .before(|_, _, scenario, world| {
                world.row = tags::values(scenario);
                Box::pin(std::future::ready(()))
            })
            .fail_on_skipped()
            .filter_run(features(), move |_, _, scenario| {
                (run_tagged || tags::of(scenario).is_none())
                    && (PURGES
                        || !tags::id(scenario).is_some_and(|id| PURGE_SCENARIOS.contains(&id)))
            }),
    );
    print!("{}", tags::listing(&features()));
    assert!(
        !writer.execution_has_failed(),
        "{} scenarios failed ({} steps failed, {} skipped), {} parsing errors: see the output above",
        writer.scenarios_stats().failed,
        writer.steps_stats().failed,
        writer.steps_stats().skipped,
        writer.parsing_errors(),
    );
}

/// compensation.feature's rows not run, by key, and why.
const COMPENSATION_TAGGED: &[(&str, tags::Tag)] = &[(
    "C-0792#2",
    tags::Tag {
        name: "unbound_reason_key",
        why: "the refusal's spec key, ANGZARR_REASON_UNDO_TARGETS_COMMAND (decision 14.157): the tooling still answers its crate's code",
    },
)];

/// compensation.feature, run: every scenario passes but the rows of
/// [`COMPENSATION_TAGGED`].
#[test]
fn compensation_tooling() {
    let run_tagged = std::env::var_os("SPEC_RUN_TAGGED").is_some();
    let writer = block_on(
        compensation::Shipment::cucumber()
            .with_default_cli()
            .fail_on_skipped()
            .filter_run(compensation_feature(), move |_, _, scenario| {
                let key = tags::key(scenario);
                run_tagged
                    || !COMPENSATION_TAGGED
                        .iter()
                        .any(|(tagged, _)| key.as_deref() == Some(*tagged))
            }),
    );
    for (key, tag) in COMPENSATION_TAGGED {
        println!("compensation: @{} {key}: {}", tag.name, tag.why);
    }
    assert!(
        !writer.execution_has_failed(),
        "{} scenarios failed ({} steps failed, {} skipped), {} parsing errors: see the output above",
        writer.scenarios_stats().failed,
        writer.steps_stats().failed,
        writer.steps_stats().skipped,
        writer.parsing_errors(),
    );
}
