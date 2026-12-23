//! The coordinator-contract tier, run: every scenario of the
//! `angzarr-project` package's `features/coordinator-contract/` that
//! is not tagged ([`tags`]) runs against angzarr-embedded's kernel, through
//! the [`world::Coordinator`] world and the step modules; one with a step
//! that matches no binding, or a step that fails, fails the run. The
//! tagged scenarios then run on their own, quietly, and the run lists each
//! with its tag: one that passes fails the run, naming the tag that no
//! longer holds ([`tags::stale`]). With `SPEC_RUN_TAGGED=1` in the
//! environment the tagged run prints its scenarios as the untagged run
//! does, to see where each tag's scenario stops. And the handler-contract
//! tier's `compensation.feature`, every scenario of it, against the
//! markup's compensation tooling ([`compensation`]).

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use cucumber::writer::{self, Stats as _};

#[path = "answer.test.rs"]
mod answer;
#[path = "bind.test.rs"]
mod bind;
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
#[path = "steps/catch_up.test.rs"]
pub(crate) mod catch_up;
#[path = "steps/conflict.test.rs"]
mod conflict;
#[path = "steps/dead_letters.test.rs"]
mod dead_letters;
#[path = "steps/deliveries.test.rs"]
mod deliveries;
#[path = "steps/delivery_configurations.test.rs"]
pub(crate) mod delivery_configurations;
#[path = "steps/edition_admin.test.rs"]
pub(crate) mod edition_admin;
#[path = "steps/edition_life.test.rs"]
mod edition_life;
#[path = "steps/editions.test.rs"]
pub(crate) mod editions;
#[path = "steps/expecting.test.rs"]
pub(crate) mod expecting;
#[path = "steps/facts.test.rs"]
mod facts;
#[path = "steps/handler_failure.test.rs"]
pub(crate) mod handler_failure;
#[path = "steps/history.test.rs"]
mod history;
#[path = "steps/ingesters.test.rs"]
mod ingesters;
#[path = "steps/inputs.test.rs"]
mod inputs;
#[path = "steps/logs.test.rs"]
mod logs;
#[path = "steps/metrics.test.rs"]
mod metrics;
#[path = "steps/outcomes.test.rs"]
mod outcomes;
#[path = "steps/own_position.test.rs"]
pub(crate) mod own_position;
#[path = "steps/per_call.test.rs"]
pub(crate) mod per_call;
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
#[path = "steps/queries.test.rs"]
pub(crate) mod queries;
#[path = "steps/reactors.test.rs"]
pub(crate) mod reactors;
#[path = "steps/readiness.test.rs"]
pub(crate) mod readiness;
#[path = "steps/refusals.test.rs"]
pub(crate) mod refusals;
#[path = "steps/root_fields.test.rs"]
mod root_fields;
#[path = "steps/runtime_health.test.rs"]
pub(crate) mod runtime_health;
#[path = "steps/script.test.rs"]
mod script;
#[path = "steps/state_building.test.rs"]
pub(crate) mod state_building;
#[path = "steps/store_lost.test.rs"]
pub(crate) mod store_lost;
#[path = "steps/streams.test.rs"]
mod streams;
#[path = "steps/subscriptions.test.rs"]
pub(crate) mod subscriptions;
#[path = "steps/sync_modes.test.rs"]
pub(crate) mod sync_modes;
#[path = "steps/upcasting.test.rs"]
mod upcasting;
#[path = "steps/versions.test.rs"]
mod versions;

/// Where the coordinator-contract tier is: the `angzarr-project` package's.
fn features() -> String {
    format!("{}/coordinator-contract", angzarr_project::FEATURES_DIR)
}

/// The real filesystem, as a host hands it in: the tier is read where Cargo
/// checked the `angzarr-project` package out.
fn fs() -> file_system::Os {
    let cwd = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    file_system::Os::new(os::host(), cwd).expect("the real filesystem")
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
/// keeping its stream, a repeat purge, an edition's purge;
/// projector_own_position.feature: a purged stream's tombstone handed to a
/// projector keeping its own position).
const PURGE_SCENARIOS: &[&str] = &[
    "C-0771", "C-0772", "C-0773", "C-0880", "C-0881", "C-0882", "C-1087", "C-1283",
];

/// Every coordinator-contract step, bound: each step module's table.
fn steps() -> cucumber::step::Collection<world::Coordinator> {
    bind::collection(&[
        admission::STEPS,
        answer_declarations::STEPS,
        catch_up::STEPS,
        conflict::STEPS,
        dead_letters::STEPS,
        deliveries::STEPS,
        delivery_configurations::STEPS,
        edition_admin::STEPS,
        edition_life::STEPS,
        editions::STEPS,
        expecting::STEPS,
        facts::STEPS,
        handler_failure::STEPS,
        history::STEPS,
        ingesters::STEPS,
        inputs::STEPS,
        logs::STEPS,
        metrics::STEPS,
        outcomes::STEPS,
        own_position::STEPS,
        per_call::STEPS,
        pm_events::STEPS,
        policies::STEPS,
        policy_facts::STEPS,
        process_managers::STEPS,
        processed::STEPS,
        queries::STEPS,
        reactors::STEPS,
        readiness::STEPS,
        refusals::STEPS,
        root_fields::STEPS,
        runtime_health::STEPS,
        script::STEPS,
        state_building::STEPS,
        store_lost::STEPS,
        streams::STEPS,
        subscriptions::STEPS,
        sync_modes::STEPS,
        upcasting::STEPS,
        versions::STEPS,
        #[cfg(feature = "purge")]
        processed::PURGE_STEPS,
        #[cfg(feature = "purge")]
        own_position::PURGE_STEPS,
    ])
}

/// The features of the async configuration's failure handling: retries
/// under the retry policy, alerts, and each handler's failure setting
/// (SKIP, PARK, HALT), a reactor's among them (reactor_delivery.feature:
/// its verdict's failure follows its failure setting). Decision 14.171
/// runs none of these sync inline (a failure there is owed, its setting
/// ignored), and embedded's served
/// in-process bus runs all of them, so their scenarios run on a served
/// bus, made deterministic (`Driven::serving`), not tagged: a divergence
/// tag says embedded cannot, and here it can. Every other feature runs
/// sync inline.
const SERVED: &[&str] = &[
    "handler_failure.feature",
    "dead_letter_queue.feature",
    "policy_facts.feature",
    "policy_refusal.feature",
    "process_manager_delivery.feature",
    "policy_addressing.feature",
    "reactor_delivery.feature",
];

/// Whether `feature` runs on a served bus ([`SERVED`]).
pub(crate) fn served(feature: &cucumber::gherkin::Feature) -> bool {
    let file = feature.path.as_ref().and_then(|path| path.file_name());
    file.is_some_and(|name| SERVED.iter().any(|served| name == *served))
}

/// The tier, run: every untagged scenario passes, and no tagged one does.
#[test]
fn coordinator_contract() {
    let writer = block_on(
        cucumber::Cucumber::new()
            .steps(steps())
            .with_default_cli()
            .before(|feature, _, scenario, world| {
                world.row = tags::values(scenario);
                world.served = served(feature);
                Box::pin(std::future::ready(()))
            })
            .fail_on_skipped()
            .filter_run(features(), |_, _, scenario| {
                tags::TIER.of(scenario).is_none() && built(scenario)
            }),
    );
    let ended = tagged_run();
    let unrun: &[&str] = if PURGES { &[] } else { PURGE_SCENARIOS };
    print!(
        "{}",
        tags::TIER.listing(&fs(), std::path::Path::new(&features()), &ended, unrun)
    );
    assert!(
        !writer.execution_has_failed(),
        "{} scenarios failed ({} steps failed, {} skipped), {} parsing errors: see the output above",
        writer.scenarios_stats().failed,
        writer.steps_stats().failed,
        writer.steps_stats().skipped,
        writer.parsing_errors(),
    );
    let stale = tags::stale(&ended);
    assert!(
        stale.is_empty(),
        "tags that no longer hold:\n{}",
        stale.join("\n")
    );
}

/// Every tagged scenario, run on its own, and how each ended: quietly,
/// unless `SPEC_RUN_TAGGED` is set, when it prints as the untagged run
/// does.
fn tagged_run() -> Vec<tags::Ended> {
    let ended: Arc<Mutex<Vec<tags::Ended>>> = Arc::default();
    let kept = Arc::clone(&ended);
    let out: Box<dyn std::io::Write> = match std::env::var_os("SPEC_RUN_TAGGED") {
        Some(_) => Box::new(std::io::stdout()),
        None => Box::new(std::io::sink()),
    };
    let quiet = writer::Basic::new(out, writer::Coloring::Never, writer::Verbosity::Default);
    block_on(
        cucumber::Cucumber::new()
            .steps(steps())
            .with_writer(quiet)
            .with_default_cli()
            .before(|feature, _, scenario, world| {
                world.row = tags::values(scenario);
                world.served = served(feature);
                Box::pin(std::future::ready(()))
            })
            .after(move |_, _, scenario, finished, _| {
                if let (Some(key), Some(tag)) = (tags::key(scenario), tags::TIER.of(scenario)) {
                    let ending = tags::Ending::of(finished);
                    kept.lock().expect("the endings").push((key, tag, ending));
                }
                Box::pin(std::future::ready(()))
            })
            .filter_run(features(), |_, _, scenario| {
                tags::TIER.of(scenario).is_some() && built(scenario)
            }),
    );
    let mut ended = ended.lock().expect("the endings");
    std::mem::take(&mut *ended)
}

/// Whether this build runs `scenario`: one that purges only with `purge`.
fn built(scenario: &cucumber::gherkin::Scenario) -> bool {
    PURGES || !tags::id(scenario).is_some_and(|id| PURGE_SCENARIOS.contains(&id))
}

/// compensation.feature, run: every scenario passes, none tagged.
#[test]
fn compensation_tooling() {
    let writer = block_on(
        cucumber::Cucumber::new()
            .steps(bind::collection(&[compensation::STEPS]))
            .with_default_cli()
            .fail_on_skipped()
            .run(compensation_feature()),
    );
    assert!(
        !writer.execution_has_failed(),
        "{} scenarios failed ({} steps failed, {} skipped), {} parsing errors: see the output above",
        writer.scenarios_stats().failed,
        writer.steps_stats().failed,
        writer.steps_stats().skipped,
        writer.parsing_errors(),
    );
}
