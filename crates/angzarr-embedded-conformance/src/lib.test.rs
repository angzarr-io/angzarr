//! The coordinator-contract tier, run: every scenario of the
//! `angzarr-project` package's `features/coordinator-contract/` that
//! is not tagged ([`tags`]) runs against angzarr-embedded's kernel, or, if
//! it is one of [`hosted`]'s, against an App on a file, through
//! the [`world::Coordinator`] world and the step modules; one with a step
//! that matches no binding, or a step that fails, fails the run. The
//! tagged scenarios then run on their own, quietly, and the run lists each
//! with its tag: one that passes fails the run, naming the tag that no
//! longer holds ([`tags::stale`]). With `SPEC_RUN_TAGGED=1` in the
//! environment the tagged run prints its scenarios as the untagged run
//! does, to see where each tag's scenario stops.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use cucumber::writer::{self, Stats as _};

#[path = "answer.test.rs"]
mod answer;
#[path = "apart.test.rs"]
mod apart;
#[path = "bind.test.rs"]
mod bind;
#[path = "built_here.test.rs"]
mod built_here;
#[path = "buses.test.rs"]
pub(crate) mod buses;
#[path = "business.test.rs"]
mod business;
#[path = "child.test.rs"]
mod child;
#[path = "library.test.rs"]
mod library;
// The clock a test moves itself, angzarr-embedded-host's own.
#[path = "../../angzarr-embedded-host/src/clock.test.rs"]
mod clock;
// What an application installs to have its traces, angzarr-ports' own.
#[path = "../../angzarr-ports/src/traced.test.rs"]
pub(crate) mod traced;
// The tests' nats-server, and the address it keeps, angzarr-bus-nats's own.
#[path = "../../angzarr-bus-nats/tests/it/door.rs"]
mod door;
#[path = "hold.test.rs"]
mod hold;
#[path = "hosted.test.rs"]
pub(crate) mod hosted;
#[path = "policy.test.rs"]
mod policy;
#[path = "processes.test.rs"]
mod processes;
#[path = "rabbit.test.rs"]
mod rabbit;
#[path = "restarts.test.rs"]
mod restarts;
#[path = "../../angzarr-bus-nats/tests/it/server.rs"]
mod server;
#[path = "tags.test.rs"]
mod tags;
#[path = "ticking.test.rs"]
pub(crate) mod ticking;
#[path = "told_broker.test.rs"]
mod told_broker;
#[path = "world.test.rs"]
mod world;

#[path = "steps/admission.test.rs"]
mod admission;
#[path = "steps/after_a_crash.test.rs"]
mod after_a_crash;
#[path = "steps/answer_declarations.test.rs"]
mod answer_declarations;
#[path = "steps/application.test.rs"]
pub(crate) mod application;
#[path = "steps/apps.test.rs"]
pub(crate) mod apps;
#[path = "steps/arrivals.test.rs"]
mod arrivals;
#[path = "steps/asked_deletes.test.rs"]
pub(crate) mod asked_deletes;
#[path = "steps/away_targets.test.rs"]
pub(crate) mod away_targets;
#[path = "steps/begun_writes.test.rs"]
pub(crate) mod begun_writes;
#[path = "steps/business_failures.test.rs"]
mod business_failures;
#[path = "steps/business_process.test.rs"]
pub(crate) mod business_process;
#[path = "steps/catch_up.test.rs"]
pub(crate) mod catch_up;
#[path = "steps/compensated.test.rs"]
pub(crate) mod compensated;
#[path = "steps/configuration.test.rs"]
pub(crate) mod configuration;
#[path = "steps/conflict.test.rs"]
mod conflict;
#[path = "steps/dead_letter_queue.test.rs"]
pub(crate) mod dead_letter_queue;
#[path = "steps/dead_letters.test.rs"]
mod dead_letters;
#[path = "steps/deleted_streams.test.rs"]
mod deleted_streams;
#[path = "steps/deletes.test.rs"]
pub(crate) mod deletes;
#[path = "steps/deliveries.test.rs"]
mod deliveries;
#[path = "steps/delivery_configurations.test.rs"]
pub(crate) mod delivery_configurations;
#[path = "steps/earlier_release.test.rs"]
mod earlier_release;
#[path = "steps/ended_streams.test.rs"]
pub(crate) mod ended_streams;
#[path = "steps/event_buses.test.rs"]
mod event_buses;
#[path = "steps/facts.test.rs"]
mod facts;
#[path = "steps/failed_messages.test.rs"]
pub(crate) mod failed_messages;
#[path = "steps/fed_elsewhere.test.rs"]
mod fed_elsewhere;
#[path = "steps/handler_deletes.test.rs"]
pub(crate) mod handler_deletes;
#[path = "steps/handler_failure.test.rs"]
pub(crate) mod handler_failure;
#[path = "steps/handler_kinds.test.rs"]
mod handler_kinds;
#[path = "steps/health.test.rs"]
mod health;
#[path = "steps/history.test.rs"]
mod history;
#[path = "steps/hops.test.rs"]
mod hops;
#[path = "steps/how_it_stands.test.rs"]
pub(crate) mod how_it_stands;
#[path = "steps/ingesting.test.rs"]
pub(crate) mod ingesting;
#[path = "steps/kept_store.test.rs"]
mod kept_store;
#[path = "steps/late_copies.test.rs"]
pub(crate) mod late_copies;
#[path = "steps/listed_events.test.rs"]
pub(crate) mod listed_events;
#[path = "steps/measures.test.rs"]
pub(crate) mod measures;
#[path = "steps/messages.test.rs"]
pub(crate) mod messages;
#[path = "steps/metrics.test.rs"]
mod metrics;
#[path = "steps/moved_store.test.rs"]
mod moved_store;
#[path = "steps/named_handlers.test.rs"]
pub(crate) mod named_handlers;
#[path = "steps/nothing_written.test.rs"]
pub(crate) mod nothing_written;
#[path = "steps/objects.test.rs"]
pub(crate) mod objects;
#[path = "steps/on_tasks.test.rs"]
mod on_tasks;
#[path = "steps/other_processes.test.rs"]
pub(crate) mod other_processes;
#[path = "steps/outcomes.test.rs"]
mod outcomes;
#[path = "steps/over.test.rs"]
mod over;
#[path = "steps/own_database.test.rs"]
pub(crate) mod own_database;
#[path = "steps/policies.test.rs"]
pub(crate) mod policies;
#[path = "steps/policy_facts.test.rs"]
pub(crate) mod policy_facts;
#[path = "steps/processed.test.rs"]
pub(crate) mod processed;
#[path = "steps/projecting.test.rs"]
pub(crate) mod projecting;
#[path = "steps/put_back_by_age.test.rs"]
mod put_back_by_age;
#[path = "steps/queries.test.rs"]
pub(crate) mod queries;
#[path = "steps/reactors.test.rs"]
pub(crate) mod reactors;
#[path = "steps/reads.test.rs"]
pub(crate) mod reads;
#[path = "steps/refusals.test.rs"]
pub(crate) mod refusals;
#[path = "steps/refusals_after.test.rs"]
pub(crate) mod refusals_after;
#[path = "steps/scheduler.test.rs"]
pub(crate) mod scheduler;
#[path = "steps/script.test.rs"]
mod script;
#[path = "steps/state_building.test.rs"]
mod state_building;
#[path = "steps/stops.test.rs"]
pub(crate) mod stops;
#[path = "steps/store_alerts.test.rs"]
mod store_alerts;
#[path = "steps/store_each.test.rs"]
pub(crate) mod store_each;
#[path = "steps/store_transfer.test.rs"]
mod store_transfer;
#[path = "steps/streams.test.rs"]
mod streams;
#[path = "steps/streams_at_once.test.rs"]
pub(crate) mod streams_at_once;
#[path = "steps/subscriptions.test.rs"]
pub(crate) mod subscriptions;
#[path = "steps/suspension.test.rs"]
pub(crate) mod suspension;
#[path = "steps/sync_modes.test.rs"]
pub(crate) mod sync_modes;
#[path = "steps/told.test.rs"]
mod told;
#[path = "steps/traces.test.rs"]
pub(crate) mod traces;
#[path = "steps/upcasting.test.rs"]
mod upcasting;
#[path = "steps/versions.test.rs"]
mod versions;
#[path = "steps/whats_away.test.rs"]
pub(crate) mod whats_away;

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

/// Every coordinator-contract step, bound: each step module's table.
fn steps() -> cucumber::step::Collection<world::Coordinator> {
    bind::collection(&[
        admission::STEPS,
        after_a_crash::STEPS,
        answer_declarations::STEPS,
        application::STEPS,
        apps::STEPS,
        arrivals::STEPS,
        begun_writes::STEPS,
        business_failures::STEPS,
        business_process::STEPS,
        ingesting::STEPS,
        own_database::STEPS,
        stops::STEPS,
        streams_at_once::STEPS,
        catch_up::STEPS,
        other_processes::STEPS,
        configuration::STEPS,
        conflict::STEPS,
        dead_letter_queue::STEPS,
        dead_letters::STEPS,
        asked_deletes::STEPS,
        ended_streams::STEPS,
        deleted_streams::STEPS,
        deletes::STEPS,
        handler_deletes::STEPS,
        deliveries::STEPS,
        delivery_configurations::STEPS,
        nothing_written::STEPS,
        compensated::STEPS,
        how_it_stands::STEPS,
        put_back_by_age::STEPS,
        late_copies::STEPS,
        event_buses::STEPS,
        facts::STEPS,
        away_targets::STEPS,
        failed_messages::STEPS,
        handler_failure::STEPS,
        handler_kinds::STEPS,
        history::STEPS,
        listed_events::STEPS,
        measures::STEPS,
        messages::STEPS,
        hops::STEPS,
        metrics::STEPS,
        objects::STEPS,
        outcomes::STEPS,
        over::STEPS,
        policies::STEPS,
        policy_facts::STEPS,
        processed::STEPS,
        queries::STEPS,
        reactors::STEPS,
        reads::STEPS,
        refusals::STEPS,
        refusals_after::STEPS,
        scheduler::STEPS,
        script::STEPS,
        streams::STEPS,
        subscriptions::STEPS,
        suspension::STEPS,
        sync_modes::STEPS,
        named_handlers::STEPS,
        upcasting::STEPS,
        whats_away::STEPS,
        store_transfer::STEPS,
        told::STEPS,
        traces::STEPS,
        moved_store::STEPS,
        kept_store::STEPS,
        on_tasks::STEPS,
        health::STEPS,
        fed_elsewhere::STEPS,
        store_alerts::STEPS,
        store_each::STEPS,
        earlier_release::STEPS,
        state_building::STEPS,
        versions::STEPS,
    ])
}

/// What a run of scenarios ended in.
type Ran =
    writer::FailOnSkipped<writer::Summarize<writer::Normalize<world::Coordinator, writer::Basic>>>;

/// The scenarios of the tier that `runs` says, by the tag of each, run.
fn run(runs: fn(Option<tags::Tag>) -> bool) -> Ran {
    block_on(
        cucumber::Cucumber::new()
            .steps(steps())
            .with_default_cli()
            .before(|_, _, scenario, world| {
                world.row = tags::values(scenario);
                world.runs(tags::key(scenario));
                Box::pin(std::future::ready(()))
            })
            // A step blocks the one thread: a scenario that stalled beside others
            // would run out the waits that they hold between their steps
            // ([`hosted::SAFETY_NET`]), and fail them too.
            .max_concurrent_scenarios(1)
            .fail_on_skipped()
            .filter_run(features(), move |_, _, scenario| {
                runs(tags::TIER.of(scenario))
            }),
    )
}

/// The tier, run: every untagged scenario passes, and no tagged one does.
#[test]
fn coordinator_contract() {
    let writer = run(|tag| tag.is_none());
    let ended = tagged_run();
    print!(
        "{}",
        tags::TIER.listing(&fs(), std::path::Path::new(&features()), &ended, &[])
    );
    passed(&writer);
    let stale = tags::stale(&ended);
    assert!(
        stale.is_empty(),
        "tags that no longer hold:\n{}",
        stale.join("\n")
    );
}

/// Why: the rows over RabbitMQ need a server that only `just test-rabbitmq` starts, and
/// hold it to what the rows over NATS are held to.
#[cfg(feature = "rabbitmq")]
#[test]
fn over_rabbitmq() {
    let writer = run(|tag| tag.is_some_and(|tag| tag.name == tags::RUN_OVER_RABBITMQ.name));
    assert!(writer.scenarios_stats().passed > 0, "none was run");
    passed(&writer);
}

/// Why (MANAGE-TRACE-001): an operator follows one request into the program that a broker
/// feeds, whichever broker that is; the spec's own row is over NATS.
#[cfg(feature = "rabbitmq")]
#[test]
fn one_trace_over_rabbitmq() {
    traces::in_one_trace_over_rabbitmq();
}

/// Every scenario of the run did what it says.
fn passed(writer: &Ran) {
    assert!(
        !writer.execution_has_failed(),
        "{} scenarios failed ({} steps failed, {} skipped), {} parsing errors: see the output above",
        writer.scenarios_stats().failed,
        writer.steps_stats().failed,
        writer.steps_stats().skipped,
        writer.parsing_errors(),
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
            .before(|_, _, scenario, world| {
                world.row = tags::values(scenario);
                world.runs(tags::key(scenario));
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
                tags::TIER.of(scenario).is_some()
            }),
    );
    let mut ended = ended.lock().expect("the endings");
    std::mem::take(&mut *ended)
}
