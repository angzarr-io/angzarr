//! The spec's codegen tier (`features/codegen` of the
//! `angzarr-project` package), run by cucumber against angzarr-codegen: every scenario
//! not tagged ([`tags`]) runs; one with a step that matches no binding, or
//! a step that fails, fails the run. The tagged scenarios then run on their
//! own, quietly, and the run lists each with its tag: one that passes fails
//! the run, naming the tag that no longer holds ([`tags::stale`]). With
//! `SPEC_RUN_TAGGED=1` in the environment the tagged run prints its
//! scenarios as the untagged run does, to see where each tag's scenario
//! stops.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use cucumber::World as _;
use cucumber::writer::{self, Stats as _};

#[path = "spec/declarations.rs"]
mod declarations;
#[path = "spec/generation.rs"]
mod generation;
#[path = "spec/interfaces.rs"]
mod interfaces;
#[path = "spec/protos.rs"]
mod protos;
#[path = "spec/roots.rs"]
mod roots;
#[path = "spec/tags.rs"]
mod tags;
#[path = "spec/world.rs"]
mod world;

/// Where the tier is: the `angzarr-project` package's.
fn features() -> String {
    format!("{}/codegen", angzarr_project::FEATURES_DIR)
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
/// waits: cucumber's runner needs no runtime of its own.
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

/// The tier, run: every untagged scenario passes, and no tagged one does.
#[test]
fn codegen_tier() {
    let writer = block_on(
        world::Generator::cucumber()
            .with_default_cli()
            .fail_on_skipped()
            .filter_run(features(), |_, _, scenario| {
                tags::TIER.of(scenario).is_none()
            }),
    );
    let ended = tagged_run();
    print!(
        "{}",
        tags::TIER.listing(&fs(), std::path::Path::new(&features()), &ended, &[])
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
        world::Generator::cucumber()
            .with_writer(quiet)
            .with_default_cli()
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

/// Every scenario carries one ID, and every tag names one of them, once,
/// and is of one of the tier's kinds.
#[test]
fn every_tag_names_a_scenario_of_the_tier() {
    tags::TIER.check_ids(&fs(), std::path::Path::new(&features()));
    tags::TIER.check_names(&fs(), std::path::Path::new(&features()));
    tags::TIER.check_kinds();
}
