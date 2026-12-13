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
            .filter_run(features(), |_, _, scenario| tags::of(scenario).is_none()),
    );
    let ended = tagged_run();
    print!("{}", tags::listing(&features(), &ended));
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
                if let (Some(key), Some(tag)) = (tags::key(scenario), tags::of(scenario)) {
                    let ending = tags::Ending::of(finished);
                    kept.lock().expect("the endings").push((key, tag, ending));
                }
                Box::pin(std::future::ready(()))
            })
            .filter_run(features(), |_, _, scenario| tags::of(scenario).is_some()),
    );
    let mut ended = ended.lock().expect("the endings");
    std::mem::take(&mut *ended)
}

/// A tagged scenario that passes is named, with the tag to remove: a tag
/// whose scenario passes hides nothing, and left in place it keeps the
/// scenario out of the run that would catch it failing again. One that
/// fails, at a step no binding matches or at a bound step, is not named.
#[test]
fn a_tagged_scenario_that_passes_is_named() {
    use tags::{Ending, Tag};
    let unbound = Tag {
        name: "unbound_built_binary",
        why: "a built binary's behaviour",
    };
    let pending = Tag {
        name: "pending_client_answer",
        why: "no client surface",
    };
    let ended = [
        ("C-0001".to_string(), unbound, Ending::Passed),
        ("C-0002".to_string(), unbound, Ending::Unbound),
        ("C-0003#2".to_string(), pending, Ending::Failed),
        ("C-0004#1".to_string(), pending, Ending::Passed),
    ];
    assert_eq!(
        tags::stale(&ended),
        [
            "C-0001 passes, so its tag @unbound_built_binary no longer holds: bind it (take its row out of tags::TAGGED)",
            "C-0004#1 passes, so its tag @pending_client_answer no longer holds: bind it (take its row out of tags::TAGGED)",
        ]
    );
}

/// Every scenario carries one ID, and every tag names one of them.
#[test]
fn every_tag_names_a_scenario_of_the_tier() {
    tags::check(&features());
}
