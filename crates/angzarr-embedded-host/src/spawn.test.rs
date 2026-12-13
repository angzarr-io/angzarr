//! The host's spawner on tokio, and how the crate awaits a task it handed
//! the host.

use std::panic::AssertUnwindSafe;
use std::sync::mpsc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;

use super::{spawned, TokioSpawn};

/// A multi-threaded runtime whose workers are named `name`.
fn runtime_named(name: &str) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name(name)
        .enable_all()
        .build()
        .unwrap()
}

/// `spawn` given a task that tells the name of the thread it ran on.
fn ran_on(spawn: &dyn Spawn) -> mpsc::Receiver<Option<String>> {
    let (tell, told) = mpsc::channel();
    spawn.spawn(Box::pin(async move {
        let _ = tell.send(std::thread::current().name().map(str::to_string));
    }));
    told
}

/// Why: the host hands in its runtime and every task runs there, wherever
/// it was handed over from: called from a thread outside any runtime, the
/// spawner still spawns on the host's, never looking up an ambient one.
#[test]
fn tokio_spawn_runs_each_task_on_the_runtime_the_host_handed_in() {
    let host = runtime_named("the-hosts");
    let told = ran_on(&TokioSpawn::new(host.handle().clone()));
    let thread = told.recv_timeout(Duration::from_secs(20)).unwrap();
    assert_eq!(thread.as_deref(), Some("the-hosts"));
}

/// Why: a `#[tokio::main]` host hands in the runtime its main runs on, by
/// `TokioSpawn::current()`: that runtime, and no other.
#[test]
fn tokio_spawn_current_is_the_runtime_it_is_called_on() {
    let caller = runtime_named("the-callers");
    let spawn = caller.block_on(async { TokioSpawn::current() });
    let told = ran_on(&spawn);
    let thread = told.recv_timeout(Duration::from_secs(20)).unwrap();
    assert_eq!(thread.as_deref(), Some("the-callers"));
}

/// Why: the crate awaits the end of a task it handed the host (the bus's
/// drain, a config's read) as tokio's `JoinHandle` gives it: its output,
/// and its panic resumed in the awaiter, never lost on the host's
/// executor.
#[test]
fn a_spawned_tasks_output_and_panic_reach_its_awaiter() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let spawn = TokioSpawn::new(runtime.handle().clone());
    assert_eq!(
        runtime.block_on(spawned(&spawn, async { 7 }).ended()),
        Some(7)
    );
    let resumed = std::panic::catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(spawned(&spawn, async { panic!("the serve's bug") }).ended())
    }));
    let panic = resumed.expect_err("the task's panic is resumed in its awaiter");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"the serve's bug"));
}

/// An executor that drops every task it is handed, unrun: a runtime
/// shutting down does.
struct Dropping;

impl Spawn for Dropping {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(task);
    }
}

/// Why: a task the host's executor drops before its end has no output; its
/// awaiter is told so, rather than waiting forever.
#[test]
fn a_task_the_hosts_executor_drops_ends_with_nothing() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert_eq!(
        runtime.block_on(spawned(&Dropping, async { 7 }).ended()),
        None
    );
}
