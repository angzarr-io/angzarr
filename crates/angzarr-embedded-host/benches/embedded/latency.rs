//! (a) Command latency: one command against a warm stream of a given
//! length, through `App::handle` and `Kernel::handle`, with and without
//! snapshots, on disk and on tmpfs.
//!
//! Each timed command is the first on a stream seeded (untimed, by one
//! command that emits the length's events) to exactly the length, so the
//! length does not grow while the cell is measured.

use std::time::Duration;

use criterion::{BenchmarkId, Criterion};

use crate::backing::{next_root, report_statements, runtime, Backing, Entry, Snapshots, Via};

const LENGTHS: [u32; 3] = [1, 100, 1000];

/// One cell: `iters` commands, each on a fresh stream of `length` events.
async fn run_cell(entry: &Entry, length: u32, iters: u64, statements: &mut u64) -> Duration {
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        let root = next_root();
        entry.send(root, length).await.expect("the stream seeds");
        let (took, sent) = entry.timed(root, 1).await;
        total += took;
        *statements += sent;
    }
    total
}

fn cell(c: &mut Criterion, backing: Backing, via: Via, snapshots: Snapshots, length: u32) {
    let mut group = c.benchmark_group("command_latency");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(300))
        .measurement_time(Duration::from_secs(3));
    let name = format!("{}/{}/{}", backing.label(), via.label(), snapshots.label());
    let (mut statements, mut commands) = (0, 0);
    group.bench_with_input(BenchmarkId::new(&name, length), &length, |b, &length| {
        // Opened here, so a cell the filter leaves out costs nothing.
        let dir = backing.dir();
        let path = dir.path().join("state.db");
        let entry = runtime().block_on(Entry::open(&path, via, snapshots.policy()));
        b.iter_custom(|iters| {
            commands += iters;
            runtime().block_on(run_cell(&entry, length, iters, &mut statements))
        });
    });
    report_statements(
        &format!("command_latency/{name}/{length}"),
        statements,
        commands,
    );
    group.finish();
}

pub fn benches(c: &mut Criterion) {
    for length in LENGTHS {
        for via in [Via::App, Via::Kernel] {
            for snapshots in [Snapshots::EveryWrite, Snapshots::Never] {
                cell(c, Backing::Disk, via, snapshots, length);
            }
        }
        for snapshots in [Snapshots::EveryWrite, Snapshots::Never] {
            cell(c, Backing::Tmpfs, Via::App, snapshots, length);
        }
    }
}
