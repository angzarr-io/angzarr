//! (b) Write throughput: N commands across M streams, one event each, on a
//! fresh store per sample, through `App::handle`: the streams one after
//! another, or one task per stream.

use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput};
use file_system::Fs;

use crate::backing::{next_root, report_statements, runtime, Backing, Entry, Snapshots, Via};

const COMMANDS: u64 = 100;

/// `COMMANDS` commands over `streams` streams, the streams in turn
/// (`concurrent` false: round robin) or each its own task.
async fn run(entry: Arc<Entry>, streams: u64, concurrent: bool) {
    let roots: Vec<u128> = (0..streams).map(|_| next_root()).collect();
    let each = COMMANDS / streams;
    if concurrent {
        let tasks: Vec<_> = roots
            .into_iter()
            .map(|root| {
                let entry = Arc::clone(&entry);
                tokio::spawn(async move {
                    for _ in 0..each {
                        entry.send(root, 1).await.expect("handled");
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("the task finishes");
        }
    } else {
        for _ in 0..each {
            for root in &roots {
                entry.send(*root, 1).await.expect("handled");
            }
        }
    }
}

fn cell(c: &mut Criterion, backing: Backing, streams: u64, concurrent: bool) {
    let mut group = c.benchmark_group("write_throughput");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(8))
        .throughput(Throughput::Elements(COMMANDS));
    let mode = if concurrent { "tasks" } else { "in-turn" };
    let name = format!("{}/{mode}", backing.label());
    let (mut statements, mut commands, mut file) = (0, 0, 0);
    group.bench_with_input(BenchmarkId::new(&name, streams), &streams, |b, &streams| {
        let dir = backing.dir();
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                file += 1;
                let path = dir.path().join(format!("state-{file}.db"));
                let entry = Arc::new(runtime().block_on(Entry::open(
                    &path,
                    Via::App,
                    Snapshots::EveryWrite.policy(),
                )));
                let before = entry.store().round_trips();
                let start = Instant::now();
                runtime().block_on(run(Arc::clone(&entry), streams, concurrent));
                total += start.elapsed();
                statements += entry.store().round_trips() - before;
                commands += COMMANDS;
                drop(entry);
                let _ = crate::backing::real().remove_file(&path);
            }
            total
        });
    });
    report_statements(
        &format!("write_throughput/{name}/{streams}"),
        statements,
        commands,
    );
    group.finish();
}

pub fn benches(c: &mut Criterion) {
    cell(c, Backing::Disk, 1, false);
    cell(c, Backing::Disk, 10, false);
    cell(c, Backing::Disk, 10, true);
    cell(c, Backing::Tmpfs, 1, false);
    cell(c, Backing::Tmpfs, 10, true);
}
