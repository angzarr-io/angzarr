//! (c) Rehydration and startup: loading a 1000-event stream with and
//! without a snapshot (the store opened cold, as after a restart, and
//! already warm), and a projector's catch-up from nothing over N events
//! after a restart, and its restart once caught up.

use angzarr_embedded::Settings;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    catch_up_request::Scope, CatchUpBehind,
};
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::testing::Attended;
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, ProjectorDescriptor};
use angzarr_embedded::Kernel;
use angzarr_store_sqlite::SqliteStore;
use criterion::{BenchmarkId, Criterion, Throughput};
use test_dir::TestDir;

use crate::aggregate::{self, Tally};
use crate::backing::{next_root, report_statements, runtime, Backing, Entry, Snapshots, Via};

const LOADED: u32 = 1000;
const STREAMS: u32 = 10;

fn group<'a>(
    c: &'a mut Criterion,
    name: &str,
) -> criterion::BenchmarkGroup<'a, criterion::measurement::WallTime> {
    let mut group = c.benchmark_group(name);
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(3));
    group
}

/// A database at `path` holding, per root, a stream of `events` events,
/// written by one command each under `snapshots`.
fn seed(path: &Path, roots: &[u128], events: u32, snapshots: Snapshots) {
    runtime().block_on(async {
        let entry = Entry::open(path, Via::Kernel, snapshots.policy()).await;
        for root in roots {
            entry.send(*root, events).await.expect("the stream seeds");
        }
    });
}

/// A database holding `events` events over `STREAMS` streams, in a
/// directory that is removed with its guard. Made inside a cell's closure,
/// so a cell the filter leaves out costs nothing.
fn seeded(events: u32) -> (TestDir, PathBuf) {
    let dir = Backing::Disk.dir();
    let path = dir.path().join("state.db");
    let roots: Vec<u128> = (0..STREAMS).map(|_| next_root()).collect();
    seed(&path, &roots, events / STREAMS, Snapshots::EveryWrite);
    (dir, path)
}

fn load(c: &mut Criterion) {
    let mut group = group(c, "rehydration");
    for snapshots in [Snapshots::EveryWrite, Snapshots::Never] {
        for cold in [true, false] {
            let name = format!(
                "{}/{}",
                snapshots.label(),
                if cold { "open+load" } else { "load" }
            );
            let (mut statements, mut loads) = (0, 0);
            group.bench_with_input(BenchmarkId::new(&name, LOADED), &LOADED, |b, _| {
                let dir = Backing::Disk.dir();
                let path = dir.path().join("state.db");
                let root = next_root();
                seed(&path, &[root], LOADED, snapshots);
                let warm = runtime()
                    .block_on(angzarr_store_sqlite::connect::to_write(
                        &path,
                        &Default::default(),
                    ))
                    .map(SqliteStore::over)
                    .expect("opens");
                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        total += runtime().block_on(load_once(
                            &path,
                            &warm,
                            root,
                            cold,
                            &mut statements,
                        ));
                        loads += 1;
                    }
                    total
                });
            });
            report_statements(&format!("rehydration/{name}/{LOADED}"), statements, loads);
        }
    }
    group.finish();
}

/// One load of the stream of `root`: through a store opened now (`cold`)
/// or `warm`.
async fn load_once(
    path: &Path,
    warm: &SqliteStore,
    root: u128,
    cold: bool,
    statements: &mut u64,
) -> Duration {
    let registry = Arc::new(aggregate::registry());
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let start = Instant::now();
    let opened;
    let store = if cold {
        opened = angzarr_store_sqlite::connect::to_write(path, &Default::default())
            .await
            .map(SqliteStore::over)
            .expect("opens");
        &opened
    } else {
        warm
    };
    let before = store.round_trips();
    let (stream, head) = kernel
        .load::<Tally, _>(store, &aggregate::stream(root))
        .await
        .expect("loads");
    let took = start.elapsed();
    assert_eq!(head, u64::from(LOADED));
    assert_eq!(stream.state().n, i64::from(LOADED));
    *statements += store.round_trips() - before;
    took
}

/// A projector that counts the events it is handed.
#[derive(Clone, Default)]
struct Counting(Arc<AtomicU64>);

impl ProjectorService for Counting {
    fn project<'a>(
        &'a self,
        request: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.as_ref().map_or(0, |book| book.pages.len());
            self.0.fetch_add(pages as u64, Ordering::Relaxed);
            Ok(ProjectResponse::default())
        })
    }
}

/// [`Counting`]'s name.
const COUNTING: &str = "projector-tally-counting";

/// One catch-up of every stream behind, by a projector's handler started over
/// a store opened now, its positions the store's; the round trips it took and
/// the events it was handed.
async fn catch_up_once(path: &Path) -> (Duration, u64, u64) {
    let counting = Counting::default();
    let mut registry = aggregate::registry();
    registry
        .described_projector(
            ComponentDescriptor {
                name: COUNTING.to_string(),
                rules_version: "1".to_string(),
                kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                    input_aggregates: vec![aggregate::AGGREGATE.to_string()],
                    accepts_resequenced: false,
                    keeps_position: false,
                    per_call: 0,
                })),
            },
            counting.clone(),
        )
        .expect("registers");
    let kernel = Attended::new(Kernel::new(Settings::new(Arc::new(registry))));
    let behind = Scope::Behind(CatchUpBehind { aggregate: None });
    let sampled = aggregate::sampled();
    let start = Instant::now();
    let store = Arc::new(
        angzarr_store_sqlite::connect::to_write(path, &Default::default())
            .await
            .map(SqliteStore::over)
            .expect("opens"),
    );
    let caught = kernel.catch_up(&store, COUNTING, behind, &sampled).await;
    caught.expect("catches up");
    (
        start.elapsed(),
        store.round_trips(),
        counting.0.load(Ordering::Relaxed),
    )
}

fn catch_up(c: &mut Criterion) {
    let mut group = group(c, "projector_catch_up");
    for events in [1000u32, 10_000] {
        group.throughput(Throughput::Elements(u64::from(events)));
        let name = "from-nothing";
        let (mut statements, mut steps) = (0, 0);
        group.bench_with_input(BenchmarkId::new(name, events), &events, |b, &events| {
            let (_dir, path) = seeded(events);
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let (took, sent, handed) = runtime().block_on(catch_up_once(&path));
                    assert_eq!(handed, u64::from(events));
                    total += took;
                    statements += sent;
                    steps += 1;
                }
                total
            });
        });
        report_statements(
            &format!("projector_catch_up/{name}/{events}"),
            statements,
            steps,
        );
        restart_once_caught_up(&mut group, events);
    }
    group.finish();
}

/// A restart of a projector that has caught up and keeps its positions in
/// the store: nothing is owed, so what remains is what a restart costs.
fn restart_once_caught_up(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    events: u32,
) {
    let name = "restart-caught-up";
    let (mut statements, mut steps) = (0, 0);
    group.bench_with_input(BenchmarkId::new(name, events), &events, |b, _| {
        let (_dir, path) = seeded(events);
        let path = path.as_path();
        let (_, _, handed) = runtime().block_on(catch_up_once(path));
        assert_eq!(handed, u64::from(events), "the first stored run catches up");
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let (took, sent, handed) = runtime().block_on(catch_up_once(path));
                assert_eq!(handed, 0, "nothing is owed");
                total += took;
                statements += sent;
                steps += 1;
            }
            total
        });
    });
    report_statements(
        &format!("projector_catch_up/{name}/{events}"),
        statements,
        steps,
    );
}

pub fn benches(c: &mut Criterion) {
    load(c);
    catch_up(c);
}
