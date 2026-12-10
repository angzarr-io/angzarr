//! The embedded runtime's benchmarks, over a file-backed SQLite store:
//! command latency, write throughput, and rehydration and startup
//! (`just bench`). Each cell prints its statements per command
//! (`SqliteStore::round_trips`) beside criterion's time, on lines that start
//! with `STATEMENTS`. `just bench <filter>` runs the cells whose name
//! contains the filter (`command_latency`, `write_throughput`,
//! `rehydration`, `projector_catch_up`, `fsync_floor`).

mod aggregate;
mod backing;
mod floor;
mod latency;
mod rehydration;
mod throughput;

use criterion::{criterion_group, criterion_main};

criterion_group!(
    benches,
    floor::benches,
    latency::benches,
    throughput::benches,
    rehydration::benches
);
criterion_main!(benches);
