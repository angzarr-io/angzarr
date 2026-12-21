//! What the device charges for one fsync: a small append then `sync_data`,
//! which is what a WAL commit under `synchronous=FULL` waits on. On disk
//! against tmpfs. A command's two commits cost twice this.

use file_system::{Fs, Open};
use std::io::Write;
use std::time::{Duration, Instant};

use criterion::Criterion;

use crate::backing::Backing;

pub fn benches(c: &mut Criterion) {
    let mut group = c.benchmark_group("fsync_floor");
    group
        .sample_size(10)
        .warm_up_time(Duration::from_millis(300))
        .measurement_time(Duration::from_secs(2));
    for backing in [Backing::Disk, Backing::Tmpfs] {
        let dir = backing.dir();
        let mut file = crate::backing::real()
            .open(&dir.path().join("wal"), Open::Append(os::Mode::FILE))
            .expect("the file opens");
        let page = [0u8; 4096];
        group.bench_function(format!("append-4k+sync_data/{}", backing.label()), |b| {
            b.iter_custom(|iters| {
                let start = Instant::now();
                for _ in 0..iters {
                    file.write_all(&page).expect("writes");
                    file.sync_data().expect("syncs");
                }
                start.elapsed()
            });
        });
    }
    group.finish();
}
