//! The crate's catalogs, and the scheduler's proto that the program carries, written to
//! OUT_DIR.

use std::path::Path;

fn main() -> std::io::Result<()> {
    coded_diagnostic::build::catalogs();
    let proto = angzarr_project::proto_dir().join("io/angzarr/scheduler/v1/scheduler.proto");
    println!("cargo:rerun-if-changed={}", proto.display());
    let out = std::env::var_os("OUT_DIR").ok_or(std::io::ErrorKind::NotFound)?;
    // Written, not copied: a copy keeps the times and the rights of its original.
    std::fs::write(
        Path::new(&out).join("scheduler.proto"),
        std::fs::read(&proto)?,
    )
}
