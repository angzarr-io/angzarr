//! The scheduler's wire types, domain layer and descriptors, generated from
//! the specification's `scheduler.proto` into OUT_DIR, and that file handed to
//! the build of an application, whose own protos import it.
//!
//! No adapters and no `register()` are generated. They come for every component
//! of a file or for none, and Delivery's cannot be: a generated policy names
//! the aggregate that it sends to when it is compiled, while Delivery reads it
//! in each event.

use std::error::Error;
use std::path::PathBuf;

/// The scheduler's proto, by the name that others import it by.
const SCHEDULER: &str = "io/angzarr/scheduler/v1/scheduler.proto";

fn main() -> Result<(), Box<dyn Error>> {
    coded_diagnostic::build::catalogs();
    let root = angzarr_project::proto_dir();
    let spec = root.display().to_string();
    let includes = &angzarr_build::Includes::vendored(&[], &spec);
    let protos = &[SCHEDULER];
    let wire = &[("io.angzarr.scheduler.v1", "crate::wire")];
    angzarr_build::wire(protos, includes)?;
    angzarr_build::markup_domain(protos, includes, wire)?;
    angzarr_build::descriptors(protos, includes, &[])?;
    hand_out(&root.join(SCHEDULER))
}

/// Copies `proto` to a directory that holds nothing else, and names that to the
/// build scripts of the crates that depend on this one: Cargo gives it to them
/// as `DEP_ANGZARR_SCHEDULER_PROTO_DIR` (this crate's `links`).
fn hand_out(proto: &std::path::Path) -> Result<(), Box<dyn Error>> {
    let handed = PathBuf::from(std::env::var("OUT_DIR")?).join("proto");
    let copy = handed.join(SCHEDULER);
    std::fs::create_dir_all(copy.parent().ok_or("the proto has a directory")?)?;
    std::fs::copy(proto, &copy)?;
    println!("cargo::metadata=proto_dir={}", handed.display());
    Ok(())
}
