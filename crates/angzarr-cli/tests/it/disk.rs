//! The real filesystem the tests reach the disk through (rust-support's
//! seam, CLAUDE.md, Layout): what the program reads and writes is on the disk.

use std::path::Path;

use file_system::{Fs, Perms};
use os::Mode;

/// The operating system's filesystem.
pub fn real() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}

/// `text` at `path`, its directory made.
pub fn write(path: &Path, text: &str) {
    let fs = real();
    let dir = path.parent().expect("a file in a directory");
    fs.create_dir_all(dir, Mode::DIR).unwrap();
    fs.write_atomic(path, text.as_bytes(), Perms::Exact(Mode::FILE))
        .unwrap();
}

/// A program, `script` for `sh`, at `path`, which its owner may run.
pub fn write_script(path: &Path, script: &str) {
    write(path, &format!("#!/bin/sh\n{script}\n"));
    real()
        .set_permissions(path, Mode::from_bits(0o755))
        .unwrap();
}

pub fn read(path: &Path) -> String {
    real().read_to_string(path).unwrap()
}
