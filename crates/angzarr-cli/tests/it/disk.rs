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

/// A program at `path` that does what `script` says to `sh`: a link to `stand_in.sh`, which
/// says why it is not written itself.
pub fn write_script(path: &Path, script: &str) {
    write(Path::new(&format!("{}.sh", path.display())), script);
    if std::fs::symlink_metadata(path).is_err() {
        std::os::unix::fs::symlink(STAND_IN, path).unwrap();
    }
}

const STAND_IN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../angzarr-build/tests/it/stand_in.sh"
);

pub fn read(path: &Path) -> String {
    real().read_to_string(path).unwrap()
}
