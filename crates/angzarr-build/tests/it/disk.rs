//! The real filesystem the tests reach the disk through (rust-support's
//! seam, CLAUDE.md, Layout): a TestDir's files, an OUT_DIR, the spec's
//! protos and a stand-in `uv` are on the disk, where protoc, cargo and the
//! generator reach them. Each helper is one `Fs` call on [`real`],
//! answering as `std::fs` would.

use std::io;
use std::path::{Path, PathBuf};

use file_system::{Fs, Perms};
use os::Mode;

/// The operating system's filesystem, a relative path the crate's, as cargo
/// runs a test in it.
pub fn real() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}

/// `bytes` written whole at `path`.
pub fn write(path: impl AsRef<Path>, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    real().write_atomic(path.as_ref(), bytes.as_ref(), Perms::Exact(Mode::FILE))
}

/// A program at `path` that does what `script` says to `sh`: a link to `stand_in.sh`, which
/// says why it is not written itself.
pub fn write_script(path: impl AsRef<Path>, script: &str) -> io::Result<()> {
    let path = path.as_ref();
    write(format!("{}.sh", path.display()), script)?;
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(()),
        Err(_) => std::os::unix::fs::symlink(STAND_IN, path),
    }
}

const STAND_IN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/it/stand_in.sh");

/// The bytes at `path`.
pub fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    real().read(path.as_ref())
}

/// The text at `path`.
pub fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    real().read_to_string(path.as_ref())
}

/// The directory `path` and its missing parents.
pub fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    real().create_dir_all(path.as_ref(), Mode::DIR)
}

/// The file at `path` removed.
pub fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    real().remove_file(path.as_ref())
}

/// The file at `from` copied whole to `to`.
pub fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    write(to, read(from)?)
}

/// The path of each entry of the directory `dir`, sorted by name.
pub fn entries(dir: impl AsRef<Path>) -> io::Result<Vec<PathBuf>> {
    let dir = dir.as_ref();
    let found = real().read_dir(dir)?;
    Ok(found
        .into_iter()
        .map(|entry| dir.join(entry.name))
        .collect())
}

/// Whether anything is at `path` (an error finding out is "no").
pub fn exists(path: impl AsRef<Path>) -> bool {
    real().exists(path.as_ref()).unwrap_or(false)
}
