//! The real filesystem the tests reach the disk through (rust-support's
//! seam, CLAUDE.md, Layout): a test's config files, sockets, marks and logs,
//! and procfs, are on the disk, where the host and its children reach them.
//! Each helper is one `Fs` call on [`real`], answering as `std::fs` would.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use file_system::{Fs, Meta, Open, Perms};
use os::Mode;

/// The operating system's filesystem, a relative path the crate's, as cargo
/// runs a test in it.
pub(crate) fn real() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR")))
        .expect("the manifest directory is absolute")
}

/// [`real`], as a test gives it to a host.
pub(crate) fn given() -> std::sync::Arc<dyn Fs> {
    std::sync::Arc::new(real())
}

/// `bytes` written whole at `path`.
pub(crate) fn write(path: impl AsRef<Path>, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    real().write_atomic(path.as_ref(), bytes.as_ref(), Perms::Exact(Mode::FILE))
}

/// The bytes at `path`.
pub(crate) fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    real().read(path.as_ref())
}

/// The text at `path`.
pub(crate) fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    real().read_to_string(path.as_ref())
}

/// The file (or socket) at `path` removed.
pub(crate) fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    real().remove_file(path.as_ref())
}

/// What is at `path`, links followed.
pub(crate) fn metadata(path: impl AsRef<Path>) -> io::Result<Meta> {
    real().metadata(path.as_ref())
}

/// The path of each entry of the directory `dir`, sorted by name.
pub(crate) fn entries(dir: impl AsRef<Path>) -> io::Result<Vec<PathBuf>> {
    let dir = dir.as_ref();
    let found = real().read_dir(dir)?;
    Ok(found
        .into_iter()
        .map(|entry| dir.join(entry.name))
        .collect())
}

/// Whether anything is at `path` (an error finding out is "no").
pub(crate) fn exists(path: impl AsRef<Path>) -> bool {
    real().exists(path.as_ref()).unwrap_or(false)
}

/// The file at `path`, created if missing, every write landing at its end.
pub(crate) fn append(path: impl AsRef<Path>) -> io::Result<File> {
    real().open(path.as_ref(), Open::Append(Mode::FILE))
}

/// The file at `path` opened for writing, created if missing, never
/// truncated.
pub(crate) fn for_writing(path: impl AsRef<Path>) -> io::Result<File> {
    real().open(path.as_ref(), Open::Create(Mode::FILE))
}
