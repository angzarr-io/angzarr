//! What the tests share: a re-rooted temporary filesystem, the test's own
//! [`TestClock`], the well-known types' pool and messages encoded as a
//! writer encodes them, and [`Faulty`], a filesystem that fails the calls a
//! test names, so a test reaches each failure without waiting for the disk
//! to fail.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use file_system::{CwdError, Entry, Fs, Meta, Open, Perms, Rooted};
use os::Mode;
use prost::encoding::{encode_key, encode_varint, WireType};
use prost::Message;
use prost_reflect::DescriptorPool;
use prost_types::Any;

use crate::{Clock, Delivery, Next};

/// Where the tests' queue is, on its filesystem.
pub(crate) const DIR: &str = "/queue";

/// The prefix every type URL here has.
pub(crate) const PREFIX: &str = "type.googleapis.com/";

/// A type no pool here names.
pub(crate) const MISSING: &str = "type.googleapis.com/nowhere.v1.Missing";

/// The test's clock: it stands still until the test moves it.
#[derive(Debug)]
pub(crate) struct TestClock(Mutex<SystemTime>);

impl TestClock {
    /// A clock at `nanos` after the Unix epoch.
    pub(crate) fn at(nanos: u64) -> Arc<TestClock> {
        Arc::new(TestClock(Mutex::new(at(nanos))))
    }

    /// Set it to `nanos` after the Unix epoch.
    pub(crate) fn set(&self, nanos: u64) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = at(nanos);
    }

    /// Move it on by `by`.
    pub(crate) fn advance(&self, by: Duration) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }
}

impl Clock for TestClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The time `nanos` after the Unix epoch.
pub(crate) fn at(nanos: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(nanos)
}

/// A temporary filesystem of the test's own, removed when dropped.
pub(crate) fn temp() -> Arc<Rooted> {
    Arc::new(Rooted::temp().expect("a temporary root"))
}

/// The well-known types' pool, `Any` among them.
pub(crate) fn pool() -> DescriptorPool {
    DescriptorPool::global()
}

/// `message`, packed as a writer packs it: its full name under [`PREFIX`].
pub(crate) fn any_of(name: &str, message: &impl Message) -> Any {
    Any {
        type_url: format!("{PREFIX}{name}"),
        value: message.encode_to_vec(),
    }
}

/// `bytes` with a field no well-known type declares (field 127, varint 1)
/// after them.
pub(crate) fn with_unknown(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.extend([0xF8, 0x07, 0x01]);
    bytes
}

/// A length-delimited field `tag` holding `bytes`, as protobuf encodes it.
pub(crate) fn field(tag: u32, bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    encode_key(tag, WireType::LengthDelimited, &mut out);
    encode_varint(bytes.len() as u64, &mut out);
    out.extend_from_slice(bytes);
    out
}

/// The file names in `sub` of the queue at [`DIR`] on `fs`; none when the
/// directory is not there.
pub(crate) fn names(fs: &dyn Fs, sub: &str) -> Vec<String> {
    match fs.read_dir(&Path::new(DIR).join(sub)) {
        Ok(entries) => entries
            .into_iter()
            .map(|e| e.name.to_string_lossy().into_owned())
            .collect(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("cannot list {sub}: {e}"),
    }
}

/// The bytes of `name` in `sub` (`""`: the queue's own directory).
pub(crate) fn bytes(fs: &dyn Fs, sub: &str, name: &str) -> Vec<u8> {
    fs.read(&Path::new(DIR).join(sub).join(name))
        .expect("the file is there")
}

/// Write `bytes` into `sub` under `name`, as a writer that bypassed the
/// queue would (a file of another version, or damaged).
pub(crate) fn plant(fs: &dyn Fs, sub: &str, name: &str, bytes: &[u8]) {
    let dir = Path::new(DIR).join(sub);
    fs.create_dir_all(&dir, Mode::from_bits(0o700))
        .expect("the directory is made");
    fs.write_atomic(&dir.join(name), bytes, Perms::Exact(Mode::from_bits(0o600)))
        .expect("the file is written");
}

/// The delivery `try_next` handed, which must be one, and its token.
pub(crate) fn delivery<T: std::fmt::Debug, M: std::fmt::Debug>(
    next: Option<Next<T, M>>,
) -> (T, Delivery<M>) {
    match next {
        Some(Next::Delivery(token, delivery)) => (token, delivery),
        other => panic!("expected a delivery, got {other:?}"),
    }
}

/// A filesystem call [`Faulty`] can fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    /// [`Fs::create_dir_all`].
    Mkdir,
    /// [`Fs::open`] to create.
    Create,
    /// [`Fs::sync_file`].
    SyncFile,
    /// [`Fs::sync_dir`].
    SyncDir,
    /// [`Fs::rename_noreplace`], by its target.
    Rename,
    /// [`Fs::remove_file`].
    Remove,
    /// [`Fs::read`].
    Read,
    /// [`Fs::read_dir`].
    List,
}

/// Another filesystem, but for the calls of an [`Op`] on a path under one
/// a test named, which fail (`Other`, "injected").
#[derive(Debug)]
pub(crate) struct Faulty {
    inner: Arc<dyn Fs>,
    faults: Mutex<Vec<(Op, PathBuf)>>,
}

impl Faulty {
    pub(crate) fn over(inner: Arc<dyn Fs>) -> Faulty {
        Faulty {
            inner,
            faults: Mutex::new(Vec::new()),
        }
    }

    /// Fail every `op` on a path under `under` from now on.
    pub(crate) fn fail(&self, op: Op, under: &str) {
        self.faults
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((op, PathBuf::from(under)));
    }

    /// Fail nothing from now on.
    pub(crate) fn heal(&self) {
        self.faults
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn check(&self, op: Op, path: &Path) -> io::Result<()> {
        let faults = self.faults.lock().unwrap_or_else(PoisonError::into_inner);
        if faults
            .iter()
            .any(|(o, under)| *o == op && path.starts_with(under))
        {
            return Err(io::Error::other("injected"));
        }
        Ok(())
    }
}

impl Fs for Faulty {
    fn cwd(&self) -> Result<&Path, CwdError> {
        self.inner.cwd()
    }

    fn os(&self) -> &dyn ::os::Os {
        self.inner.os()
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.check(Op::Read, path)?;
        self.inner.read(path)
    }

    fn read_to_string(&self, path: &Path) -> io::Result<String> {
        self.inner.read_to_string(path)
    }

    fn write_atomic(&self, path: &Path, bytes: &[u8], perms: Perms) -> io::Result<()> {
        self.inner.write_atomic(path, bytes, perms)
    }

    fn open(&self, path: &Path, how: Open) -> io::Result<File> {
        if how != Open::Read {
            self.check(Op::Create, path)?;
        }
        self.inner.open(path, how)
    }

    fn create_dir_all(&self, path: &Path, mode: Mode) -> io::Result<()> {
        self.check(Op::Mkdir, path)?;
        self.inner.create_dir_all(path, mode)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.check(Op::Remove, path)?;
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.check(Op::Rename, to)?;
        self.inner.rename_noreplace(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.check(Op::SyncDir, dir)?;
        self.inner.sync_dir(dir)
    }

    fn sync_file(&self, file: &File, path: &Path) -> io::Result<()> {
        self.check(Op::SyncFile, path)?;
        self.inner.sync_file(file, path)
    }

    fn set_permissions(&self, path: &Path, mode: Mode) -> io::Result<()> {
        self.inner.set_permissions(path, mode)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<Entry>> {
        self.check(Op::List, path)?;
        self.inner.read_dir(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<Meta> {
        self.inner.metadata(path)
    }

    fn symlink_metadata(&self, path: &Path) -> io::Result<Meta> {
        self.inner.symlink_metadata(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.inner.exists(path)
    }

    fn canonicalize(&self, path: &Path) -> io::Result<PathBuf> {
        self.inner.canonicalize(path)
    }

    fn symlink_dir(&self, target: &Path, link: &Path) -> io::Result<()> {
        self.inner.symlink_dir(target, link)
    }

    fn read_link(&self, link: &Path) -> io::Result<PathBuf> {
        self.inner.read_link(link)
    }

    fn make_temp_dir(&self, parent: &Path, prefix: &str) -> io::Result<PathBuf> {
        self.inner.make_temp_dir(parent, prefix)
    }

    fn real_path(&self, path: &Path) -> io::Result<PathBuf> {
        self.inner.real_path(path)
    }

    fn same_file(&self, file: &File, path: &Path) -> io::Result<bool> {
        self.inner.same_file(file, path)
    }
}
