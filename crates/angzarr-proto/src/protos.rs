//! angzarr's `.proto` sources, embedded, for dependents that compile protos
//! of their own against angzarr's: an aggregate whose messages carry the
//! `(io.angzarr.v1.component)`, `(command)`, `(fact)` or `(event)` options
//! must let protoc import `io/angzarr/v1/options.proto`.
//!
//! Use it from a build script, with this crate as a build-dependency:
//!
//! ```ignore
//! // build.rs
//! let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());
//! let cwd = std::env::current_dir()?;
//! let fs = file_system::Os::new(os::host(), &cwd)?;
//! let angzarr = angzarr_proto::protos::write_include_dir(&fs, &out.join("angzarr-proto"))?;
//! prost_build::Config::new().compile_protos(&["proto/my/v1/state.proto"], &["proto".into(), angzarr])?;
//! ```
//!
//! The files are the ones this crate's types were generated from, byte for
//! byte, under their import paths; `google/protobuf/*` comes from protoc's
//! own include directory, as usual. Generate only your own files: angzarr's
//! messages are this crate's (map them with prost-build's `extern_path` if
//! your messages embed any).
//!
//! [`write_include_dir`] writes through the `file_system::Fs` its caller
//! hands in (a build script the real one, a test a re-rooted one), and is
//! compiled off wasm32 only: rust-support's `file-system` takes the host's
//! syscalls (`os`), which have no wasm32-unknown-unknown build. [`FILES`]
//! is on every target.

#[cfg(not(target_arch = "wasm32"))]
use std::io;
#[cfg(not(target_arch = "wasm32"))]
use std::path::{Path, PathBuf};

#[cfg(not(target_arch = "wasm32"))]
use file_system::{Fs, Perms};
#[cfg(not(target_arch = "wasm32"))]
use os::Mode;

/// One embedded proto: its import path and its contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtoFile {
    /// As an `import` names it, e.g. `io/angzarr/v1/options.proto`.
    pub path: &'static str,
    pub contents: &'static str,
}

/// Every proto this crate was generated from: every file under
/// `io/angzarr/v1/`, core's package, which imports nothing else of
/// angzarr's, no sererr and no `google/api` (decision 14.64). build.rs
/// lists them.
pub const FILES: &[ProtoFile] = include!(concat!(env!("OUT_DIR"), "/proto_files.rs"));

/// Write [`FILES`] under `dir` on `fs` (created if needed), each at its
/// import path, replacing what is there and keeping an existing file's
/// mode, and return `dir`: an include directory for protoc (which opens
/// it itself, so on a re-rooted `fs` pass protoc `fs.real_path(dir)`).
///
/// # Errors
/// Any I/O error creating the directories or writing a file.
#[cfg(not(target_arch = "wasm32"))]
pub fn write_include_dir(fs: &dyn Fs, dir: &Path) -> io::Result<PathBuf> {
    for file in FILES {
        let target = dir.join(file.path);
        if let Some(parent) = target.parent() {
            fs.create_dir_all(parent, Mode::DIR)?;
        }
        fs.write_atomic(&target, file.contents.as_bytes(), Perms::KeepOr(Mode::FILE))?;
    }
    Ok(dir.to_path_buf())
}
