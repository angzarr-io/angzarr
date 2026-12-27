//! The embedded protos are angzarr-project's, byte for byte, and written
//! out they form an include directory protoc can import from.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use angzarr_proto::protos::{write_include_dir, FILES};
// The filesystem the caller hands in: a re-rooted temporary one, and a
// recorder over it that keeps every call that changes the disk.
use file_system::{Call, Fs, Recording, Rooted};

// A test's scratch directory, removed when it drops, on a panic too.
use test_dir::TestDir;

/// The proto root build.rs generated the library from (exported by it).
fn repo_proto() -> PathBuf {
    PathBuf::from(env!("ANGZARR_PROTO_ROOT"))
}

#[test]
fn every_embedded_proto_is_the_repositorys() {
    let paths: Vec<_> = FILES.iter().map(|f| f.path).collect();
    assert!(paths.contains(&"io/angzarr/v1/options.proto"));
    assert!(paths.contains(&"io/angzarr/v1/types.proto"));
    let fs = crate::real();
    for file in FILES {
        let on_disk = fs.read_to_string(&repo_proto().join(file.path)).unwrap();
        assert_eq!(file.contents, on_disk, "{}", file.path);
    }
}

#[test]
fn written_out_they_are_an_include_directory() {
    let dir = TestDir::new(env!("CARGO_PKG_NAME"));
    // The real filesystem, as a build script hands it in: protoc reads the
    // directory itself.
    let fs = file_system::Os::new(os::host(), &dir).unwrap();
    let include = write_include_dir(&fs, &dir).unwrap();
    assert_eq!(include, *dir);
    let fs = crate::real();
    for file in FILES {
        assert_eq!(
            fs.read_to_string(&include.join(file.path)).unwrap(),
            file.contents
        );
    }
    // Every import between them resolves inside the directory
    // (google/protobuf/* aside, which protoc supplies; google/rpc/code.proto
    // is embedded, for reasons.proto).
    for file in FILES {
        for line in file.contents.lines() {
            let Some(rest) = line.trim().strip_prefix("import \"") else {
                continue;
            };
            let import = rest.trim_end_matches("\";");
            if !import.starts_with("google/protobuf/") {
                assert!(
                    fs.exists(&include.join(import)).unwrap(),
                    "{} imports {import}",
                    file.path
                );
            }
        }
    }
}

/// Why: CLAUDE.md requires a crate that touches files to go through the
/// `file_system::Fs` its caller hands in, so a build script can pass the
/// real filesystem and a test a re-rooted one. A `write_include_dir` that
/// reached past the seam to `std::fs` would write the caller's path on the
/// real disk instead. The directory named here, `/angzarr-proto-include`,
/// exists only under the `Rooted` filesystem's own root: the files are
/// readable there through that filesystem, by the caller's paths, only if
/// they were written through it; and every call that changed the disk was
/// the recorder's, each one inside the include directory.
#[test]
fn the_protos_are_written_only_through_the_filesystem_the_caller_hands_in() {
    let rooted: Arc<dyn Fs> = Arc::new(Rooted::temp().unwrap());
    let fs = Recording::over(Arc::clone(&rooted));
    let dir = Path::new("/angzarr-proto-include");

    let include = write_include_dir(&fs, dir).unwrap();

    assert_eq!(include, dir);
    for file in FILES {
        assert_eq!(
            rooted.read_to_string(&dir.join(file.path)).unwrap(),
            file.contents,
            "{}",
            file.path
        );
    }
    let calls = fs.calls();
    assert!(
        !calls.is_empty(),
        "nothing was written through the given fs"
    );
    for call in &calls {
        // The include directory's own ancestors (`/`) may be made or synced.
        let inside = touched(call)
            .iter()
            .all(|p| p.starts_with(dir) || dir.starts_with(p));
        assert!(inside, "a call outside the include directory: {call:?}");
    }
}

/// The paths a disk-changing call names.
fn touched(call: &Call) -> Vec<&Path> {
    match call {
        Call::WriteAtomic(p)
        | Call::Create(p)
        | Call::CreateDirAll(p)
        | Call::RemoveFile(p)
        | Call::RemoveDirAll(p)
        | Call::RemoveDir(p)
        | Call::SyncDir(p)
        | Call::SyncFile(p)
        | Call::SetPermissions(p)
        | Call::MakeTempDir(p) => vec![p],
        Call::Rename { from, to } | Call::RenameNoreplace { from, to } => vec![from, to],
        Call::SymlinkDir { target, link } => vec![target, link],
    }
}
