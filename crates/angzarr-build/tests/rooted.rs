//! A generator given a filesystem works on that filesystem alone: its
//! protos are read from it, its output written to it, and only what opens
//! files itself (protoc, Cargo) is told where they are on disk.

use std::path::Path;

use angzarr_build::{BuildError, Includes, Out, register_into};
use file_system::{Fs, Perms, Rooted};
use os::Mode;

const SHOP: &str = "shop/v1/shop.proto";

/// The real filesystem, a relative path resolved against the crate's
/// directory.
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// The fixture proto `SHOP`, from the real filesystem.
fn shop_proto() -> String {
    let fixtures = Path::new("../angzarr-codegen/tests/fixtures");
    real_fs().read_to_string(&fixtures.join(SHOP)).unwrap()
}

/// `text` at `path` on `fs`, its directory made.
fn put(fs: &dyn Fs, path: &Path, text: &str) {
    fs.create_dir_all(path.parent().unwrap(), Mode::DIR)
        .unwrap();
    fs.write_atomic(path, text.as_bytes(), Perms::Exact(Mode::FILE))
        .unwrap();
}

/// A temporary filesystem holding `SHOP` under `/protos` and an empty
/// `/out`.
fn rooted_shop() -> Rooted {
    let rooted = Rooted::temp().unwrap();
    put(&rooted, &Path::new("/protos").join(SHOP), &shop_proto());
    rooted.create_dir_all(Path::new("/out"), Mode::DIR).unwrap();
    rooted
}

/// `register_into` over `fs`, into `/out`, `own` its own proto roots.
fn register(fs: &dyn Fs, own: &[&str]) -> Result<Vec<String>, BuildError> {
    let out = Out {
        fs,
        dir: Path::new("/out"),
        protoc: Path::new("protoc"),
    };
    register_into(&out, &[SHOP], &Includes::embedded(own), &[], "1.0.0")
}

/// WHY: the seam is only a seam if a substituted filesystem is honoured.
/// A generator that slipped back to `std::fs`, or handed protoc a caller's
/// path instead of where the filesystem keeps it, would read no proto at
/// `/protos` and write nothing under the root (or write to the host's
/// `/out`). And generated source must name no path, the root's least of
/// all: a path in it changes its hash in every checkout, so a shared build
/// cache never hits.
#[test]
fn test_register_into_reads_and_writes_only_the_filesystem_it_is_given() {
    let rooted = rooted_shop();

    register(&rooted, &["/protos"]).unwrap();

    let register = rooted
        .read_to_string(Path::new("/out/angzarr-register.rs"))
        .unwrap();
    assert!(register.contains("fn register"), "{register}");
    let root = rooted.root().display().to_string();
    assert!(
        !register.contains(&root),
        "generated source names the root: {register}"
    );
    let on_disk = rooted.root().join("out/angzarr-register.rs");
    assert!(
        real_fs().exists(&on_disk).unwrap(),
        "the output is under the root"
    );
}

/// WHY: an own root holding angzarr's options would shadow the declared
/// copy; the check must look on the filesystem the build is given, or a
/// shadowing copy there goes unseen.
#[test]
fn test_an_own_root_holding_angzarrs_options_on_the_given_filesystem_is_refused() {
    let rooted = rooted_shop();
    put(
        &rooted,
        Path::new("/protos/io/angzarr/v1/options.proto"),
        "syntax = \"proto3\";\n",
    );

    let error = register(&rooted, &["/protos"]).unwrap_err();

    assert_eq!(
        error,
        BuildError::OwnRootHoldsAngzarrOptions {
            root: "/protos".to_string()
        }
    );
}

/// WHY: a root that cannot be looked in (here a file, not a directory) is
/// a failure to find out whether it shadows angzarr's options, never "it
/// does not": the build stops and names the path, as the caller gave it.
#[test]
fn test_an_own_root_that_cannot_be_looked_in_is_an_io_error() {
    let rooted = rooted_shop();
    let file = Path::new("/protos").join(SHOP);
    let own = file.display().to_string();

    let error = register(&rooted, &[&own]).unwrap_err();

    let options = file.join("io/angzarr/v1/options.proto");
    assert!(
        matches!(&error, BuildError::Io { path, .. } if *path == options.display().to_string()),
        "{error:?}"
    );
}
