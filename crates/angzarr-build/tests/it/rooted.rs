//! A generation given a filesystem works on that filesystem alone: its protos are read
//! from it, its output written to it, and only what opens files itself (protoc, Cargo)
//! is told where they are on disk.

use std::path::Path;

use angzarr_build::{BuildError, Crate, Existing, Generation, Includes, Out, Protoc};
use file_system::{Fs, Perms, Rooted};
use os::Mode;

const SHOP: &str = "shop/v1/shop.proto";

/// The real filesystem, a relative path resolved against the crate's
/// directory.
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// `text` at `path` on `fs`, its directory made.
fn put(fs: &dyn Fs, path: &Path, text: &str) {
    fs.create_dir_all(path.parent().unwrap(), Mode::DIR)
        .unwrap();
    fs.write_atomic(path, text.as_bytes(), Perms::Exact(Mode::FILE))
        .unwrap();
}

/// A temporary filesystem holding a crate `/shop` of the fixture proto `SHOP`, and an
/// empty `/out`.
fn rooted_shop() -> Rooted {
    let rooted = Rooted::temp().unwrap();
    let fixtures = Path::new("../angzarr-codegen/tests/fixtures");
    let shop = real_fs().read_to_string(&fixtures.join(SHOP)).unwrap();
    put(&rooted, &Path::new("/shop/proto").join(SHOP), &shop);
    rooted.create_dir_all(Path::new("/out"), Mode::DIR).unwrap();
    rooted
}

/// WHY: the seam is only a seam if a substituted filesystem is honoured.
/// A generation that slipped back to `std::fs`, or handed protoc a caller's
/// path instead of where the filesystem keeps it, would read no proto at
/// `/shop` and write nothing under the root (or write to the host's
/// `/out`). And generated source must name no path, the root's least of
/// all: a path in it changes its hash in every checkout, so a shared build
/// cache never hits.
#[test]
fn test_a_generation_reads_and_writes_only_the_filesystem_it_is_given() {
    let rooted = rooted_shop();
    let out = Out {
        fs: &rooted,
        dir: Path::new("/out"),
        protoc: Path::new("protoc"),
    };
    let of = Crate {
        dir: Path::new("/shop"),
        name: "shop",
        version: "1.0.0",
        links: true,
        handed: &[],
    };

    let told = Generation::new().generate_into(&out, &of).unwrap();

    let made = Path::new("/out/angzarr.rs");
    let made = rooted.read_to_string(made).unwrap();
    assert!(made.contains("pub struct Components"), "{made}");
    let root = rooted.root().display().to_string();
    assert!(!made.contains(&root), "generated source names the root");
    let on_disk = rooted.root().join("out/angzarr.rs");
    assert!(real_fs().exists(&on_disk).unwrap());
    // Cargo, and protoc in another crate's build, open what they are told of.
    let paths = told.iter().filter(|line| !line.contains("PACKAGES"));
    for line in paths {
        let (_, path) = line.rsplit_once('=').unwrap();
        assert!(real_fs().exists(Path::new(path)).unwrap(), "{line}");
    }
}

/// The scaffold of the shop from the proto roots `own`, on `rooted`.
fn scaffold(rooted: &Rooted, own: &[&str]) -> Result<(), BuildError> {
    let protoc = Protoc {
        includes: Includes::embedded(own),
        scratch: Path::new("/scratch"),
        program: Path::new("protoc"),
    };
    let src = Path::new("/src");
    angzarr_build::scaffold_into(rooted, src, &[SHOP], &protoc, Existing::Keep).map(|_| ())
}

/// WHY: an own root holding angzarr's options would shadow the declared
/// copy; the check must look on the filesystem the scaffold is given, or a
/// shadowing copy there goes unseen.
#[test]
fn test_an_own_root_holding_angzarrs_options_on_the_given_filesystem_is_refused() {
    let rooted = rooted_shop();
    let options = Path::new("/shop/proto/io/angzarr/v1/options.proto");
    put(&rooted, options, "syntax = \"proto3\";\n");
    let root = "/shop/proto".to_string();
    let refused = BuildError::OwnRootHoldsAngzarrOptions { root };
    assert_eq!(scaffold(&rooted, &["/shop/proto"]), Err(refused));
}

/// WHY: a root that cannot be looked in (here a file, not a directory) is
/// a failure to find out whether it shadows angzarr's options, never "it
/// does not": the run stops and names the path, as the caller gave it.
#[test]
fn test_an_own_root_that_cannot_be_looked_in_is_an_io_error() {
    let rooted = rooted_shop();
    let file = Path::new("/shop/proto").join(SHOP);

    let error = scaffold(&rooted, &[&file.display().to_string()]).unwrap_err();

    let options = file.join("io/angzarr/v1/options.proto");
    assert!(
        matches!(&error, BuildError::Io { path, .. } if *path == options.display().to_string()),
        "{error:?}"
    );
}
