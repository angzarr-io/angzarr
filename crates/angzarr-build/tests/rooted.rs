//! A generator given a filesystem works on that filesystem alone: its
//! protos are read from it, its output written to it, and only what opens
//! files itself (protoc, Cargo) is told where they are on disk.

use std::path::Path;

use angzarr_build::{Includes, register_into};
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

/// WHY: the seam is only a seam if a substituted filesystem is honoured.
/// A generator that slipped back to `std::fs`, or handed protoc a caller's
/// path instead of where the filesystem keeps it, would read no proto at
/// `/protos` and write nothing under the root (or write to the host's
/// `/out`). And generated source must name no path, the root's least of
/// all: a path in it changes its hash in every checkout, so a shared build
/// cache never hits.
#[test]
fn test_register_into_reads_and_writes_only_the_filesystem_it_is_given() {
    let rooted = Rooted::temp().unwrap();
    let proto = Path::new("/protos").join(SHOP);
    rooted
        .create_dir_all(proto.parent().unwrap(), Mode::DIR)
        .unwrap();
    rooted
        .write_atomic(&proto, shop_proto().as_bytes(), Perms::Exact(Mode::FILE))
        .unwrap();
    let out = Path::new("/out");
    rooted.create_dir_all(out, Mode::DIR).unwrap();

    register_into(
        &rooted,
        out,
        &[SHOP],
        &Includes::embedded(&["/protos"]),
        &[],
    )
    .unwrap();

    let register = rooted
        .read_to_string(&out.join("angzarr-register.rs"))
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
