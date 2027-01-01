//! Which release a version names.

use super::*;

/// Why: the release is compared with the ones that fit. protoc dropped a leading 3 from its
/// version between 21 and 22; Debian's and Ubuntu's still has it.
#[test]
fn a_version_names_its_release() {
    for (version, is) in [
        ("3.21.12", Some((21, 12))),
        ("3.12.4", Some((12, 4))),
        ("22.0", Some((22, 0))),
        ("37.1", Some((37, 1))),
        ("38.0-rc1", Some((38, 0))),
        ("37", None),
        ("", None),
        ("no protoc", None),
    ] {
        assert_eq!(release(version), is, "{version}");
    }
}

/// Why: protobuf refuses what a protoc newer than itself writes, so the lock bounds it. A
/// package that only needs protobuf names it too, and another's name may begin alike.
#[test]
fn a_lock_says_which_protobuf_the_project_runs_with() {
    let lock = "version = 1\n\n[[package]]\nname = \"angzarr\"\nversion = \"0.1.0\"\n\
                dependencies = [\n    { name = \"protobuf\" },\n]\n\n\
                [[package]]\nname = \"protobuf-stubs\"\nversion = \"9.9.9\"\n\n\
                [[package]]\nname = \"protobuf\"\nversion = \"7.35.1\"\n";
    let is = Some(((35, 1), "7.35.1".to_string()));
    assert_eq!(locked_protobuf(lock), is);
    assert_eq!(locked_protobuf("version = 1\n"), None);
}

/// Why: a module in no folder kept protoc's import of its neighbour, which is installed
/// nowhere.
#[test]
fn a_module_in_no_folder_imports_its_neighbour_from_its_package() {
    let fs = file_system::Rooted::temp().unwrap();
    let (out, to) = (Path::new("/out"), Path::new("/app/_gen"));
    for (path, text) in [
        ("alone_pb2.py", "import beside_pb2 as b\n"),
        ("beside_pb2.py", ""),
        ("shop/v1/c_pb2.pyi", "from shop.v2 import d_pb2 as d\n"),
        ("shop/v2/d_pb2.py", ""),
    ] {
        write_creating(&fs, &out.join(path), text).unwrap();
    }
    rerooted(&fs, out, to).unwrap();
    let read = |path: &str| fs.read_to_string(&to.join(path)).unwrap();
    let alone = read("alone_pb2.py");
    assert!(
        alone.ends_with("\nfrom . import beside_pb2 as b\n"),
        "{alone}"
    );
    let deep = read("shop/v1/c_pb2.pyi");
    assert!(deep.ends_with("\nfrom ..v2 import d_pb2 as d\n"), "{deep}");
}
