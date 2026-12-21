//! What a build script calls: `wire_with` writes into Cargo's `OUT_DIR`, with
//! the caller's extern paths applied. Alone in its process (`alone`), as it sets
//! `OUT_DIR` for the process.

use crate::alone::alone;
use test_dir::TestDir;

/// A build script that maps an imported package gets its prost types in
/// `OUT_DIR`, referencing the mapped Rust path: `wire_with` is the entry
/// point a consumer's build script calls, so it must generate, not only
/// `wire_with_into`.
#[test]
fn test_wire_with_writes_into_out_dir_with_the_extern_paths() {
    alone(
        concat!(
            module_path!(),
            "::test_wire_with_writes_into_out_dir_with_the_extern_paths"
        ),
        || {
            let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-wire-with-out-dir"));
            // SAFETY: this process runs this test alone (`alone`); nothing else
            // reads the environment.
            unsafe { std::env::set_var("OUT_DIR", &out) };
            let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-wire-with-root"));
            let write = |name: &str, source: &str| {
                let path = root.join(name);
                crate::disk::create_dir_all(path.parent().unwrap()).unwrap();
                crate::disk::write(&path, source).unwrap();
            };
            write(
                "beta/v1/beta.proto",
                "syntax = \"proto3\";\npackage beta.v1;\nmessage Shared { string id = 1; }\n",
            );
            write(
                "alpha/v1/alpha.proto",
                "syntax = \"proto3\";\npackage alpha.v1;\n\
             import \"beta/v1/beta.proto\";\n\
             message Local { beta.v1.Shared shared = 1; }\n",
            );
            let root = root.display().to_string();
            angzarr_build::wire_with(
                &["alpha/v1/alpha.proto"],
                &angzarr_build::Includes::embedded(&[&root]),
                &[("beta.v1", "::some_crate::b")],
            )
            .unwrap();
            let alpha = crate::disk::read_to_string(out.join("alpha.v1.rs")).unwrap();
            assert!(alpha.contains("::some_crate::b::Shared"), "{alpha}");
            assert!(!crate::disk::exists(out.join("beta.v1.rs")));
        },
    );
}
