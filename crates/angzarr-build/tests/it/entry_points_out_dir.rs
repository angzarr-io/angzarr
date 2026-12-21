//! The build-script entry points that write into Cargo's `OUT_DIR` with no
//! directory argument: each writes what its `_into` form does, into the
//! variable's directory. Alone in its process (`alone`), as it sets `OUT_DIR` for the
//! process.

use crate::alone::alone;
use std::path::Path;

use angzarr_build::Includes;
use test_dir::TestDir;

#[test]
fn test_markup_domain_register_and_adapters_write_into_out_dir() {
    alone(
        concat!(
            module_path!(),
            "::test_markup_domain_register_and_adapters_write_into_out_dir"
        ),
        || {
            let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-entry-points"));
            // SAFETY: this process runs this test alone (`alone`); nothing else
            // reads the environment.
            unsafe { std::env::set_var("OUT_DIR", &out) };
            let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../angzarr-codegen/tests/fixtures")
                .display()
                .to_string();
            let roots = [fixtures.as_str()];
            let includes = Includes::embedded(&roots);
            let protos = &["shop/v1/shop.proto"];
            let wire = [("shop.v1", "crate::wire")];
            let written = |name: &str| {
                let path = out.join(name);
                assert!(
                    !crate::disk::exists(&path),
                    "{name} is written by its own call only"
                );
                path
            };

            let domain = written("shop.v1.domain.rs");
            let register = written("angzarr-register.rs");
            let adapters = written("angzarr-adapters.rs");

            angzarr_build::markup_domain(protos, &includes, &wire).unwrap();
            let source = crate::disk::read_to_string(&domain).unwrap();
            assert!(!source.trim().is_empty(), "{source}");
            assert!(!crate::disk::exists(&register) && !crate::disk::exists(&adapters));

            angzarr_build::register(protos, &includes, &[]).unwrap();
            let source = crate::disk::read_to_string(&register).unwrap();
            assert!(source.contains("register"), "{source}");

            angzarr_build::adapters(protos, &includes, &[]).unwrap();
            let source = crate::disk::read_to_string(&adapters).unwrap();
            assert!(source.contains("mod adapters"), "{source}");
        },
    );
}
