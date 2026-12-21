//! A build script's `OUT_DIR` is an absolute path, Cargo's. One that is empty
//! or relative would put the generated files wherever the process happens to
//! run (a test's is the crate's directory), so it is refused and nothing is
//! written. Alone in its process (`alone`), as it sets `OUT_DIR` for the process.

use crate::alone::alone;
use std::path::Path;

use angzarr_build::{BuildError, Includes};

#[test]
fn test_an_empty_or_relative_out_dir_is_refused_and_nothing_is_written() {
    alone(
        concat!(
            module_path!(),
            "::test_an_empty_or_relative_out_dir_is_refused_and_nothing_is_written"
        ),
        || {
            let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../angzarr-codegen/tests/fixtures")
                .display()
                .to_string();
            for value in ["", "out/relative"] {
                // SAFETY: this process runs this test alone (`alone`); nothing else
                // reads the environment.
                unsafe { std::env::set_var("OUT_DIR", value) };
                let error = angzarr_build::wire(
                    &["orders/v1/orders.proto"],
                    &Includes::embedded(&[&fixtures]),
                )
                .expect_err(value);
                assert_eq!(
                    error,
                    BuildError::OutDirNotAbsolute {
                        path: value.to_string()
                    },
                    "OUT_DIR={value:?}"
                );
                assert!(
                    !crate::disk::exists(
                        Path::new(env!("CARGO_MANIFEST_DIR")).join("angzarr-wire.rs")
                    ),
                    "OUT_DIR={value:?} wrote into the crate directory"
                );
            }
        },
    );
}
