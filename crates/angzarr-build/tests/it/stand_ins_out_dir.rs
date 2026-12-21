//! `stand_ins`, with no arguments but its protos: the output directory is
//! Cargo's. Alone in its process (`alone`), as it sets `OUT_DIR` for the process.

use crate::alone::alone;
use std::path::Path;

use test_dir::TestDir;

#[test]
fn test_stand_ins_writes_into_out_dir() {
    alone(
        concat!(module_path!(), "::test_stand_ins_writes_into_out_dir"),
        || {
            let out = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-stand-ins"));
            // SAFETY: this process runs this test alone (`alone`); nothing else
            // reads the environment.
            unsafe { std::env::set_var("OUT_DIR", &out) };
            let fixtures = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../angzarr-codegen/tests/fixtures")
                .display()
                .to_string();
            angzarr_build::stand_ins(
                &["buyin/v1/wallet.proto"],
                &angzarr_build::Includes::embedded(&[&fixtures]),
            )
            .unwrap();
            let source = crate::disk::read_to_string(out.join("angzarr-stand-ins.rs")).unwrap();
            assert!(source.contains("impl CommandTarget for Wallet"), "{source}");
        },
    );
}
