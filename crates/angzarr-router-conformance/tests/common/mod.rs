//! Running a harness's features: angzarr-project's handler-contract tier
//! (`features/handler-contract/`, the router's complete contract, decision
//! 14.42), against the tier's fixtures (`fixture/`). A harness that holds
//! a scenario out names it and why.

use std::path::PathBuf;

/// A handler-contract tier feature, by file name.
pub fn tier(feature: &str) -> PathBuf {
    PathBuf::from(env!("ANGZARR_SPEC_FEATURES"))
        .join("handler-contract")
        .join(feature)
}

/// Fails the harness when any run failed.
pub fn exit(failed: bool) {
    if failed {
        eprintln!("conformance: a feature failed");
        std::process::exit(1);
    }
}
