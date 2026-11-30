//! The credential never renders.

use super::Bearer;

/// Why: a bearer's secret must never reach a log: its `Debug` names the type
/// and nothing else.
#[test]
fn a_bearer_never_renders_its_secret() {
    let bearer = Bearer::new("hunter2");
    assert_eq!(format!("{bearer:?}"), "Bearer(..)");
    assert_eq!(bearer.as_str(), "hunter2");
}
