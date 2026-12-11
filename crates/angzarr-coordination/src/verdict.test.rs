//! A verdict carries its key and every arg, named and in order: the runtime
//! answers it as is, so a dropped or renamed arg would reach the client.

use super::*;

/// Each arg keeps its name and value, in the order given.
#[test]
fn a_verdict_keeps_its_key_and_args_in_order() {
    let verdict = Verdict::of(
        AngzarrReason::UndeclaredOutput,
        [
            ("component", "p".to_string()),
            ("output_type", "t".to_string()),
        ],
    );
    assert_eq!(verdict.reason, AngzarrReason::UndeclaredOutput);
    assert_eq!(
        verdict.args,
        vec![
            ("component".to_string(), "p".to_string()),
            ("output_type".to_string(), "t".to_string()),
        ]
    );
}
