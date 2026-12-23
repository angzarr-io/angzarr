//! What a handler tells its host: an anomaly's code and args.

use super::*;
use angzarr_proto::v1::Uuid;

/// Why (decision 14.172 as amended): an anomaly goes to a host's log, and to
/// its metrics by code, so its code is stable and its args name the handler,
/// the stream (its edition too) and both sequences; never English. Its en-US
/// message uses exactly those args.
#[test]
fn an_anomaly_is_its_code_and_args_with_its_message() {
    let root = Uuid::from_bytes([2; 16]);
    let anomaly = |edition: Option<&str>| Anomaly {
        subscription: "projector".to_string(),
        stream: Cover {
            aggregate: "mutant".to_string(),
            root: Some(root.clone()),
            edition: edition.map(str::to_string),
        },
        sequence: 4,
        mark: 3,
    };
    for (edition, at) in [(None, ""), (Some("whatif"), "@whatif")] {
        assert_eq!(
            anomaly(edition).to_string(),
            format!(
                "angzarr-bus-mark-unmoved subscription=projector \
                 stream=mutant/{root}{at} sequence=4 mark=3"
            )
        );
    }
    let (name, text) = crate::EN_US;
    assert_eq!(name, "angzarr-bus");
    let samples: Vec<Box<dyn Diagnostic>> = vec![Box::new(anomaly(None))];
    assert_eq!(coded_diagnostic::catalog::check(name, text, &samples), []);
}
