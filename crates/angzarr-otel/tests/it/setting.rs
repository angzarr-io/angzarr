use crate::listener::{ORDER, lines, telemetry};

const ADDRESS: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

/// Why (C-2496): most programs have no collector. One that sent somewhere all the same, as
/// the standard would, would try somebody else's port for as long as it runs.
// @spec MANAGE-MEASURE-007
#[tokio::test]
async fn nothing_is_made_ready_without_an_address() {
    let address = (ADDRESS, "http://collector.example:4317");
    let often = ("OTEL_METRIC_EXPORT_INTERVAL", "never");
    let none = "none";
    let nothing: [&[(&str, &str)]; 5] = [
        &[],
        &[(ADDRESS, "  "), ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")],
        &[often, ("OTEL_EXPORTER_OTLP_HEADERS", "authorization=x")],
        &[address, ("OTEL_SDK_DISABLED", "True"), often],
        &[
            address,
            ("OTEL_TRACES_EXPORTER", none),
            ("OTEL_METRICS_EXPORTER", none),
            often,
        ],
    ];
    for told in nothing {
        let telemetry = telemetry(told);
        assert!(telemetry.is_named(), "{told:?}");
        let layer = telemetry.layer::<tracing_subscriber::Registry>();
        assert!(layer.is_none(), "{told:?}");
        let sending = telemetry.begin(ORDER);
        assert!(!sending.traces().is_on(), "{told:?}");
        // Without waiting: there is nobody to wait for.
        sending.stop(std::time::Duration::MAX).await;
    }
    assert_eq!(
        lines("off: OTEL_EXPORTER_OTLP_ENDPOINT is not set").len(),
        3
    );
    assert_eq!(lines("off: OTEL_SDK_DISABLED is true").len(), 1);
    let none = "off: OTEL_TRACES_EXPORTER and OTEL_METRICS_EXPORTER are none";
    assert_eq!(lines(none).len(), 1);
    let said = lines("built in and off: OTEL_");
    assert!(
        said.iter().all(|line| line.starts_with("DEBUG")),
        "{said:?}"
    );
}

/// Why: a slip of the pen in what is sent beside the work must not stop the work. The
/// operator is told which variable to mend, once, and not what it says: a password can
/// stand in any of them. What is right is sent.
// @spec MANAGE-MEASURE-007
#[tokio::test]
async fn a_value_that_cannot_be_used_is_told_without_it_and_stops_nothing() {
    let address = (ADDRESS, "http://collector.example:4317");
    let begun = |told: &[(&str, &str)]| {
        let telemetry = telemetry(told);
        let has_traces = telemetry.layer::<tracing_subscriber::Registry>().is_some();
        drop(telemetry.begin(ORDER));
        has_traces
    };
    assert!(!begun(&[(ADDRESS, "me:marker@collector")]));
    assert!(begun(&[address, ("OTEL_METRIC_EXPORT_INTERVAL", "marker")]));
    assert!(!begun(&[address, ("OTEL_TRACES_SAMPLER", "marker")]));
    let errors: Vec<_> = lines("is not sent").into_iter().collect();
    let named = [
        ADDRESS,
        "OTEL_METRIC_EXPORT_INTERVAL",
        "OTEL_TRACES_SAMPLER",
    ];
    assert_eq!(errors.len(), named.len(), "{errors:?}");
    for (error, variable) in errors.iter().zip(named) {
        assert!(
            error.starts_with("ERROR") && error.contains(variable),
            "{error}"
        );
    }
    assert!(lines("marker").is_empty());
    assert_eq!(lines("off: what is set cannot be used").len(), 1);
    let place = "http://collector.example:4317";
    assert_eq!(
        lines(&format!("traces are sent to {place}, no measures")).len(),
        1
    );
    assert_eq!(
        lines(&format!("measures are sent to {place}, no traces")).len(),
        1
    );
}
