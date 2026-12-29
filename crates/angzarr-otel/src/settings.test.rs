use file_system::Rooted;

use super::*;

const ADDRESS: (&str, &str) = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317");
const HTTP: (&str, &str) = ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");

fn told_on(fs: &dyn Fs, told: &[(&str, &str)]) -> Settings {
    let told = told.iter();
    let told = told.map(|(name, value)| (name.to_string(), value.to_string()));
    Settings::told(&told.collect(), fs)
}

fn told(told: &[(&str, &str)]) -> Settings {
    told_on(&Rooted::temp().expect("a directory"), told)
}

fn traces_to(settings: Settings) -> To {
    settings.traces.expect("they are sent").0
}

/// Why: an operator sets the address alone, and counts on what the standard says of the
/// rest.
// @spec MANAGE-MEASURE-007
#[test]
fn an_address_is_enough() {
    let settings = told(&[ADDRESS]);
    assert!(settings.unusable.is_empty());
    let (_, interval) = settings.measures.as_ref().expect("they are sent");
    assert_eq!(*interval, Duration::from_secs(60));
    let recorded = &settings.traces.as_ref().expect("they are sent").1;
    let sampler = format!("{:?}", recorded.sampler);
    assert_eq!(sampler, "ParentBased(AlwaysOn)");
    assert_eq!(recorded.delay, Duration::from_secs(5));
    let to = traces_to(settings);
    assert_eq!(
        (to.address.as_str(), to.place.as_str()),
        (ADDRESS.1, ADDRESS.1)
    );
    assert_eq!(to.within, Duration::from_secs(10));
    assert!(!to.over_http && !to.is_encrypted);
    assert!(to.headers.is_empty() && to.certificate.is_none());
}

/// Why: over HTTP the collector is asked at one path for each signal. The address for both
/// names the collector alone; one that is given for a signal is taken as it is, as some
/// systems have paths of their own.
// @spec MANAGE-MEASURE-007
#[test]
fn over_http_an_address_for_both_is_given_the_path_of_each() {
    let settings = told(&[(ADDRESS.0, "http://collector:4318/otlp/"), HTTP]);
    let measures = settings.measures.as_ref().expect("they are sent");
    assert_eq!(measures.0.address, "http://collector:4318/otlp/v1/metrics");
    let own = ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://traces/taken");
    assert_eq!(
        traces_to(settings).address,
        "http://collector:4318/otlp/v1/traces"
    );
    assert_eq!(
        traces_to(told(&[ADDRESS, HTTP, own])).address,
        "http://traces/taken"
    );
}

/// Why: an address with a password is told in the log of every start, but for the
/// password.
// @spec MANAGE-MEASURE-007
#[test]
fn a_place_is_an_address_without_its_password() {
    let to = |address| traces_to(told(&[(ADDRESS.0, address)]));
    let both = to("http://me:marker@collector:4317/path?k=v");
    assert_eq!(both.place, ADDRESS.1);
    assert_eq!(both.address, "http://collector:4317/path?k=v");
    assert_eq!(to("https://marker@collector").address, "https://collector");
}

/// Why: what is told of a value that cannot be used names the variable to mend, its own
/// for a signal where that is the one that is wrong; and each is found before anything is
/// sent.
// @spec MANAGE-MEASURE-007
#[test]
fn each_variable_is_checked() {
    let own = "OTEL_EXPORTER_OTLP_TRACES_";
    let both = "OTEL_EXPORTER_OTLP_";
    let encrypted = "https://collector";
    let wrong = [
        ("ENDPOINT", "collector:4317", Takes::Address),
        ("ENDPOINT", "ftp://collector", Takes::Address),
        ("ENDPOINT", "http://", Takes::Address),
        ("ENDPOINT", "http://me:12/marker@collector", Takes::Address),
        ("ENDPOINT", "http://me:12#marker@collector", Takes::Address),
        ("ENDPOINT", "http://collector:port", Takes::Address),
        ("PROTOCOL", "http/json", Takes::Protocol),
        ("TIMEOUT", "10s", Takes::Milliseconds),
        ("TIMEOUT", "0", Takes::Milliseconds),
        ("TIMEOUT", "86400001", Takes::Milliseconds),
        ("HEADERS", "authorization", Takes::Headers),
        ("HEADERS", "=x", Takes::Headers),
        ("HEADERS", "a b=x", Takes::Headers),
        ("HEADERS", "a=%zz", Takes::Headers),
        ("HEADERS", "a=%0a", Takes::Headers),
        ("HEADERS", "a=\u{e9}", Takes::Headers),
        ("HEADERS", "a=%C3%A9", Takes::Headers),
    ];
    for (name, value, takes) in wrong {
        for prefix in [own, both] {
            let variable = format!("{prefix}{name}");
            let settings = told(&[ADDRESS, (&variable, value)]);
            let what = format!("{variable}={value}");
            assert_eq!(settings.unusable, [unusable(&variable, takes)], "{what}");
            assert!(settings.traces.is_none(), "{what}");
            assert_eq!(settings.measures.is_some(), prefix == own, "{what}");
        }
    }
    let alone = [
        ("OTEL_TRACES_SAMPLER", "some", Takes::Sampler),
        ("OTEL_METRIC_EXPORT_INTERVAL", "-1", Takes::Milliseconds),
        ("OTEL_BSP_SCHEDULE_DELAY", "0", Takes::Milliseconds),
        ("OTEL_RESOURCE_ATTRIBUTES", "team", Takes::Attributes),
        // No UTF-8, as a host tells it.
        ("OTEL_RESOURCE_ATTRIBUTES", "a=\u{fffd}", Takes::Attributes),
        ("OTEL_SERVICE_NAME", "\u{fffd}", Takes::Text),
    ];
    for (variable, value, takes) in alone {
        let settings = told(&[ADDRESS, (variable, value)]);
        assert_eq!(settings.unusable, [unusable(variable, takes)]);
        let is_of_measures = variable == "OTEL_METRIC_EXPORT_INTERVAL";
        assert_eq!(settings.traces.is_some(), is_of_measures, "{variable}");
        let is_of_traces = variable == SAMPLER || variable == DELAY;
        assert_eq!(settings.measures.is_some(), is_of_traces, "{variable}");
    }
    let settings = told(&[(ADDRESS.0, encrypted), HTTP]);
    assert_eq!(settings.unusable, [unusable(ADDRESS.0, Takes::Unencrypted)]);
}

/// Why: compression saves nothing in a cluster, and every receiver takes what is not
/// compressed. An operator who has it set for all his programs must get his measures.
// @spec MANAGE-MEASURE-007
#[test]
fn what_is_to_be_compressed_is_sent_as_it_is() {
    let both = "OTEL_EXPORTER_OTLP_COMPRESSION";
    let own = "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION";
    let compressed = |settings: &[(&str, &str)]| {
        let settings = told(&[&[ADDRESS], settings].concat());
        assert!(settings.unusable.is_empty() && settings.measures.is_some());
        assert!(settings.traces.is_some());
        settings.compressed.map(|unusable| unusable.variable)
    };
    assert_eq!(compressed(&[(both, "none")]), None);
    assert_eq!(compressed(&[(both, "gzip")]).as_deref(), Some(both));
    assert_eq!(
        compressed(&[(both, "none"), (own, "zstd")]).as_deref(),
        Some(own)
    );
}

/// Why: a file that is not there, or is another one, would have every connection refused,
/// for a reason that nobody would look for in it. Without encryption it is not needed.
// @spec MANAGE-MEASURE-007
#[test]
fn a_certificate_is_read_before_it_is_needed() {
    let fs = Rooted::temp().expect("a directory");
    let file = |name: &str, text: &str| std::fs::write(fs.root().join(name), text);
    file("ca.pem", "-----BEGIN CERTIFICATE-----\n").expect("written");
    file("other", "marker").expect("written");
    let variable = "OTEL_EXPORTER_OTLP_CERTIFICATE";
    let encrypted = (ADDRESS.0, "https://collector");
    for named in ["/other", "/none"] {
        let settings = told_on(&fs, &[encrypted, (variable, named)]);
        assert_eq!(settings.unusable, [unusable(variable, Takes::Certificate)]);
        assert!(
            told_on(&fs, &[ADDRESS, (variable, named)])
                .unusable
                .is_empty()
        );
    }
    let to = traces_to(told_on(&fs, &[encrypted, (variable, "/ca.pem")]));
    assert_eq!(to.certificate.expect("read").0, variable);
    assert!(to.is_encrypted);
}

/// Why: which traces are recorded decides what an operator pays for and what he finds.
// @spec MANAGE-MEASURE-007
#[test]
fn the_standards_samplers_are_known() {
    let sampler = |name: &str, ratio: &str| {
        let told = told(&[ADDRESS, (SAMPLER, name), (RATIO, ratio)]);
        let (_, recorded) = told.traces.ok_or(told.unusable)?;
        Ok::<_, Vec<Unusable>>(format!("{:?}", recorded.sampler))
    };
    let named = [
        ("always_on", "AlwaysOn"),
        ("always_off", "AlwaysOff"),
        ("traceidratio", "TraceIdRatioBased(0.25)"),
        ("parentbased_always_on", "ParentBased(AlwaysOn)"),
        ("parentbased_always_off", "ParentBased(AlwaysOff)"),
        (
            "parentbased_traceidratio",
            "ParentBased(TraceIdRatioBased(0.25))",
        ),
    ];
    for (name, is) in named {
        assert_eq!(sampler(name, "0.25").as_deref(), Ok(is));
    }
    assert_eq!(
        sampler("traceidratio", "").as_deref(),
        Ok("TraceIdRatioBased(1.0)")
    );
    for ratio in ["1.1", "-0.1", "half", "NaN"] {
        let wrong = Err(vec![unusable(RATIO, Takes::Ratio)]);
        assert_eq!(sampler("traceidratio", ratio), wrong, "{ratio}");
    }
}
