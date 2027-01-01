use std::sync::mpsc;
use std::time::Duration;

use super::*;

fn told(name: &str, held: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(name.to_string(), held.to_string())])
}

/// Why: a name whose server is silent is looked up for ten seconds and more, on a thread that
/// nobody can stop. The program has ended by then: its own runtime does not wait for that.
#[test]
fn a_look_up_that_hangs_holds_up_no_end() {
    let (ends, hangs) = mpsc::channel::<()>();
    let (tells, ended) = mpsc::channel();
    std::thread::spawn(move || {
        let program = Runtime::new().expect("a runtime");
        program.block_on(async move {
            let told = told("OTEL_EXPORTER_OTLP_ENDPOINT", "http://a");
            runtime(&told).spawn_blocking(move || hangs.recv());
        });
        drop(program);
        let _ = tells.send(());
    });
    let ended = ended.recv_timeout(Duration::from_secs(20));
    drop(ends);
    ended.expect("it ends while the name is looked up");
}

/// Why (ruling 736): who told no address, or turned it off, has no thread more for it.
#[tokio::test]
async fn what_sends_nothing_has_no_runtime_more() {
    let is_own = |name, held| runtime(&told(name, held)).id() != Handle::current().id();
    assert!(is_own("OTEL_EXPORTER_OTLP_ENDPOINT", "http://a"));
    assert!(is_own("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://a"));
    assert!(!is_own("OTEL_EXPORTER_OTLP_ENDPOINT", ""));
    assert!(!is_own("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"));
    let mut off = told("OTEL_EXPORTER_OTLP_ENDPOINT", "http://a");
    off.extend(told("OTEL_SDK_DISABLED", "True"));
    assert_eq!(runtime(&off).id(), Handle::current().id(), "turned off");
}
