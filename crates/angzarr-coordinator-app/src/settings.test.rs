use coded_diagnostic::Diagnostic as _;

use super::*;

/// The environment of `set`.
fn environment(set: &[(&str, &str)]) -> BTreeMap<String, String> {
    let set = set.iter();
    set.map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// The four that have to be set, but for one with a default.
const NEEDED: [(&str, &str); 3] = [
    (name::SOCKET, "/run/angzarr/component.sock"),
    (name::STORE_URL, "postgres://me:secret@db:5432/order"),
    (name::EVENT_BUS_URL, "nats://bus:4222"),
];

/// [`NEEDED`] with `more`, which stands in its place where it names the same.
fn told(more: &[(&str, &str)]) -> Result<Settings, Vec<Wrong>> {
    let all: Vec<_> = NEEDED.iter().chain(more).copied().collect();
    Settings::told(&environment(&all), None)
}

/// The business process of `settings`.
fn process(settings: &Settings) -> &Process {
    match &settings.of {
        Of::Process(process) => process,
        Of::Inside(inside) => panic!("{inside:?}"),
    }
}

/// The broker of `settings`.
fn bus(settings: &Settings) -> &Bus {
    settings.bus.as_ref().expect("one is given")
}

/// Why: an ingester's facts go by gRPC, so its pod must not wait for a broker that is not
/// there. Only its program says that it is one; whoever gives a socket for its facts has
/// told as much as can be told before.
#[test]
fn a_coordinator_that_may_be_an_ingesters_asks_for_no_broker() {
    let own = [
        NEEDED[0],
        NEEDED[1],
        (name::COORDINATOR_SOCKET, "/run/angzarr/coordinator.sock"),
    ];
    let settings = Settings::told(&environment(&own), None).expect("enough");
    assert!(settings.bus.is_none());
    let at = settings.taken_in_at.expect("a socket");
    assert_eq!(at, Path::new("/run/angzarr/coordinator.sock"));

    let also = own
        .into_iter()
        .chain([(name::EVENT_BUS_URL, "kafka://bus")]);
    let wrong = Settings::told(&environment(&also.collect::<Vec<_>>()), None);
    assert_eq!(
        variables(&wrong.expect_err("no broker")),
        [name::EVENT_BUS_URL]
    );
}

/// Components that nobody registers.
#[derive(Debug)]
struct Nothing;

impl Inside for Nothing {
    fn messages(&self) -> &'static str {
        ""
    }

    fn register<'a>(
        &'a self,
        _: &'a mut angzarr_embedded::Registry,
        _: angzarr_store_postgres::PostgresTables,
    ) -> angzarr_embedded::BoxFuture<'a, Result<crate::Work, coded_diagnostic::Report>> {
        panic!("only the settings are read")
    }
}

/// Why (ruling 624): a program with its components inside has no process to find, so it
/// needs its database and its broker alone, and passes over what is said of a process.
#[test]
fn a_program_with_components_inside_asks_for_no_process() {
    let more = [
        (name::SOCKET, "nowhere"),
        (name::HANDLE_FROM, "yesterday"),
        (name::STREAMS_AT_ONCE, "0"),
        (name::DEAD_LETTER_AFTER_CRASHES, "-1"),
    ];
    let told: Vec<_> = NEEDED[1..].iter().chain(&more).copied().collect();
    let settings = Settings::told(&environment(&told), Some(Arc::new(Nothing)));
    let settings = settings.expect("enough");
    assert!(matches!(settings.of, Of::Inside(_)));
    assert_eq!(settings.handle_from, None);
    assert_eq!(settings.streams_at_once, None);
    assert_eq!(settings.dead_letter_after_crashes, None);
}

/// Why (ruling 624): a deployment names its three places and nothing else.
#[test]
fn what_is_not_set_has_the_common_value() {
    let settings = told(&[]).expect("enough");
    assert_eq!(
        process(&settings).place.to_string(),
        "/run/angzarr/component.sock"
    );
    assert!(process(&settings).upcaster.is_none());
    assert_eq!(settings.listen, "0.0.0.0:50051".parse().unwrap());
    assert_eq!(settings.management, "0.0.0.0:50052".parse().unwrap());
    assert_eq!(settings.drained, "0.0.0.0:50053".parse().unwrap());
    assert_eq!(settings.store.connections, 10);
    assert_eq!(settings.store.schema, None, "as the address says");
    assert!(matches!(bus(&settings).at, Broker::Nats(_)));
    assert_eq!(bus(&settings).name, "angzarr");
    assert_eq!(settings.logic_within, Duration::from_secs(30));
    assert_eq!(settings.stop_within, Duration::from_secs(20));
    assert_eq!(settings.handle_from, None, "the whole history");
    assert_eq!(settings.streams_at_once, None, "the core's own");
    assert_eq!(settings.dead_letter_after_crashes, None, "the core's own");
    assert_eq!(settings.taken_in_at, None);
    assert_eq!(log_level(&environment(&[])), tracing::Level::INFO);
}

/// Why: whatever is chosen for the common case is wrong for someone.
#[test]
fn everything_can_be_set() {
    let settings = told(&[
        (name::SOCKET, "component:50050"),
        (name::UPCASTER_SOCKET, "/run/angzarr/upcaster.sock"),
        (name::EVENT_BUS_URL, "amqp://me:secret@bus"),
        (name::EVENT_BUS_NAME, "shop-2"),
        (name::STORE_CONNECTIONS, "3"),
        (name::STORE_SCHEMA, "agg-order"),
        (name::LISTEN, "[::1]:1"),
        (name::MANAGEMENT_LISTEN, "127.0.0.1:2"),
        (name::DRAINED_LISTEN, "127.0.0.1:3"),
        (name::LOGIC_WITHIN, "2m"),
        (name::STOP_WITHIN, "1m 5s"),
        (name::HANDLE_FROM, "1970-01-01T01:00:05+01:00"),
        (name::STREAMS_AT_ONCE, "300"),
        (name::DEAD_LETTER_AFTER_CRASHES, "0"),
        (name::LOG, "debug"),
    ]);
    let settings = settings.expect("taken");
    assert_eq!(
        process(&settings).place.to_string(),
        "http://component:50050/"
    );
    let upcaster = process(&settings).upcaster.clone().expect("one");
    assert_eq!(upcaster.to_string(), "/run/angzarr/upcaster.sock");
    assert!(matches!(bus(&settings).at, Broker::RabbitMq(_)));
    assert_eq!(bus(&settings).name, "shop-2");
    assert_eq!(settings.store.connections, 3);
    assert_eq!(settings.listen, "[::1]:1".parse().unwrap());
    assert_eq!(settings.management, "127.0.0.1:2".parse().unwrap());
    assert_eq!(settings.drained, "127.0.0.1:3".parse().unwrap());
    assert_eq!(settings.logic_within, Duration::from_secs(120));
    assert_eq!(settings.stop_within, Duration::from_secs(65));
    let from = settings.handle_from.map(|from| from.as_second());
    assert_eq!(from, Some(5));
    let at_once = settings.streams_at_once.map(|streams| streams.get());
    assert_eq!(at_once, Some(300));
    assert_eq!(settings.dead_letter_after_crashes, Some(0), "never");
    assert_eq!(
        log_level(&environment(&[(name::LOG, "debug")])),
        tracing::Level::DEBUG
    );
}

/// The variables that `wrong` is about, in order.
fn variables(wrong: &[Wrong]) -> Vec<String> {
    let variable = |one: &Wrong| match &one.args()[0].1 {
        coded_diagnostic::Arg::Str(variable) => variable.clone(),
        other => panic!("not a name: {other:?}"),
    };
    wrong.iter().map(variable).collect()
}

/// Why: an operator who is told of one mistake at a time restarts his pod once for
/// each.
#[test]
fn all_that_is_missing_or_wrong_is_told_at_once() {
    let missing = Settings::told(&environment(&[(name::SOCKET, " ")]), None);
    let missing = missing.expect_err("three are missing");
    assert_eq!(variables(&missing), NEEDED.map(|(name, _)| name));

    let own = "ANGZARR_COORDINATOR_ADDRESS_STOCK";
    let wrong = told(&[
        (name::SOCKET, "component.sock"),
        (name::COORDINATOR_SOCKET, "coordinator.sock"),
        (name::UPCASTER_SOCKET, "upcaster.sock"),
        (name::STORE_URL, "mysql://db/order"),
        (name::STORE_CONNECTIONS, "0"),
        (name::STORE_SCHEMA, "my \"schema"),
        (name::EVENT_BUS_URL, "kafka://bus"),
        (name::EVENT_BUS_NAME, "my shop"),
        (name::COORDINATOR_ADDRESS, "http://orders:50051"),
        (own, "https://stock:50051"),
        (name::LISTEN, "localhost:50051"),
        (name::MANAGEMENT_LISTEN, "50052"),
        (name::LOGIC_WITHIN, "0s"),
        (name::STOP_WITHIN, "20"),
        (name::HANDLE_FROM, "2027-01-01"),
        (name::STREAMS_AT_ONCE, "0"),
        (name::DEAD_LETTER_AFTER_CRASHES, "-1"),
        (name::LOG, "loud"),
    ]);
    let wanted = [
        name::SOCKET,
        name::UPCASTER_SOCKET,
        name::COORDINATOR_SOCKET,
        name::STORE_URL,
        name::STORE_SCHEMA,
        name::STORE_CONNECTIONS,
        name::EVENT_BUS_URL,
        name::EVENT_BUS_NAME,
        name::COORDINATOR_ADDRESS,
        own,
        name::LISTEN,
        name::MANAGEMENT_LISTEN,
        name::LOGIC_WITHIN,
        name::STOP_WITHIN,
        name::HANDLE_FROM,
        name::STREAMS_AT_ONCE,
        name::DEAD_LETTER_AFTER_CRASHES,
        name::LOG,
    ];
    assert_eq!(variables(&wrong.expect_err("all are")), wanted);
}

/// Why (BUS-FEED-008): each stream at once is a task from the start on, so a number that no
/// program can work on would take the pod down with no word of the setting.
#[test]
fn more_streams_at_once_than_can_be_are_refused_by_name() {
    let wrong = told(&[(name::STREAMS_AT_ONCE, "18446744073709551615")]);
    let wrong = wrong.expect_err("nobody has so many");
    assert_eq!(variables(&wrong), [name::STREAMS_AT_ONCE]);
}

/// Why (848): Postgres cuts a longer name off without a word, so two components would meet
/// in one schema; and one that begins with pg_ it keeps for itself.
#[test]
fn a_schema_is_one_that_postgres_takes_whole() {
    let schema = |named: &str| told(&[(name::STORE_SCHEMA, named)]);
    let longest = "a".repeat(63);
    let settings = schema(&longest).expect("it is taken");
    assert_eq!(settings.store.schema, Some(longest));
    for named in [&"a".repeat(64), "pg_order"] {
        let wrong = schema(named).expect_err("it is not");
        assert_eq!(variables(&wrong), [name::STORE_SCHEMA], "{named}");
    }
}

/// Why (848): of two schemas one would be taken, and an application that finds the other
/// one empty begins anew.
#[test]
fn a_schema_is_named_in_one_place() {
    for query in [
        "options[search_path]=order",
        "options=-csearch_path%3Dorder",
    ] {
        let at = format!("postgres://me@db/shop?{query}");
        assert!(told(&[(name::STORE_URL, &at)]).is_ok(), "{at}");
        let wrong = told(&[(name::STORE_URL, &at), (name::STORE_SCHEMA, "order")]);
        let wrong = wrong.expect_err("both say it");
        assert_eq!(variables(&wrong), [name::STORE_SCHEMA]);
        let said = crate::error::Told(&coded_diagnostic::Report::of(&wrong[0])).to_string();
        assert!(said.contains(name::STORE_URL), "{said}");
    }
}

/// Why: a password that the settings hold must not reach a log by their `Debug`.
#[test]
fn no_password_is_told() {
    let settings = format!("{:?}", told(&[]).expect("enough"));
    assert!(!settings.contains("secret"), "{settings}");
}
