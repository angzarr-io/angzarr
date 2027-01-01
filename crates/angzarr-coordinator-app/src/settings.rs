//! What the program is told, in environment variables: read once, at its start, by
//! the program alone. Three have to be given; every other has a default. All that is
//! wrong is told at once ([`Settings::told`]).
//!
//! | Variable | What | Unless it is set |
//! |---|---|---|
//! | `ANGZARR_SOCKET` | Where the business process serves: the absolute path of its socket, as the process itself is told, or its host and port | has to be set |
//! | `ANGZARR_UPCASTER_SOCKET` | Where the component's upcaster serves, written as `ANGZARR_SOCKET` is: a second process, which nothing waits for but what is of an old form, and a handler's events until it has once been there | there is no upcaster |
//! | `ANGZARR_COORDINATOR_SOCKET` | Where the coordinator takes in what an ingester's program hands it: the absolute path of a socket of its own, as the program is told, in a directory that both share. No port offers that | nobody can hand anything in; an ingester's has to be set |
//! | `ANGZARR_STORE_URL` | The Postgres database, `postgres://user:password@host:5432/database`: that of the whole application where `ANGZARR_STORE_SCHEMA` is set, else of this component alone. The connection is not encrypted | has to be set |
//! | `ANGZARR_EVENT_BUS_URL` | The broker of the application: `nats://user:password@host:4222`, or without the login, several, each in full, with commas between them and one login for all; or `amqp://user:password@host:5672` for RabbitMQ | has to be set, but for an ingester, whose facts go by gRPC alone: its coordinator lets go of the broker that it is given as soon as it knows what it is beside |
//! | `ANGZARR_COORDINATOR_ADDRESS` | Where the coordinator of any other aggregate answers, `{aggregate}` in place of its name | `http://agg-{aggregate}:50051` |
//! | `ANGZARR_COORDINATOR_ADDRESS_<AGGREGATE>` | The same of one aggregate, its name in capitals with `_` for `-` | as the one above says |
//! | `ANGZARR_LISTEN` | Where ordinary calls are answered | `0.0.0.0:50051` |
//! | `ANGZARR_MANAGEMENT_LISTEN` | Where health and an operator's calls are answered | `0.0.0.0:50052` |
//! | `ANGZARR_DRAINED_LISTEN` | Where a `preStop` hook of the business process waits until the coordinator is drained, by an HTTP GET | `0.0.0.0:50053` |
//! | `ANGZARR_EVENT_BUS_NAME` | The JetStream stream and subjects, or the exchange and the queues, of this application: another name for each application on one broker | `angzarr` |
//! | `ANGZARR_STORE_SCHEMA` | The schema of that database that holds this component's tables, and nothing of another's; `migrate` makes it. The address then says none. Behind a connection pooler it has to be set, for a schema that the address names can become another component's there; the start warns of that | the one that the address leads to |
//! | `ANGZARR_STORE_CONNECTIONS` | The most connections to the database | 10 |
//! | `ANGZARR_LOGIC_WITHIN` | How long a call of the business process may take | `30s` |
//! | `ANGZARR_STOP_WITHIN` | How long a stop waits for what is under way | `20s` |
//! | `ANGZARR_HANDLE_FROM` | From when on a policy or a reactor handles what is recorded: a fixed date and time, as `2027-01-01T00:00:00Z`, the same at every start. A projector and an aggregate take none | the whole history, with a reactor's acts |
//! | `ANGZARR_STREAMS_AT_ONCE` | How many streams a policy, a projector or a reactor works on at once, one event of each: 1 or more. More than 256 do nothing more, for one copy holds no more of a broker's events. An aggregate and an ingester take none | 8 |
//! | `ANGZARR_DEAD_LETTER_AFTER_CRASHES` | After how many crashes of the business process over one event, or one fact of an ingester's, that is given up, as a dead letter: 0 or more, and with 0 never. They are counted in memory, so a new pod counts anew. An aggregate takes none | 16 |
//! | `ANGZARR_LOG` | The least that is logged: `error`, `warn`, `info`, `debug` or `trace` | `info` |
//!
//! **OpenTelemetry is built in, and on by default:** give the address of a collector in
//! `OTEL_EXPORTER_OTLP_ENDPOINT` (`http://collector:4317`), and the measures and the traces
//! are sent there under the component's name, by the standard's own variables, which
//! angzarr-otel lists. Without the address nothing is sent; `OTEL_SDK_DISABLED=true` turns
//! it off. One line at the start says where to.
//!
//! **`ANGZARR_HANDLE_FROM` is for a policy or a reactor that is added to an application
//! with a history.** Without it the new one handles each stream from its first event on: a
//! reactor that mails receipts mails every old one. Set it before it first runs
//! (`AppBuilder::component_handles_from` says what a later date does).
//!
//! A variable that is set to nothing counts as not set. In an address, whatever has a
//! meaning there is written by its code, such as `%2F` for a `/` in a password. No
//! address that may hold a password is told in an error or in the log.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded_host::Place;
use angzarr_proto::time::{SignedDuration, TimeLimit, Timestamp};
use angzarr_store_postgres::sqlx::postgres::PgConnectOptions;
use lapin::uri::AMQPUri;
use tonic::transport::Endpoint;

use crate::addresses::Addresses;
use crate::error::{Asked, Wrong};
use crate::inside::Inside;
use crate::secret::{self, Nats, Secret};

/// The variables, each by its name.
pub mod name {
    pub const SOCKET: &str = "ANGZARR_SOCKET";
    pub const UPCASTER_SOCKET: &str = "ANGZARR_UPCASTER_SOCKET";
    pub const COORDINATOR_SOCKET: &str = "ANGZARR_COORDINATOR_SOCKET";
    pub const STORE_URL: &str = "ANGZARR_STORE_URL";
    pub const EVENT_BUS_URL: &str = "ANGZARR_EVENT_BUS_URL";
    pub const COORDINATOR_ADDRESS: &str = "ANGZARR_COORDINATOR_ADDRESS";
    pub const LISTEN: &str = "ANGZARR_LISTEN";
    pub const MANAGEMENT_LISTEN: &str = "ANGZARR_MANAGEMENT_LISTEN";
    pub const DRAINED_LISTEN: &str = "ANGZARR_DRAINED_LISTEN";
    pub const EVENT_BUS_NAME: &str = "ANGZARR_EVENT_BUS_NAME";
    pub const STORE_SCHEMA: &str = "ANGZARR_STORE_SCHEMA";
    pub const STORE_CONNECTIONS: &str = "ANGZARR_STORE_CONNECTIONS";
    pub const LOGIC_WITHIN: &str = "ANGZARR_LOGIC_WITHIN";
    pub const STOP_WITHIN: &str = "ANGZARR_STOP_WITHIN";
    pub const HANDLE_FROM: &str = "ANGZARR_HANDLE_FROM";
    pub const STREAMS_AT_ONCE: &str = "ANGZARR_STREAMS_AT_ONCE";
    pub const DEAD_LETTER_AFTER_CRASHES: &str = "ANGZARR_DEAD_LETTER_AFTER_CRASHES";
    pub const LOG: &str = "ANGZARR_LOG";
}

/// What the program is told, checked.
#[derive(Debug)]
pub struct Settings {
    pub of: Of,
    /// Where an ingester's program hands its facts in; none, nowhere.
    pub taken_in_at: Option<PathBuf>,
    pub store: Store,
    /// None: none was given, which only an ingester does without.
    pub bus: Option<Bus>,
    pub addresses: Addresses,
    pub listen: SocketAddr,
    pub management: SocketAddr,
    pub drained: SocketAddr,
    pub logic_within: Duration,
    pub stop_within: Duration,
    /// From when on a policy or a reactor handles what is recorded, if not from the
    /// first event on.
    pub handle_from: Option<Timestamp>,
    /// How many streams a policy, a projector or a reactor works on at once, if it is said.
    pub streams_at_once: Option<NonZeroU16>,
    /// After how many crashes over it an event or a fact is a dead letter, if it is said.
    pub dead_letter_after_crashes: Option<u32>,
}

/// What is coordinated.
#[derive(Clone, Debug)]
pub enum Of {
    Process(Process),
    Inside(Arc<dyn Inside>),
}

/// The business process, by where it serves.
#[derive(Clone, Debug)]
pub struct Process {
    pub place: Place,
    /// None: it has no upcaster.
    pub upcaster: Option<Place>,
}

/// The database, the schema in it, if one is named, and how many connections to it.
#[derive(Clone, Debug)]
pub struct Store {
    pub at: Secret<PgConnectOptions>,
    pub schema: Option<String>,
    pub connections: u32,
}

/// The broker, and the application's name on it.
#[derive(Clone, Debug)]
pub struct Bus {
    pub at: Broker,
    pub name: String,
}

/// Which broker it is, by its address's scheme.
#[derive(Clone, Debug)]
pub enum Broker {
    Nats(Secret<Nats>),
    RabbitMq(Secret<AMQPUri>),
}

/// The environment, and what was found wrong in it so far.
struct Reading<'a> {
    told: &'a BTreeMap<String, String>,
    wrong: Vec<Wrong>,
}

impl Reading<'_> {
    /// What `variable` is set to, if to anything.
    fn set(&self, variable: &str) -> Option<&str> {
        let set = self.told.get(variable).map(|value| value.trim());
        set.filter(|value| !value.is_empty())
    }

    /// `variable`, or `default` where it is not set, as `read` has it: none, and
    /// noted that it is to be as `asked`, where `read` has none.
    fn one<T>(
        &mut self,
        (variable, asked): (&'static str, Asked),
        default: Option<&str>,
        read: impl FnOnce(&str) -> Option<T>,
    ) -> Option<T> {
        let set = self.set(variable);
        let found = set.or(default).and_then(read);
        if found.is_none() {
            let wrong = Wrong::new(variable, set, asked);
            self.wrong.push(wrong);
        }
        found
    }

    /// `variable`, which may be left unset, as `read` has it.
    fn if_set<T>(
        &mut self,
        asked: (&'static str, Asked),
        read: impl FnOnce(&str) -> Option<T>,
    ) -> Option<T> {
        self.set(asked.0)?;
        self.one(asked, None, read)
    }
}

impl Settings {
    /// What `told`, the environment, says to a program with the components `inside`,
    /// which asks for no business process and nothing that is said of one; to one with
    /// none, all of it.
    ///
    /// # Errors
    ///
    /// Everything that is missing or cannot be, in the order of the table above.
    pub fn told(
        told: &BTreeMap<String, String>,
        inside: Option<Arc<dyn Inside>>,
    ) -> Result<Settings, Vec<Wrong>> {
        let mut from = Reading {
            told,
            wrong: Vec::new(),
        };
        let is_inside = inside.is_some();
        let (of, taken_in_at) = match inside {
            Some(inside) => (Some(Of::Inside(inside)), None),
            None => (process(&mut from).map(Of::Process), taken_in_at(&mut from)),
        };
        let store = store(&mut from);
        // Whether it is an ingester, its program says later.
        let may_do_without = from.set(name::COORDINATOR_SOCKET).is_some() && !is_inside;
        let has_none = may_do_without && from.set(name::EVENT_BUS_URL).is_none();
        let bus = match has_none {
            true => Some(None),
            false => bus(&mut from).map(Some),
        };
        let (addresses, wrong) = Addresses::told(told);
        from.wrong.extend(wrong);
        let mut listener = |variable, default| {
            let asked = (variable, Asked::Listener);
            from.one(asked, Some(default), |value| value.parse().ok())
        };
        let listen = listener(name::LISTEN, "0.0.0.0:50051");
        let management = listener(name::MANAGEMENT_LISTEN, "0.0.0.0:50052");
        let drained = listener(name::DRAINED_LISTEN, "0.0.0.0:50053");
        let mut time = |variable, default| from.one((variable, Asked::Time), Some(default), time);
        let logic_within = time(name::LOGIC_WITHIN, "30s");
        let stop_within = time(name::STOP_WITHIN, "20s");
        let instant = (name::HANDLE_FROM, Asked::Instant);
        let handle_from = match is_inside {
            true => None,
            false => from.if_set(instant, |value| value.parse().ok()),
        };
        let count = (name::STREAMS_AT_ONCE, Asked::Count);
        let streams_at_once = match is_inside {
            true => None,
            false => from.if_set(count, |value| value.parse().ok()),
        };
        let crashes = (name::DEAD_LETTER_AFTER_CRASHES, Asked::CountOrNone);
        let dead_letter_after_crashes = match is_inside {
            true => None,
            false => from.if_set(crashes, |value| value.parse().ok()),
        };
        // The log is there before the settings are ([`log_level`]).
        from.one((name::LOG, Asked::LogLevel), Some("info"), level);
        let all = (|| {
            Some(Settings {
                of: of?,
                taken_in_at,
                store: store?,
                bus: bus?,
                addresses,
                listen: listen?,
                management: management?,
                drained: drained?,
                logic_within: logic_within?,
                stop_within: stop_within?,
                handle_from,
                streams_at_once,
                dead_letter_after_crashes,
            })
        })();
        match all {
            Some(settings) if from.wrong.is_empty() => Ok(settings),
            _ => Err(from.wrong),
        }
    }
}

/// What `migrate` needs of the environment: the database alone.
///
/// # Errors
///
/// As [`Settings::told`].
pub fn told_store(told: &BTreeMap<String, String>) -> Result<Store, Vec<Wrong>> {
    let mut from = Reading {
        told,
        wrong: Vec::new(),
    };
    let store = store(&mut from);
    store.ok_or(from.wrong)
}

/// What `drain` needs of the environment: where health is answered.
///
/// # Errors
///
/// As [`Settings::told`].
pub fn told_management(told: &BTreeMap<String, String>) -> Result<SocketAddr, Vec<Wrong>> {
    let mut from = Reading {
        told,
        wrong: Vec::new(),
    };
    let asked = (name::MANAGEMENT_LISTEN, Asked::Listener);
    let at = from.one(asked, Some("0.0.0.0:50052"), |value| value.parse().ok());
    at.ok_or(from.wrong)
}

/// The least that is logged: `info` where the environment says nothing that can be
/// read, which [`Settings::told`] tells of.
pub fn log_level(told: &BTreeMap<String, String>) -> tracing::Level {
    let set = told.get(name::LOG).and_then(|value| level(value.trim()));
    set.unwrap_or(tracing::Level::INFO)
}

fn level(value: &str) -> Option<tracing::Level> {
    value.parse().ok()
}

/// Where the business process serves, and its upcaster.
fn process(from: &mut Reading<'_>) -> Option<Process> {
    let own = from.one((name::SOCKET, Asked::Place), None, place);
    let upcaster = upcaster(from);
    Some(Process {
        place: own?,
        upcaster,
    })
}

/// Where an ingester's program hands its facts in, if anywhere.
fn taken_in_at(from: &mut Reading<'_>) -> Option<PathBuf> {
    from.if_set((name::COORDINATOR_SOCKET, Asked::Socket), |value| {
        Some(PathBuf::from(value)).filter(|path| path.is_absolute())
    })
}

/// Where the upcaster serves, if there is one.
fn upcaster(from: &mut Reading<'_>) -> Option<Place> {
    from.set(name::UPCASTER_SOCKET)?;
    from.one((name::UPCASTER_SOCKET, Asked::Place), None, place)
}

fn store(from: &mut Reading<'_>) -> Option<Store> {
    let asked = match from.set(name::STORE_URL) {
        Some(at) if secret::has_unknown_parameter(at) => Asked::PostgresParameter,
        Some(at) if secret::asks_for_encryption(at) => Asked::PostgresPlain,
        _ => Asked::Postgres,
    };
    let at = from.one((name::STORE_URL, asked), None, secret::postgres);
    let is_said = at.as_ref().is_some_and(|at| has_schema(&at.0));
    let asked = match is_said {
        true => Asked::OneSchema,
        false => Asked::Schema,
    };
    let schema = from.if_set((name::STORE_SCHEMA, asked), |value| {
        (!is_said && is_schema(value)).then(|| value.to_string())
    });
    let asked = (name::STORE_CONNECTIONS, Asked::Count);
    let connections = from.one(asked, Some("10"), |value| {
        value.parse().ok().filter(|count| *count > 0)
    });
    Some(Store {
        at: at?,
        schema,
        connections: connections?,
    })
}

/// Whether the address `at` names a schema itself.
pub fn has_schema(at: &PgConnectOptions) -> bool {
    (at.get_options()).is_some_and(|options| options.contains("search_path"))
}

/// Whether `value` is a name of letters, digits, `-` and `_`.
fn is_name(value: &str) -> bool {
    (value.chars()).all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Whether Postgres takes `value` for a schema's name, and whole: it cuts one of more than
/// 63 bytes off, and keeps those that begin with `pg_` for itself.
fn is_schema(value: &str) -> bool {
    is_name(value) && value.len() <= 63 && !value.starts_with("pg_")
}

fn bus(from: &mut Reading<'_>) -> Option<Bus> {
    let at = from.one((name::EVENT_BUS_URL, Asked::Broker), None, |value| {
        let nats = secret::nats(value).map(Broker::Nats);
        nats.or_else(|| secret::rabbitmq(value).map(Broker::RabbitMq))
    });
    let asked = (name::EVENT_BUS_NAME, Asked::Name);
    let name = from.one(asked, Some("angzarr"), |value| {
        is_name(value).then(|| value.to_string())
    });
    Some(Bus {
        at: at?,
        name: name?,
    })
}

/// Where the business process serves: a path, or a host and a port.
fn place(value: &str) -> Option<Place> {
    if Path::new(value).is_absolute() {
        return Some(Place::socket(value));
    }
    let (host, port) = value.rsplit_once(':')?;
    let is_host = !host.is_empty() && !host.contains(['/', '@']) && port.parse::<u16>().is_ok();
    let endpoint = Endpoint::from_shared(format!("http://{value}")).ok();
    endpoint.filter(|_| is_host).map(Place::address)
}

/// A time that is more than none.
fn time(value: &str) -> Option<Duration> {
    let time: SignedDuration = value.parse().ok()?;
    time.is_positive().then(|| TimeLimit::from(time).into())
}

#[cfg(test)]
#[path = "settings.test.rs"]
mod tests;
