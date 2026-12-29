//! Addresses that may hold a password, read here and told to no one.

use std::fmt;
use std::str::FromStr as _;

use angzarr_store_postgres::sqlx::postgres::PgConnectOptions;
use async_nats::ServerAddr;
use lapin::uri::AMQPUri;
use tracing::subscriber::{NoSubscriber, with_default};

/// What holds a password, or may.
#[derive(Clone)]
pub struct Secret<T>(pub T);

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(not told)")
    }
}

/// `text`, which somebody typed, as it may be told: whatever looks like an address, or
/// like a part of one with a password in it, is withheld.
pub fn tellable(text: &str) -> &str {
    if text.contains("://") || text.contains('@') {
        "(not shown, as it may hold a password)"
    } else {
        text
    }
}

/// The parameters of a Postgres address that the driver knows, beside `options[...]`.
/// Of any other it writes the value to the log, and goes on.
const PARAMETERS: [&str; 11] = [
    "sslmode",
    "ssl-mode",
    "statement-cache-capacity",
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "application_name",
    "options",
];

/// Those that it knows too and that name a certificate, for a connection that is encrypted.
const CERTIFICATES: [&str; 7] = [
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
];

/// The parameters of `address`, each with its value as it stands there; no name, for one that
/// is no text.
fn parameters(address: &str) -> impl Iterator<Item = (Option<String>, &str)> {
    let address = address.split('#').next().unwrap_or_default();
    let query = address.split_once('?').map_or("", |(_, query)| query);
    let pairs = query
        .split('&')
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")));
    pairs
        .filter(|(key, _)| !key.is_empty())
        .map(|(key, value)| (decoded(key), value))
}

/// Whether `address` has a parameter that the driver does not know.
pub fn has_unknown_parameter(address: &str) -> bool {
    parameters(address).any(|(key, _)| {
        !key.is_some_and(|key| {
            PARAMETERS.contains(&key.as_str())
                || CERTIFICATES.contains(&key.as_str())
                || (key.starts_with("options[") && key.ends_with(']'))
        })
    })
}

/// Whether `address` asks for an encrypted connection, which this program cannot make: the
/// driver is built without TLS, and says so only when it connects, or not at all.
pub fn asks_for_encryption(address: &str) -> bool {
    let strict = ["require", "verify-ca", "verify-full"];
    parameters(address).any(|(key, value)| {
        let key = key.unwrap_or_default();
        let is_mode = ["sslmode", "ssl-mode"].contains(&key.as_str());
        let mode = decoded(value).unwrap_or_default().to_lowercase();
        CERTIFICATES.contains(&key.as_str()) || (is_mode && strict.contains(&mode.as_str()))
    })
}

/// `address`, a Postgres database's, read. The driver would write a line of the
/// system's password file that it cannot read to the log, so nobody listens to it here.
pub fn postgres(address: &str) -> Option<Secret<PgConnectOptions>> {
    let of_postgres = ["postgres://", "postgresql://"];
    let rest = (of_postgres.iter()).find_map(|scheme| address.strip_prefix(scheme))?;
    if !has_a_host(rest) || has_unknown_parameter(address) || asks_for_encryption(address) {
        return None;
    }
    let read = || PgConnectOptions::from_str(address).ok();
    with_default(NoSubscriber::default(), read).map(Secret)
}

/// NATS, as its address says.
#[derive(Clone)]
pub struct Nats {
    pub servers: Vec<ServerAddr>,
    pub login: Option<Login>,
}

/// What the client shows NATS, the same to every server of a cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Login {
    User { name: String, password: String },
    Token(String),
}

/// `address`, NATS's, one or several with commas between them, read. The login is that
/// of the first with one, and a name without a password is a token, as NATS has it.
pub fn nats(address: &str) -> Option<Secret<Nats>> {
    let mut servers = Vec::new();
    for one in address.split(',') {
        let one = one.trim();
        if !has_a_host(one.strip_prefix("nats://")?) {
            return None;
        }
        servers.push(ServerAddr::from_str(one).ok()?);
    }
    let with_login = servers.iter().find(|server| server.username().is_some());
    let login = match with_login {
        Some(server) => Some(login(server)?),
        None => None,
    };
    Some(Secret(Nats { servers, login }))
}

fn login(server: &ServerAddr) -> Option<Login> {
    let name = decoded(server.username()?)?;
    Some(match server.password() {
        Some(password) => Login::User {
            name,
            password: decoded(password)?,
        },
        None => Login::Token(name),
    })
}

/// `address`, RabbitMQ's, read.
pub fn rabbitmq(address: &str) -> Option<Secret<AMQPUri>> {
    let is_one = has_a_host(address.strip_prefix("amqp://")?);
    AMQPUri::from_str(address)
        .ok()
        .filter(|_| is_one)
        .map(Secret)
}

/// Whether `rest`, an address without its scheme, names a host, and holds no `@` after
/// it: there, a `/`, `?` or `#` of a password was taken for the end of the host, and the
/// password's beginning for a host and a port.
fn has_a_host(rest: &str) -> bool {
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    !rest.is_empty() && !rest[end..].contains('@')
}

/// `text` with each `%` and two digits as the byte that they say; none where that is no
/// text.
fn decoded(text: &str) -> Option<String> {
    let mut parts = text.split('%');
    let mut bytes = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        let digits = part.get(..2)?;
        bytes.push(u8::from_str_radix(digits, 16).ok()?);
        bytes.extend_from_slice(&part.as_bytes()[2..]);
    }
    String::from_utf8(bytes).ok()
}

#[cfg(test)]
#[path = "secret.test.rs"]
mod tests;
