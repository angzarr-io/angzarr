//! Why the program does not run: each a code and args, told to a person by its
//! en-US message ([`told`]).

use std::fmt;
use std::path::Path;

use angzarr_embedded::{PublishFailure, PublishFault};
use angzarr_store_postgres::sqlx::postgres::PgConnectOptions;
use coded_diagnostic::{Arg, Diagnostic, Report, code};

use crate::secret::tellable;

/// What a variable asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asked {
    Place,
    /// Where the coordinator serves an ingester's program.
    Socket,
    Postgres,
    PostgresParameter,
    /// An address that asks for no encryption.
    PostgresPlain,
    Broker,
    Pattern,
    Address,
    Listener,
    Time,
    /// A date and a time.
    Instant,
    Count,
    /// A number that may be 0.
    CountOrNone,
    /// A schema of the database's.
    Schema,
    /// The same, and none beside it in the address.
    OneSchema,
    LogLevel,
    Name,
}

/// A variable that is not set and has to be, or is set to what cannot be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wrong {
    variable: String,
    value: String,
    asked: Asked,
}

impl Wrong {
    /// `variable`, set to `value`, if it is, where `asked` is what it takes. An address
    /// is not kept, as it may hold a password.
    pub fn new(variable: &str, value: Option<&str>, asked: Asked) -> Wrong {
        Wrong {
            variable: variable.to_string(),
            value: tellable(value.unwrap_or_default()).to_string(),
            asked,
        }
    }
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Wrong {
    fn code(&self) -> &str {
        match self.asked {
            Asked::Place => code!("setting-place"),
            Asked::Socket => code!("setting-socket"),
            Asked::Postgres => code!("setting-postgres"),
            Asked::PostgresParameter => code!("setting-postgres-parameter"),
            Asked::PostgresPlain => code!("setting-postgres-plain"),
            Asked::Broker => code!("setting-broker"),
            Asked::Pattern => code!("setting-pattern"),
            Asked::Address => code!("setting-address"),
            Asked::Listener => code!("setting-listener"),
            Asked::Time => code!("setting-time"),
            Asked::Instant => code!("setting-instant"),
            Asked::Count => code!("setting-count"),
            Asked::CountOrNone => code!("setting-count-or-none"),
            Asked::Schema => code!("setting-schema"),
            Asked::OneSchema => code!("setting-one-schema"),
            Asked::LogLevel => code!("setting-log-level"),
            Asked::Name => code!("setting-name"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let variable = ("variable", Arg::from(self.variable.as_str()));
        match self.asked {
            // Its value may hold a password.
            Asked::Postgres | Asked::PostgresParameter | Asked::PostgresPlain | Asked::Broker => {
                vec![variable]
            }
            Asked::Pattern => vec![
                variable,
                ("value", self.value.as_str().into()),
                ("placeholder", crate::addresses::AGGREGATE.into()),
                ("example", crate::addresses::pattern().into()),
            ],
            _ => vec![variable, ("value", self.value.as_str().into())],
        }
    }
}

/// Why the program does not run, or its broker takes nothing, but for its settings
/// ([`Wrong`]) and for what a library says of itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppError {
    /// The program was asked for what it cannot do.
    Usage { argument: String },
    /// An operator's call on the port of the calls.
    OperatorsCall { call: &'static str },
    /// The database lacks migrations that this build has.
    MigrationsPending { pending: u64, program: String },
    /// No connection to the broker has been made since the start.
    BusNotConnected,
    /// What the broker's client is told, or a call of the system's, was refused.
    Refused { what: What, ext_err_txt: String },
    /// A start time for a projector, which shows the whole history.
    ProjectorHandlesAll { component: String },
    /// A start time for an aggregate, which handles no events of others.
    AggregateHandlesNone { component: String },
    /// A start time for an ingester, which handles no events.
    IngesterHandlesNone { component: String },
    /// A number of streams at once for an aggregate or an ingester, which handle no events.
    NoHandler { component: String },
    /// A number of crashes for an aggregate, which handles no events.
    NothingGivenUp { component: String },
    /// A program whose components are inside has none.
    NothingInside,
    /// `migrate` was told to stop before it was done.
    MigrationStopped { program: String },
    /// The database lets `login` not make the tables, or has no schema for them.
    MigrationDenied {
        login: String,
        database: String,
        ext_err_txt: String,
    },
    /// The program that is to drain cannot be told.
    NotTold { process: i32, ext_err_txt: String },
}

/// The name that whoever started this program knows it by.
fn invoked() -> String {
    let program = std::env::args_os().next().unwrap_or_default();
    let name = Path::new(&program).file_name().unwrap_or(&program);
    tellable(&name.to_string_lossy()).to_string()
}

/// What refused the program.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum What {
    Bus,
    System,
}

impl AppError {
    /// The program asked for `argument`, which it does not know.
    pub fn usage(argument: &str) -> AppError {
        AppError::Usage {
            argument: tellable(argument).to_string(),
        }
    }

    /// The database lacks `pending` migrations, which this program brings when asked.
    pub fn migrations_pending(pending: u64) -> AppError {
        let program = invoked();
        AppError::MigrationsPending { pending, program }
    }

    /// `migrate` was told to stop before it was done.
    pub fn migration_stopped() -> AppError {
        let program = invoked();
        AppError::MigrationStopped { program }
    }

    /// The database at `at` lets its login not make the tables, as `said`.
    pub fn migration_denied(at: &PgConnectOptions, said: String) -> AppError {
        let login = at.get_username();
        AppError::MigrationDenied {
            login: login.to_string(),
            // As Postgres has it.
            database: at.get_database().unwrap_or(login).to_string(),
            ext_err_txt: said,
        }
    }

    fn refused(what: What, error: &dyn std::error::Error) -> AppError {
        AppError::Refused {
            what,
            ext_err_txt: error.to_string(),
        }
    }

    pub fn bus(error: &dyn std::error::Error) -> AppError {
        AppError::refused(What::Bus, error)
    }

    pub fn system(error: &dyn std::error::Error) -> AppError {
        AppError::refused(What::System, error)
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for AppError {}

impl PublishFailure for AppError {
    fn fault(&self) -> PublishFault {
        match self {
            AppError::BusNotConnected => PublishFault::Away,
            _ => PublishFault::Refused,
        }
    }
}

impl Diagnostic for AppError {
    fn code(&self) -> &str {
        match self {
            AppError::Usage { .. } => code!("usage"),
            AppError::OperatorsCall { .. } => code!("operators-call"),
            AppError::MigrationsPending { .. } => code!("migrations-pending"),
            AppError::BusNotConnected => code!("bus-not-connected"),
            AppError::Refused { what, .. } => match what {
                What::Bus => code!("bus-refused"),
                What::System => code!("system-refused"),
            },
            AppError::ProjectorHandlesAll { .. } => code!("handle-from-projector"),
            AppError::AggregateHandlesNone { .. } => code!("handle-from-aggregate"),
            AppError::IngesterHandlesNone { .. } => code!("handle-from-ingester"),
            AppError::NoHandler { .. } => code!("streams-at-once-no-handler"),
            AppError::NothingGivenUp { .. } => code!("dead-letter-after-crashes-aggregate"),
            AppError::NothingInside => code!("nothing-inside"),
            AppError::MigrationStopped { .. } => code!("migration-stopped"),
            AppError::MigrationDenied { .. } => code!("migration-denied"),
            AppError::NotTold { .. } => code!("not-told"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            AppError::Usage { argument } => vec![("argument", argument.as_str().into())],
            AppError::OperatorsCall { call } => vec![("call", (*call).into())],
            AppError::MigrationsPending { pending, program } => vec![
                ("pending", (*pending).into()),
                ("program", program.as_str().into()),
            ],
            AppError::MigrationStopped { program } => vec![("program", program.as_str().into())],
            AppError::ProjectorHandlesAll { component }
            | AppError::AggregateHandlesNone { component }
            | AppError::IngesterHandlesNone { component }
            | AppError::NoHandler { component }
            | AppError::NothingGivenUp { component } => {
                vec![("component", component.as_str().into())]
            }
            AppError::BusNotConnected | AppError::NothingInside => Vec::new(),
            AppError::Refused { ext_err_txt, .. } => {
                vec![("ext_err_txt", ext_err_txt.as_str().into())]
            }
            AppError::MigrationDenied {
                login,
                database,
                ext_err_txt,
            } => vec![
                ("login", login.as_str().into()),
                ("database", database.as_str().into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
            AppError::NotTold {
                process,
                ext_err_txt,
            } => vec![
                ("process", i64::from(*process).into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
        }
    }
}

/// `why` in words.
pub struct Told<'a>(pub &'a Report);

impl fmt::Display for Told<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        ToldWith(self.0, "").fmt(f)
    }
}

/// `why` in words, those of a catalog beside this program's own among them.
pub struct ToldWith<'a>(pub &'a Report, pub &'a str);

impl fmt::Display for ToldWith<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let messages = [
            EN_US,
            angzarr_embedded::EN_US,
            angzarr_embedded::angzarr_ports::EN_US,
            angzarr_embedded_host::EN_US,
            angzarr_component_serve::EN_US,
            angzarr_coordinator_grpc::EN_US,
            angzarr_store_postgres::EN_US,
            angzarr_store_postgres::angzarr_store_sql::EN_US,
            angzarr_bus_nats::EN_US,
            angzarr_bus_rabbitmq::EN_US,
            angzarr_proto::REASONS_EN_US,
        ];
        let messages = messages.map(|(_, messages)| messages).join("\n");
        let messages = format!("{messages}\n{}", self.1);
        coded_diagnostic::catalog::render(&messages, self.0, f)
    }
}

/// This crate's en-US Fluent catalog, its name first: the text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name.
const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
