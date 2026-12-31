//! The host's errors: why a remote component could not be started. Each is a
//! code and its args (`coded_diagnostic::Diagnostic`), and its
//! `Display` is those, never English. A failure once an aggregate is running is not
//! one of these: it is the router's [`CodedError`], from
//! [`RemoteCommandHandler`]'s dispatch.
//!
//! [`CodedError`]: angzarr_router::error::CodedError
//! [`RemoteCommandHandler`]: crate::RemoteCommandHandler

use std::convert::Infallible;
use std::fmt;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::StreamCatchUp;
use angzarr_embedded::{CatchUpError, Failure};
use angzarr_proto::v1::{reason_args as core_args, AngzarrReason};
use coded_diagnostic::{code, Arg, Diagnostic, Report};
// A child's failures are the local-process transport's keys (decision
// 14.64).
use angzarr_proto_transport_embedded::v1::{reason_args, EmbeddedReason};

/// A key of the local-process transport (`EMBEDDED_REASON_*`), as the
/// kernel's `SpecKey` answers it: its full name, and how its
/// `(io.angzarr.v1.reason)` option says it surfaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Embedded(pub EmbeddedReason);

impl angzarr_embedded::SpecKey for Embedded {
    fn key(self) -> &'static str {
        self.0.as_str_name()
    }
    fn surface(self) -> Option<angzarr_proto::ReasonSurface> {
        self.0.surface()
    }
}

/// Why the host could not start: a config it refuses, or a remote
/// component that did not come up. Every variant about one component names
/// it as `aggregate` or `component`: its `component` entry name. What the
/// host or its config declares wrong is a misconfiguration, refused under
/// its spec key and args (decision 14.157): core's
/// (`ANGZARR_REASON_*`) or the local-process transport's
/// (`EMBEDDED_REASON_*`); the machine around it (a program that cannot
/// start, a `Describe` that failed, a config file that cannot be read, a
/// store that cannot be opened, a runtime gone) keeps this crate's code. A
/// `component_kind` is a `ComponentKind`'s name
/// (`COMPONENT_KIND_AGGREGATE`).
#[derive(Clone, PartialEq, Eq)]
pub enum HostError {
    /// Two `component` entries with one name:
    /// `ANGZARR_REASON_DUPLICATE_COMPONENT`, naming it as the one registered
    /// and the one refused.
    DuplicateAggregate { aggregate: String },
    /// A remote component whose language has no default launch command, and
    /// whose config gives none: `EMBEDDED_REASON_NO_LAUNCH`.
    NoLaunch { aggregate: String, language: String },
    /// A `launch` with no program in it: `EMBEDDED_REASON_LAUNCH_EMPTY`.
    EmptyLaunch { aggregate: String },
    /// A `component` entry whose `language` is not one of the languages
    /// loaded (`config::Languages`): `loaded` the loaded languages' names,
    /// in order, comma-separated. `EMBEDDED_REASON_LANGUAGE_NOT_LOADED`.
    UnknownLanguage {
        component: String,
        language: String,
        loaded: String,
    },
    /// The launch command's program could not be started. `kind` is the I/O
    /// error's `std::io::ErrorKind`, by name, and `ext_err_txt` its text,
    /// the system's, verbatim (`exec format error` beside `kind` `Other`).
    Spawn {
        aggregate: String,
        program: String,
        kind: String,
        ext_err_txt: String,
    },
    /// `ComponentService.Describe` failed; `grpc_code` is the status's wire
    /// code, and `cause` the child's status as the host reads any status of
    /// a child's (its `ErrorInfo`'s reason and metadata, else
    /// `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with the status's code and
    /// text).
    Describe {
        aggregate: String,
        grpc_code: i32,
        cause: Report,
    },
    /// `ComponentService.Describe` never reached the child: the call failed
    /// on the way (its connection refused or reset, the child gone
    /// mid-call), `ext_err_txt` the transport's text, verbatim.
    DescribeUnreached {
        aggregate: String,
        ext_err_txt: String,
    },
    /// A child that did not report its server's health (service `""`)
    /// SERVING on the socket path the host chose within the start limit
    /// (`timeout_ms`), or exited first (docs/design/child-protocol.md §2;
    /// decision 14.80): the spec's `EMBEDDED_REASON_CHILD_NOT_SERVING`.
    /// `status` is the last health status it answered, by its name
    /// (`NOT_SERVING`), or `none` for a child that answered none. `exited` is
    /// how it ended ([`HostError::ExitedEarly`]), its related diagnostic, for
    /// a child that exited first: the spec's key says neither.
    NotServing {
        component: String,
        status: String,
        timeout_ms: u64,
        exited: Option<Report>,
    },
    /// A child exited before it reported SERVING: `status` is its exit code,
    /// or, for one that a signal ended, the system's words for that.
    ExitedEarly { component: String, status: String },
    /// A probe was stopped by its caller before `step` ended.
    ProbeStopped {
        component: String,
        step: &'static str,
    },
    /// The child described itself as another kind than its `kind` says:
    /// `described` is its descriptor's `ComponentKind`, by name.
    /// `ANGZARR_REASON_DESCRIPTOR_NO_KIND`, naming the component.
    KindMismatch {
        aggregate: String,
        configured: String,
        described: String,
    },
    /// A `kind = "upcaster"` component that names no aggregate to upcast
    /// (`upcasts`): `ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE`, its
    /// `component_kind` `COMPONENT_KIND_UPCASTER`.
    UpcasterNoAggregate { aggregate: String },
    /// A component given an `expose` other than `"none"` that is not an
    /// aggregate: `kind` is its `component_kind`. Only an aggregate is
    /// served through the host's listener.
    /// `ANGZARR_REASON_EXPOSED_NOT_AGGREGATE`.
    NotExposable { aggregate: String, kind: String },
    /// The child's descriptor fails the coordinator's validation
    /// (decision 14.42, C-0687; `angzarr_embedded::validate_descriptor`), or is
    /// of another component than its entry names: answered as `cause`, its key
    /// and args.
    Descriptor {
        aggregate: String,
        cause: angzarr_embedded::Misconfigured,
    },
    /// A policy, a projector or a reactor that is back follows or sends otherwise
    /// than it was registered to, or a reactor says otherwise whether it is
    /// idempotent: an ordinary release, which the host takes only when it starts,
    /// since the kernel runs it by that for good. It is given no work until
    /// then. `kind` is its `ComponentKind` name.
    Rerouted { component: String, kind: String },
    /// A restarted child described another component than its first
    /// child did: another name or kind. It is not published; the host
    /// takes such a change only when it starts (decision 14.157). The kinds
    /// are `ComponentKind` names: the one `registered` (the first child's)
    /// and the one `described`. Another kind is
    /// `ANGZARR_REASON_DESCRIPTOR_NO_KIND`; another component of its kind
    /// `ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`.
    DescriptorChanged {
        aggregate: String,
        registered: String,
        described: String,
    },
    /// A probed child exited on its stdin's end with a status other than
    /// 0 ([`crate::probe`]): the spec's `EMBEDDED_REASON_CHILD_EXIT_STATUS`.
    ExitStatus { component: String, exit_code: i32 },
    /// A probed child did not exit by itself on its stdin's end within the
    /// shutdown grace ([`crate::probe`]): the spec's
    /// `EMBEDDED_REASON_CHILD_NOT_EXITED`. `ended` is how it ended
    /// ([`ChildExit::ended`](crate::ChildExit::ended)).
    NotExited { component: String, ended: String },
    /// The probe was given an input a child of `kind` does not handle (a
    /// command for a policy, an event for an aggregate): the spec's
    /// `EMBEDDED_REASON_PROBE_INPUT`.
    ProbeInput { component: String, kind: String },
    /// A probed aggregate answered the probe's command with its typed
    /// refusal (`type_url`, the refusal's type) where the probe's handle
    /// step needs the input handled ([`crate::probe::Step::Handle`]): a
    /// child that refuses every command does not pass.
    ProbeRefused { component: String, type_url: String },
    /// The configured `socket_dir` is too long for a Unix socket path to
    /// hold the host's socket names in it: at most `max_bytes` bytes.
    /// `EMBEDDED_REASON_SOCKET_DIR_TOO_LONG`.
    SocketDirTooLong { dir: String, max_bytes: u64 },
    /// The config file could not be read. `kind` is the I/O error's
    /// `std::io::ErrorKind`, by name, and `ext_err_txt` its text, the
    /// system's, verbatim.
    ConfigUnreadable {
        path: String,
        kind: String,
        ext_err_txt: String,
    },
    /// The config file does not load: YAML the reader does not take, a
    /// `schema_version` newer than this build reads or older than the
    /// oldest it reads (none is version 0), an unknown key, a missing one,
    /// a value outside its closed set or of the wrong type. `cause` is the
    /// reader's error, angzarr-yaml's `LoadError`, naming for a decode the
    /// key path where it goes wrong (`component[1].kind`).
    /// `ANGZARR_REASON_CONFIG_INVALID`.
    ConfigInvalid { path: String, cause: Report },
    /// Any other of these, where environment variables gave settings that it may be about:
    /// `variables` are their names, joined by a comma, and `cause` is that error, with a
    /// variable's name for what it held ([`crate::config::Origins::told`]).
    ByVariable { variables: String, cause: Report },
    /// An in-process component its `component` entry lists (`kind` its
    /// `component_kind`) that the application's `register` did not
    /// register: no aggregate, policy, projector or reactor of that name.
    /// `ANGZARR_REASON_CONFIGURED_NOT_REGISTERED`.
    NotRegistered { aggregate: String, kind: String },
    /// An in-process upcaster, `component`, whose `upcasts` names
    /// `aggregate`, which no aggregate here is:
    /// `ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE`.
    UpcastsUnregistered {
        component: String,
        aggregate: String,
    },
    /// A component the application's `register` registered in process
    /// (`kind` its `component_kind`) that no `component` entry lists as an
    /// in-process component of that kind: every component is listed.
    /// `ANGZARR_REASON_REGISTERED_NOT_CONFIGURED`.
    NotListed { aggregate: String, kind: String },
    /// The registry refused an aggregate: answered as `cause`, the kernel's
    /// `Misconfigured`, its key and args.
    Register { cause: Report },
    /// The store named `store`, its file, could not be opened (the kernel's store
    /// error).
    Store { store: String, cause: Report },
    /// The port that the config's `setting` names (`listen`, `management_listen`) could not
    /// be opened at `address`: `ext_err_txt` the system's text, verbatim.
    Port {
        setting: &'static str,
        address: String,
        ext_err_txt: String,
    },
    /// The host was given no spawner and was not awaited on a tokio
    /// runtime: it has no executor of its own to hand its supervisors to.
    /// `ANGZARR_REASON_NO_EXECUTOR`.
    NoRuntime,
    /// The host's executor dropped a task of its start (a supervisor, the
    /// read of its config) before it ended: its runtime shut down while
    /// the host was starting.
    RuntimeGone,
}

/// `kind`'s `ComponentKind` name, a `component_kind` arg's value: a
/// `component` entry's `aggregate` is `COMPONENT_KIND_AGGREGATE`.
pub(crate) fn component_kind(kind: crate::config::ComponentKindConfig) -> &'static str {
    use crate::config::ComponentKindConfig as Config;
    use angzarr_proto::v1::ComponentKind;
    match kind {
        Config::Aggregate => ComponentKind::Aggregate,
        Config::Policy => ComponentKind::Policy,
        Config::Projector => ComponentKind::Projector,
        Config::Reactor => ComponentKind::Reactor,
        Config::Upcaster => ComponentKind::Upcaster,
    }
    .as_str_name()
}

/// A `main` that returns the error prints it with `Debug`, where a person reads it: its
/// English, from the catalog that has its code; one that none has, its code and args.
impl fmt::Debug for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        english(self, f)
    }
}

/// `error` in English, from the catalog that has its code; one that none has, its code
/// and args. Then whatever it has beside it that its own sentence does not tell: of a
/// config that does not load, where and why.
fn english(error: &dyn Diagnostic, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let line = format!("{} =", error.code());
    let catalogs = [
        crate::EN_US.1,
        crate::angzarr_embedded_host_config::angzarr_yaml::EN_US.1,
        angzarr_embedded::EN_US.1,
        angzarr_embedded::angzarr_ports::EN_US.1,
        angzarr_proto::REASONS_EN_US.1,
        angzarr_proto_transport_embedded::REASONS_EN_US.1,
        angzarr_proto_transport_distributed::REASONS_EN_US.1,
    ];
    let has = |ftl: &&str| ftl.lines().any(|it| it.starts_with(&line));
    let ftl = catalogs.into_iter().find(has).unwrap_or_default();
    coded_diagnostic::catalog::render(ftl, &causes_in_english(error), f)?;
    error.related().into_iter().try_for_each(|beside| {
        f.write_str(": ")?;
        english(beside, f)
    })
}

/// An error, displayed in [`english`].
struct English<'a>(&'a dyn Diagnostic);

impl fmt::Display for English<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        english(self.0, f)
    }
}

/// `error`, each cause among its args the sentence that it is in English.
fn causes_in_english(error: &dyn Diagnostic) -> Report {
    let args = error.args().into_iter();
    args.fold(
        Report::new(error.code().to_string()),
        |report, (name, arg)| {
            let arg = match arg {
                Arg::Nested(cause) => Arg::from(English(&*cause).to_string()),
                arg => arg,
            };
            report.arg(name.to_string(), arg)
        },
    )
}

/// What an application's `main` returns: any error, as `?` hands it on, angzarr's or the
/// application's own. A `main` prints it with `Debug`, which is a sentence here: the
/// English of an error of angzarr's, whichever call of the application it came from, and
/// what any other says of itself.
pub struct AppError(Box<dyn std::error::Error>);

impl<E: Into<Box<dyn std::error::Error>>> From<E> for AppError {
    fn from(error: E) -> AppError {
        AppError(error.into())
    }
}

/// `error`, if it is an `E` of angzarr's.
fn coded<'a, E: Diagnostic + std::error::Error + 'static>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a dyn Diagnostic> {
    error
        .downcast_ref::<E>()
        .map(|error| error as &dyn Diagnostic)
}

/// Why a command, or a fact, that the application was handed failed.
fn failed<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a dyn Diagnostic> {
    match error.downcast_ref::<Failure<Infallible>>()? {
        Failure::Rejected(never) => match *never {},
        Failure::Kernel(error) => Some(error),
    }
}

impl fmt::Debug for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use angzarr_embedded::{
            markup::RootError, KernelError, Misconfigured, PayloadError, StoreError,
        };
        let known = [
            coded::<HostError>,
            coded::<NotCaughtUp>,
            coded::<KernelError>,
            failed,
            coded::<StoreError>,
            coded::<CatchUpError>,
            coded::<Misconfigured>,
            coded::<PayloadError>,
            coded::<RootError>,
        ];
        let error = &*self.0;
        if let Some(coded) = error.downcast_ref::<angzarr_proto::CodedError>() {
            return english(&KernelError::Router(coded.clone()), f);
        }
        match known.into_iter().find_map(|coded| coded(error)) {
            Some(error) => english(error, f),
            None => fmt::Display::fmt(error, f),
        }
    }
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for HostError {
    fn code(&self) -> &str {
        use AngzarrReason as K;
        use EmbeddedReason as E;
        let key = match self {
            HostError::Descriptor { cause, .. } => return cause.code(),
            HostError::Register { cause } => return cause.code(),
            HostError::Spawn { .. } => return code!("spawn"),
            HostError::ExitedEarly { .. } => return code!("exited-early"),
            HostError::ProbeStopped { .. } => return code!("probe-stopped"),
            HostError::ProbeRefused { .. } => return code!("probe-refused"),
            HostError::Describe { .. } => return code!("describe"),
            HostError::DescribeUnreached { .. } => return code!("describe-unreached"),
            HostError::ConfigUnreadable { .. } => return code!("config-unreadable"),
            HostError::Store { .. } => return code!("store"),
            HostError::Port { .. } => return code!("port"),
            HostError::ByVariable { .. } => return code!("by-variable"),
            HostError::RuntimeGone => return code!("runtime-gone"),
            HostError::Rerouted { .. } => return code!("rerouted"),
            HostError::NoLaunch { .. } => return E::NoLaunch.as_str_name(),
            HostError::EmptyLaunch { .. } => return E::LaunchEmpty.as_str_name(),
            HostError::UnknownLanguage { .. } => return E::LanguageNotLoaded.as_str_name(),
            HostError::NotServing { .. } => return E::ChildNotServing.as_str_name(),
            HostError::ExitStatus { .. } => return E::ChildExitStatus.as_str_name(),
            HostError::NotExited { .. } => return E::ChildNotExited.as_str_name(),
            HostError::ProbeInput { .. } => return E::ProbeInput.as_str_name(),
            HostError::SocketDirTooLong { .. } => return E::SocketDirTooLong.as_str_name(),
            HostError::DuplicateAggregate { .. } => K::DuplicateComponent,
            HostError::KindMismatch { .. } => K::DescriptorNoKind,
            HostError::DescriptorChanged {
                registered,
                described,
                ..
            } => match registered == described {
                true => K::DescriptorNotItsComponent,
                false => K::DescriptorNoKind,
            },
            HostError::UpcasterNoAggregate { .. } => K::DescriptorNoAggregate,
            HostError::NotExposable { .. } => K::ExposedNotAggregate,
            HostError::ConfigInvalid { .. } => K::ConfigInvalid,
            HostError::NotRegistered { .. } => K::ConfiguredNotRegistered,
            HostError::UpcastsUnregistered { .. } => K::UpcasterUnknownAggregate,
            HostError::NotListed { .. } => K::RegisteredNotConfigured,
            HostError::NoRuntime => K::NoExecutor,
        };
        key.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let component = |c: &str| (core_args::COMPONENT, Arg::from(c));
        let kinded =
            |c: &str, kind: &str| vec![component(c), (core_args::COMPONENT_KIND, Arg::from(kind))];
        match self {
            HostError::Descriptor { cause, .. } => cause.args(),
            HostError::Register { cause } => cause.args(),
            HostError::DuplicateAggregate { aggregate: d } => vec![
                (core_args::REGISTERED, d.as_str().into()),
                (core_args::REFUSED, d.as_str().into()),
            ],
            HostError::EmptyLaunch { aggregate: d }
            | HostError::KindMismatch { aggregate: d, .. }
            | HostError::UpcastsUnregistered { aggregate: d, .. } => {
                vec![component(d)]
            }
            HostError::DescriptorChanged {
                aggregate: d,
                registered,
                described,
            } => match registered == described {
                true => kinded(d, registered),
                false => vec![component(d)],
            },
            HostError::UpcasterNoAggregate { aggregate: d } => {
                let upcaster = angzarr_proto::v1::ComponentKind::Upcaster;
                kinded(d, upcaster.as_str_name())
            }
            HostError::Rerouted { component: d, kind }
            | HostError::NotExposable { aggregate: d, kind }
            | HostError::NotRegistered { aggregate: d, kind }
            | HostError::NotListed { aggregate: d, kind } => kinded(d, kind),
            HostError::NoLaunch {
                aggregate: d,
                language,
            } => vec![
                component(d),
                (reason_args::LANGUAGE, language.as_str().into()),
            ],
            HostError::UnknownLanguage {
                component: c,
                language,
                loaded,
            } => vec![
                component(c),
                (reason_args::LANGUAGE, language.as_str().into()),
                (reason_args::LOADED, loaded.as_str().into()),
            ],
            HostError::SocketDirTooLong { dir, max_bytes } => vec![
                (reason_args::SOCKET_DIR, dir.as_str().into()),
                (reason_args::MAX_BYTES, (*max_bytes).into()),
            ],
            HostError::ExitStatus {
                component: c,
                exit_code,
            } => vec![component(c), (reason_args::EXIT_CODE, (*exit_code).into())],
            HostError::NotExited {
                component: c,
                ended,
            } => {
                vec![component(c), (reason_args::ENDED, ended.as_str().into())]
            }
            HostError::ProbeInput { component: c, kind } => {
                vec![component(c), (reason_args::KIND, kind.as_str().into())]
            }
            HostError::NotServing {
                component: c,
                status,
                timeout_ms,
                ..
            } => vec![
                component(c),
                (reason_args::STATUS, status.as_str().into()),
                (reason_args::TIMEOUT_MS, (*timeout_ms).into()),
            ],
            HostError::ConfigInvalid { path, cause } => vec![
                (core_args::PATH, path.as_str().into()),
                (core_args::CAUSE, Arg::nested(cause)),
            ],
            HostError::ByVariable { variables, cause } => vec![
                ("variables", variables.as_str().into()),
                ("cause", Arg::nested(cause)),
            ],
            HostError::NoRuntime => Vec::new(),
            HostError::ProbeRefused {
                component: c,
                type_url,
            } => vec![
                component(c),
                (core_args::TYPE_URL, type_url.as_str().into()),
            ],
            HostError::Spawn { .. }
            | HostError::ExitedEarly { .. }
            | HostError::ProbeStopped { .. }
            | HostError::Describe { .. }
            | HostError::DescribeUnreached { .. }
            | HostError::ConfigUnreadable { .. }
            | HostError::Store { .. }
            | HostError::Port { .. }
            | HostError::RuntimeGone => self.environment_args(),
        }
    }

    fn related(&self) -> Vec<&dyn Diagnostic> {
        match self {
            HostError::NotServing {
                exited: Some(exited),
                ..
            } => vec![exited],
            // The spec's message names the path alone.
            HostError::ConfigInvalid { cause, .. } => vec![cause],
            _ => Vec::new(),
        }
    }
}

impl HostError {
    /// The args of a failure of the machine around the host, under this
    /// crate's own code: a spawn, an exit before serving, a probe given up, a
    /// describe, an unreadable config or a
    /// store; a runtime gone has none.
    fn environment_args(&self) -> Vec<(&'static str, Arg)> {
        let text = |value: &String| Arg::from(value.as_str());
        match self {
            HostError::ExitedEarly { component, status } => {
                vec![("component", text(component)), ("status", text(status))]
            }
            HostError::ProbeStopped { component, step } => {
                vec![("component", text(component)), ("step", (*step).into())]
            }
            HostError::Spawn {
                aggregate,
                program,
                kind,
                ext_err_txt,
            } => vec![
                ("aggregate", text(aggregate)),
                ("program", text(program)),
                ("kind", text(kind)),
                (core_args::EXT_ERR_TXT, text(ext_err_txt)),
            ],
            HostError::Describe {
                aggregate,
                grpc_code,
                cause,
            } => vec![
                ("aggregate", text(aggregate)),
                ("grpc_code", (*grpc_code).into()),
                ("cause", Arg::nested(cause)),
            ],
            HostError::DescribeUnreached {
                aggregate,
                ext_err_txt,
            } => vec![
                ("aggregate", text(aggregate)),
                (core_args::EXT_ERR_TXT, text(ext_err_txt)),
            ],
            HostError::ConfigUnreadable {
                path,
                kind,
                ext_err_txt,
            } => vec![
                ("path", text(path)),
                ("kind", text(kind)),
                (core_args::EXT_ERR_TXT, text(ext_err_txt)),
            ],
            HostError::Port {
                setting,
                address,
                ext_err_txt,
            } => vec![
                ("setting", (*setting).into()),
                ("address", text(address)),
                (core_args::EXT_ERR_TXT, text(ext_err_txt)),
            ],
            HostError::Store { store, cause } => {
                vec![
                    ("store", store.as_str().into()),
                    ("cause", Arg::nested(cause)),
                ]
            }
            _ => Vec::new(),
        }
    }
}

impl std::error::Error for HostError {}

/// What a catch-up of every handler left behind ([`App::catch_up_all`](crate::App::catch_up_all)),
/// each of them having had its turn. Each entry names its handler first.
#[derive(Clone, PartialEq)]
pub struct NotCaughtUp {
    /// The streams that came through all the same.
    pub caught_up: Vec<(String, StreamCatchUp)>,
    /// The streams on which the handler failed again, or is suspended.
    pub behind: Vec<(String, StreamCatchUp)>,
    /// The handlers that could not be caught up at all, or not to the end, and why.
    pub failed: Vec<(String, CatchUpError)>,
}

impl fmt::Display for NotCaughtUp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

/// Its English, as a [`HostError`]'s.
impl fmt::Debug for NotCaughtUp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::catalog::render(crate::EN_US.1, self, f)
    }
}

impl std::error::Error for NotCaughtUp {}

impl Diagnostic for NotCaughtUp {
    fn code(&self) -> &str {
        code!("not-caught-up")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let behind = self.behind.iter().map(|(handler, stream)| {
            let outcome = stream.outcome().as_str_name();
            let cover = stream.cover.clone().unwrap_or_default();
            let root = cover.root.unwrap_or_default();
            format!("{handler} on {}/{root} ({outcome})", cover.aggregate)
        });
        let failed = (self.failed.iter()).map(|(handler, why)| format!("{handler} ({why})"));
        let left: Vec<String> = behind.chain(failed).collect();
        vec![("left", left.join(", ").into())]
    }
}

/// One value of every error this module defines, each variant once.
pub(crate) fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    let host = component_samples().into_iter().chain(host_samples());
    let left = NotCaughtUp {
        caught_up: Vec::new(),
        behind: Vec::new(),
        failed: Vec::new(),
    };
    let left = std::iter::once(Box::new(left) as _);
    host.map(|e| Box::new(e) as _).chain(left).collect()
}

/// Each [`HostError`] variant about one component, which it names.
fn component_samples() -> Vec<HostError> {
    let d = || "player".to_string();
    vec![
        HostError::DuplicateAggregate { aggregate: d() },
        HostError::NoLaunch {
            aggregate: d(),
            language: "go".to_string(),
        },
        HostError::EmptyLaunch { aggregate: d() },
        HostError::UnknownLanguage {
            component: d(),
            language: "go".to_string(),
            loaded: "python,rust".to_string(),
        },
        HostError::Spawn {
            aggregate: d(),
            program: "uv".to_string(),
            kind: "NotFound".to_string(),
            ext_err_txt: "No such file or directory (os error 2)".to_string(),
        },
        HostError::Describe {
            aggregate: d(),
            grpc_code: 13,
            cause: Report::new("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR")
                .arg("cause", "INTERNAL")
                .arg(
                    "cause.ext_err_txt",
                    "Exception calling application: KeyError('x')",
                ),
        },
        HostError::DescribeUnreached {
            aggregate: d(),
            ext_err_txt: "transport error".to_string(),
        },
        HostError::NotServing {
            component: d(),
            status: "NOT_SERVING".to_string(),
            timeout_ms: 5000,
            exited: None,
        },
        HostError::KindMismatch {
            aggregate: d(),
            configured: "policy".to_string(),
            described: "AGGREGATE".to_string(),
        },
        HostError::UpcasterNoAggregate { aggregate: d() },
        HostError::NotExposable {
            aggregate: d(),
            kind: "COMPONENT_KIND_POLICY".to_string(),
        },
        HostError::Descriptor {
            aggregate: d(),
            cause: angzarr_embedded::Misconfigured::MissingProgramVersion {
                component: "TableWalletPolicy".to_string(),
            },
        },
        HostError::DescriptorChanged {
            aggregate: d(),
            registered: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "COMPONENT_KIND_AGGREGATE".to_string(),
        },
        HostError::DescriptorChanged {
            aggregate: d(),
            registered: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "COMPONENT_KIND_POLICY".to_string(),
        },
        HostError::Rerouted {
            component: d(),
            kind: "COMPONENT_KIND_POLICY".to_string(),
        },
        HostError::ExitStatus {
            component: d(),
            exit_code: 3,
        },
        HostError::NotExited {
            component: d(),
            ended: "terminated".to_string(),
        },
        HostError::ProbeInput {
            component: d(),
            kind: "policy".to_string(),
        },
        HostError::ProbeRefused {
            component: d(),
            type_url: "type.googleapis.com/examples.blackjack.SeatTaken".to_string(),
        },
        HostError::NotRegistered {
            aggregate: d(),
            kind: "COMPONENT_KIND_POLICY".to_string(),
        },
        HostError::UpcastsUnregistered {
            component: "player-upcaster".to_string(),
            aggregate: d(),
        },
        HostError::NotListed {
            aggregate: d(),
            kind: "COMPONENT_KIND_PROJECTOR".to_string(),
        },
    ]
}

/// Each [`HostError`] variant of a probe's end and of the host as a whole: its
/// config, its socket directory, its registry, its store and its runtime.
fn host_samples() -> Vec<HostError> {
    vec![
        HostError::ExitedEarly {
            component: "player".to_string(),
            status: "3".to_string(),
        },
        HostError::ProbeStopped {
            component: "player".to_string(),
            step: "serving",
        },
        HostError::SocketDirTooLong {
            dir: "/very/deep/directory".to_string(),
            max_bytes: 65,
        },
        HostError::ConfigUnreadable {
            path: "angzarr.yaml".to_string(),
            kind: "NotFound".to_string(),
            ext_err_txt: "No such file or directory (os error 2)".to_string(),
        },
        HostError::ConfigInvalid {
            path: "angzarr.yaml".to_string(),
            cause: Report::of(
                &crate::config::HostConfig::from_yaml("schema_version: 99\n", "angzarr.yaml")
                    .expect_err("a newer config is refused"),
            ),
        },
        HostError::Register {
            cause: Report::of(&angzarr_embedded::Misconfigured::DuplicateComponent {
                component: "player".to_string(),
            }),
        },
        HostError::Port {
            setting: "listen",
            address: "127.0.0.1:50051".to_string(),
            ext_err_txt: "Address already in use (os error 98)".to_string(),
        },
        HostError::Store {
            store: "store".to_string(),
            cause: Report::new(code!("runtime-gone")),
        },
        HostError::ByVariable {
            variables: "ANGZARR_COMPONENT_PLAYER_LAUNCH".to_string(),
            cause: Report::of(&HostError::EmptyLaunch {
                aggregate: "player".to_string(),
            }),
        },
        HostError::NoRuntime,
        HostError::RuntimeGone,
    ]
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
