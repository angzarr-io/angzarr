//! Why a command failed, and the catalogs its failures are said from.

use std::fmt;

use angzarr_build::BuildError;
use angzarr_embedded_host::HostError;
use cli_support::{Exit, ExitClass, Failure};
use coded_diagnostic::{Arg, Diagnostic, Report, Severity, code};
use presentation::{Catalog, CatalogError};

/// Where ready applications are, to copy and begin with.
const EXAMPLES: &str = "https://github.com/angzarr-io/angzarr-examples-rust";

/// Why a command failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CliError {
    /// An `--expose` that is not `<name>=loopback` or `<name>=ip`.
    ExposeMalformed { value: String },
    /// No `--lang` says what the project is written in.
    LanguageUnsaid,
    /// A `--lang` that names no language that code is written in.
    LanguageUnknown { value: String },
    /// Two of them say what the project is written in.
    LanguageTwice,
    /// Two of them say what the one component `name` is written in.
    LanguageOfPartTwice { name: String },
    /// An application in Python is to have a component in another language.
    LanguageMixed { name: String },
    /// `scaffold components` is asked for Python, whose components `scaffold app` writes.
    ComponentsNotInPython,
    /// `option` is not one of an application in `language`.
    OptionOfOther { option: String, language: String },
    /// An application in Rust of no proto, or with no include to find its protos.
    ProtosUnsaid,
    /// An application in Rust is given a name, `name`, which only one in Python takes.
    AppNamedInRust { name: String },
    /// An application in Python is given more than one name.
    AppNamedTwice { first: String, second: String },
    /// The application in Python has no proto in `path`, where its protos are looked for.
    AppWithoutProtos { path: String },
    /// A `--lang` for the one component `name`, where all are in the project's.
    LanguageOfPart { name: String },
    /// A `--package` that is not `<package>=<crate>`.
    PackageMalformed { value: String },
    /// The lint found `count` problems in `config`.
    Lints { config: String, count: usize },
    /// A scaffold or the lint failed: said as that error.
    Build(BuildError),
    /// The host config does not read: said as the host's error.
    Host(HostError),
    /// The probe names a component that `config` does not launch.
    ProbeNotListed { component: String, config: String },
    /// The probe gives no input to a component that is handed one: any but an upcaster.
    ProbeNoInput { component: String },
    /// The probe's `--payload` could not be read.
    PayloadUnreadable { path: String, ext_err_txt: String },
    /// A step of the probe failed: the first, `step`.
    ProbeFailed { component: String, step: String },
    /// The async runtime did not start.
    Runtime { ext_err_txt: String },
    /// There is no working directory to place a relative path in.
    WorkingDirectory { ext_err_txt: String },
    /// The directory `path` for passing files took none.
    Scratch { path: String, ext_err_txt: String },
    /// The answer could not be written.
    Unwritten { ext_err_txt: String },
}

/// Its code and args; the English is the catalog's.
impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for CliError {}

impl Diagnostic for CliError {
    fn code(&self) -> &str {
        match self {
            CliError::ExposeMalformed { .. } => code!("expose-malformed"),
            CliError::LanguageUnsaid => code!("language-unsaid"),
            CliError::LanguageUnknown { .. } => code!("language-unknown"),
            CliError::LanguageTwice => code!("language-twice"),
            CliError::LanguageOfPartTwice { .. } => code!("language-of-part-twice"),
            CliError::LanguageMixed { .. } => code!("language-mixed"),
            CliError::ComponentsNotInPython => code!("components-not-in-python"),
            CliError::OptionOfOther { .. } => code!("option-of-other"),
            CliError::ProtosUnsaid => code!("protos-unsaid"),
            CliError::AppNamedInRust { .. } => code!("app-named-in-rust"),
            CliError::AppNamedTwice { .. } => code!("app-named-twice"),
            CliError::AppWithoutProtos { .. } => code!("app-without-protos"),
            CliError::LanguageOfPart { .. } => code!("language-of-part"),
            CliError::PackageMalformed { .. } => code!("package-malformed"),
            CliError::Lints { .. } => code!("lints"),
            CliError::Build(error) => error.code(),
            CliError::Host(error) => error.code(),
            CliError::ProbeNotListed { .. } => code!("probe-not-listed"),
            CliError::ProbeNoInput { .. } => code!("probe-no-input"),
            CliError::PayloadUnreadable { .. } => code!("payload-unreadable"),
            CliError::ProbeFailed { .. } => code!("probe-failed"),
            CliError::Runtime { .. } => code!("runtime"),
            CliError::WorkingDirectory { .. } => code!("working-directory"),
            CliError::Scratch { .. } => code!("scratch"),
            CliError::Unwritten { .. } => code!("unwritten"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            CliError::ExposeMalformed { value }
            | CliError::LanguageUnknown { value }
            | CliError::PackageMalformed { value } => {
                vec![("value", value.as_str().into())]
            }
            CliError::LanguageUnsaid
            | CliError::LanguageTwice
            | CliError::ComponentsNotInPython => Vec::new(),
            CliError::ProtosUnsaid => vec![("examples", EXAMPLES.into())],
            CliError::LanguageOfPart { name }
            | CliError::AppNamedInRust { name }
            | CliError::LanguageOfPartTwice { name }
            | CliError::LanguageMixed { name } => {
                vec![("name", name.as_str().into())]
            }
            CliError::OptionOfOther { option, language } => vec![
                ("option", option.as_str().into()),
                ("language", language.as_str().into()),
            ],
            CliError::AppNamedTwice { first, second } => vec![
                ("first", first.as_str().into()),
                ("second", second.as_str().into()),
            ],
            CliError::AppWithoutProtos { path } => vec![
                ("path", path.as_str().into()),
                ("examples", EXAMPLES.into()),
            ],
            CliError::Lints { config, count } => vec![
                ("config", config.as_str().into()),
                ("count", u64::try_from(*count).unwrap_or(u64::MAX).into()),
            ],
            CliError::Build(error) => error.args(),
            CliError::Host(error) => error.args(),
            CliError::ProbeNotListed { component, config } => vec![
                ("component", component.as_str().into()),
                ("config", config.as_str().into()),
            ],
            CliError::ProbeNoInput { component } => vec![("component", component.as_str().into())],
            CliError::PayloadUnreadable { path, ext_err_txt }
            | CliError::Scratch { path, ext_err_txt } => vec![
                ("path", path.as_str().into()),
                ("ext_err_txt", ext_err_txt.as_str().into()),
            ],
            CliError::ProbeFailed { component, step } => vec![
                ("component", component.as_str().into()),
                ("step", step.as_str().into()),
            ],
            CliError::Runtime { ext_err_txt }
            | CliError::WorkingDirectory { ext_err_txt }
            | CliError::Unwritten { ext_err_txt } => {
                vec![("ext_err_txt", ext_err_txt.as_str().into())]
            }
        }
    }

    fn related(&self) -> Vec<&dyn Diagnostic> {
        match self {
            CliError::Build(error) => error.related(),
            CliError::Host(error) => error.related(),
            _ => Vec::new(),
        }
    }
}

/// How each ends the command: what the line, the config or the protos forbid is
/// refused (48), a config that does not fit its protos is a finding (49), and what
/// broke on the way, a child included, failed (32).
impl ExitClass for CliError {
    fn exit(&self) -> Exit {
        match self {
            CliError::ExposeMalformed { .. }
            | CliError::LanguageUnsaid
            | CliError::LanguageUnknown { .. }
            | CliError::LanguageTwice
            | CliError::LanguageOfPartTwice { .. }
            | CliError::LanguageMixed { .. }
            | CliError::ComponentsNotInPython
            | CliError::OptionOfOther { .. }
            | CliError::ProtosUnsaid
            | CliError::AppNamedInRust { .. }
            | CliError::AppNamedTwice { .. }
            | CliError::AppWithoutProtos { .. }
            | CliError::LanguageOfPart { .. }
            | CliError::PackageMalformed { .. }
            | CliError::ProbeNotListed { .. }
            | CliError::ProbeNoInput { .. } => Exit::REFUSED,
            CliError::Lints { .. } => Exit::FATAL_FINDINGS,
            CliError::Build(error) if asks_in_vain(error) => Exit::REFUSED,
            CliError::Build(_)
            | CliError::Host(_)
            | CliError::PayloadUnreadable { .. }
            | CliError::ProbeFailed { .. }
            | CliError::Runtime { .. }
            | CliError::WorkingDirectory { .. }
            | CliError::Scratch { .. }
            | CliError::Unwritten { .. } => Exit::FAILED,
        }
    }
}

/// Whether `error` is of what the line asks for: a component, an exposure, a
/// language, a crate or an include that its protos or its project do not allow.
fn asks_in_vain(error: &BuildError) -> bool {
    use angzarr_codegen::{AppError, CodegenError, UseError};
    matches!(
        error,
        BuildError::OwnRootHoldsAngzarrOptions { .. }
            | BuildError::ProtoByPath { .. }
            | BuildError::Codegen(
                CodegenError::App(
                    AppError::Refused { .. }
                        | AppError::DomainPath { .. }
                        | AppError::NoSuchComponent { .. }
                ) | CodegenError::Use(
                    UseError::NoDomainPath { .. }
                        | UseError::PythonNoAggregate { .. }
                        | UseError::PythonNameTaken { .. }
                        | UseError::PythonNameUnusable { .. }
                        | UseError::PythonTypeUnwritten { .. }
                        | UseError::PythonUnsendable { .. }
                )
            )
    )
}

/// A warning that `options` of the line changed nothing: the file at `path`,
/// which they are written into, is its author's and was kept.
pub(crate) fn without_effect(options: &[&str], path: &str) -> Report {
    Report::new(code!("options-without-effect"))
        .with_severity(Severity::Warn)
        .arg("options", options.join(", "))
        .arg("path", path)
}

/// A warning that the library or manifest at `path`, its author's, lacks `lines`, without which the
/// main at `main`, new beside it, does not compile.
pub(crate) fn kept_lacks(path: &str, main: &str, lines: &str) -> Report {
    Report::new(code!("kept-lacks"))
        .with_severity(Severity::Warn)
        .arg("path", path)
        .arg("main", main)
        .arg("lines", lines)
}

/// A word on the manifest at `path`, new in a Cargo workspace, whose root alone has
/// profiles.
pub(crate) fn profiles_left_out(path: &str) -> Report {
    Report::new(code!("profiles-left-out"))
        .with_severity(Severity::Info)
        .arg("path", path)
}

impl From<CliError> for Failure {
    fn from(error: CliError) -> Failure {
        Failure::of(error)
    }
}

/// This crate's en-US messages: its package name, and its catalog, each id
/// under that name (written by the build, `coded_diagnostic::build`).
const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// The en-US messages of every crate whose diagnostics a command says.
pub(crate) fn catalog() -> Result<Catalog, CatalogError> {
    Catalog::en_us(&[
        cli_support::EN_US,
        angzarr_codegen::EN_US,
        angzarr_build::EN_US,
        angzarr_embedded_host::EN_US,
        angzarr_embedded_host::angzarr_embedded_host_config::angzarr_yaml::EN_US,
        angzarr_proto::REASONS_EN_US,
        angzarr_proto_transport_embedded::REASONS_EN_US,
        EN_US,
    ])
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
