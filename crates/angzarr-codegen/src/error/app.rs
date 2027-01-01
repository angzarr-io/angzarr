//! An application's host config (`angzarr.yaml`) or manifest
//! (`Cargo.toml`) that `angzarr scaffold app` cannot generate from.

use std::fmt;

use angzarr_proto::v1::{AngzarrReason, reason_args as args};
use coded_diagnostic::{Arg, Diagnostic, code};

use super::{text, texts};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AppError {
    /// A host config, at `path`, that does not load: `cause` is the
    /// reader's error, naming for a decode the key path where it goes wrong
    /// (`components.agg-table.lunch`). `ANGZARR_REASON_CONFIG_INVALID`.
    Config {
        path: String,
        cause: coded_diagnostic::Report,
    },
    /// The host config has lints ([`crate::AppLint`]): `first`, and `more`.
    /// Answered as each lint under its own key (decision 14.157), never a
    /// code of its own: `first`'s code and args, `more` its related
    /// diagnostics.
    Refused {
        first: crate::AppLint,
        more: Vec<crate::AppLint>,
    },
    /// A manifest that does not read as one, or whose
    /// `[package.metadata.angzarr.domain]` is malformed.
    Manifest { ext_err_txt: String },
    /// The seed gives a language to `name`, or exposes it, and no component of the protos
    /// is called so; `known` are those that there are, comma-separated.
    NoSuchComponent { name: String, known: String },
    /// A domain crate's path, or its wire types', that is no Rust path.
    DomainPath { path: String },
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for AppError {}

impl Diagnostic for AppError {
    fn code(&self) -> &str {
        match self {
            AppError::Config { .. } => AngzarrReason::ConfigInvalid.as_str_name(),
            AppError::Refused { first, .. } => first.code(),
            AppError::Manifest { .. } => code!("app-manifest"),
            AppError::NoSuchComponent { .. } => code!("app-no-such-component"),
            AppError::DomainPath { .. } => code!("app-domain-path"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            AppError::Config { path, cause } => vec![
                (args::PATH, path.as_str().into()),
                (args::CAUSE, Arg::nested(cause)),
            ],
            AppError::Refused { first, .. } => first.args(),
            AppError::Manifest { ext_err_txt } => texts![ext_err_txt],
            AppError::NoSuchComponent { name, known } => texts![name, known],
            AppError::DomainPath { path } => texts![path],
        }
    }

    fn related(&self) -> Vec<&dyn Diagnostic> {
        match self {
            AppError::Refused { more, .. } => more.iter().map(|lint| lint as _).collect(),
            // The spec's message names the path alone.
            AppError::Config { cause, .. } => vec![cause],
            _ => Vec::new(),
        }
    }
}

/// One value of every [`AppError`].
pub(super) fn samples() -> Vec<AppError> {
    vec![
        // The reader's own error, so no other crate's code is spelled here;
        // its path the arg's name.
        match crate::app::read("path", "[]").expect_err("a sequence is no host config") {
            AppError::Config { cause, .. } => AppError::Config {
                path: text("path"),
                cause,
            },
            other => other,
        },
        AppError::Refused {
            first: crate::AppLint::PolicySourceAbsent {
                policy: text("component"),
                aggregate: text("aggregate"),
            },
            more: vec![crate::AppLint::EmptyLaunch { name: text("name") }],
        },
        AppError::Manifest {
            ext_err_txt: text("ext_err_txt"),
        },
        AppError::NoSuchComponent {
            name: text("name"),
            known: text("known"),
        },
        AppError::DomainPath { path: text("path") },
    ]
}
