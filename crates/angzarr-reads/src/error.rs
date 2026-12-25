//! What a read refuses with: [`Invalid`] (this crate's own refusals, each a
//! catalog message) and [`ReadError`], which also carries a store's and an
//! upcaster's.

use std::fmt;

use angzarr_coordinator_base::{Code, CodedError, DiagnosticToWire, Refusal};
use angzarr_ports::StoreError;
use angzarr_proto::v1::Cover;
use coded_diagnostic::{code, Arg, Diagnostic};

/// A request this crate refuses, whatever the store holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// The cover names no aggregate.
    NoAggregate,
    /// The cover's root is not 16 bytes.
    BadRoot,
    /// The cover names an edition: none is known, the empty name's included,
    /// and the main timeline is the unset one.
    UnknownEdition { edition: String },
    /// The request names no stream: the cover has no root.
    NoTarget,
    /// A unary read needs more than one book.
    TooLarge {
        books: u64,
        pages: u64,
        max_pages: u64,
        max_bytes: u64,
    },
}

impl Invalid {
    /// `cover` names no edition; else it is refused
    /// ([`angzarr_coordinator_base::rules::unknown_edition`]), a read's as an
    /// input's.
    pub fn known_edition(cover: &Cover) -> Result<(), Invalid> {
        match angzarr_coordinator_base::rules::unknown_edition(cover) {
            Some(edition) => Err(Invalid::UnknownEdition {
                edition: edition.to_string(),
            }),
            None => Ok(()),
        }
    }

    /// The status this refusal travels with.
    pub fn status(&self) -> Code {
        match self {
            Invalid::TooLarge { .. } => Code::ResourceExhausted,
            _ => Code::InvalidArgument,
        }
    }
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Invalid {
    fn code(&self) -> &str {
        match self {
            Invalid::NoAggregate => code!("no-aggregate"),
            Invalid::BadRoot => code!("bad-root"),
            Invalid::UnknownEdition { .. } => code!("unknown-edition"),
            Invalid::NoTarget => code!("no-target"),
            Invalid::TooLarge { .. } => code!("too-large"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Invalid::NoAggregate | Invalid::BadRoot | Invalid::NoTarget => Vec::new(),
            Invalid::UnknownEdition { edition } => vec![("edition", edition.as_str().into())],
            Invalid::TooLarge {
                books,
                pages,
                max_pages,
                max_bytes,
            } => vec![
                ("books", Arg::Uint(*books)),
                ("pages", Arg::Uint(*pages)),
                ("max_pages", Arg::Uint(*max_pages)),
                ("max_bytes", Arg::Uint(*max_bytes)),
            ],
        }
    }
}

impl std::error::Error for Invalid {}

/// Why a read failed.
#[derive(Clone, Debug, PartialEq)]
pub enum ReadError {
    /// The request is refused.
    Invalid(Invalid),
    /// The store failed.
    Store(StoreError),
    /// The upcaster failed, as [`angzarr_coordinator_base::UpcastPages`]
    /// answers it.
    Upcast(CodedError),
}

impl From<Invalid> for ReadError {
    fn from(invalid: Invalid) -> ReadError {
        ReadError::Invalid(invalid)
    }
}

impl From<StoreError> for ReadError {
    fn from(error: StoreError) -> ReadError {
        ReadError::Store(error)
    }
}

impl From<CodedError> for ReadError {
    fn from(coded: CodedError) -> ReadError {
        ReadError::Upcast(coded)
    }
}

impl Refusal for ReadError {
    fn coded(&self) -> CodedError {
        match self {
            ReadError::Invalid(invalid) => {
                CodedError::from_diagnostic(invalid.status(), &invalid.to_wire())
            }
            ReadError::Store(error) => error.coded(),
            ReadError::Upcast(coded) => coded.clone(),
        }
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for ReadError {
    fn code(&self) -> &str {
        match self {
            ReadError::Invalid(invalid) => invalid.code(),
            ReadError::Store(error) => Diagnostic::code(error),
            ReadError::Upcast(coded) => &coded.key,
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ReadError::Invalid(invalid) => invalid.args(),
            ReadError::Store(error) => Diagnostic::args(error),
            ReadError::Upcast(coded) => coded
                .args
                .iter()
                .map(|(name, value)| (name.as_str(), Arg::Str(value.clone())))
                .collect(),
        }
    }
}

impl std::error::Error for ReadError {}

/// One of every [`Invalid`] variant, each once: [`crate::diagnostic_samples`].
pub(crate) fn samples() -> Vec<Invalid> {
    vec![
        Invalid::NoAggregate,
        Invalid::BadRoot,
        Invalid::UnknownEdition {
            edition: "what-if".to_string(),
        },
        Invalid::NoTarget,
        Invalid::TooLarge {
            books: 3,
            pages: 2500,
            max_pages: 1000,
            max_bytes: 3 << 20,
        },
    ]
}

#[cfg(test)]
#[path = "error.test.rs"]
mod tests;
