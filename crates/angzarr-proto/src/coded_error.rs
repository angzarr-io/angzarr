//! [`CodedError`]: the one coded form of an error.

use std::collections::BTreeMap;

use crate::google::rpc::Code;

/// An error as it crosses a boundary: a status, a KEY and an ARGUMENT MAP
/// (decision 14.37), never English, and never tonic's: a component's trait,
/// its in-process client and its gRPC client all answer it, and
/// angzarr-proto-status alone turns it into a gRPC status and back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodedError {
    /// The status it travels with. Never `Ok`.
    pub code: Code,
    /// The cross-language identifier: a spec key
    /// (`ANGZARR_REASON_UPCASTER_UNAVAILABLE`) or a crate's or an
    /// application's own code (`angzarr-ports-store-conflict`).
    pub key: String,
    /// Its args as text, a wrapped cause flattened into them as `cause` and
    /// `cause.<arg>`.
    pub args: BTreeMap<String, String>,
    /// The errors it lists, in the order they happened, each coded as it is
    /// alone: a store's cascade, its failed write then its rollback's
    /// failure. Empty for an error alone. Never text in `args`.
    pub errors: Vec<CodedError>,
}

impl CodedError {
    /// `key` under `code`, with `args`.
    pub fn new(
        code: Code,
        key: impl Into<String>,
        args: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        CodedError {
            code,
            key: key.into(),
            args: args.into_iter().collect(),
            errors: Vec::new(),
        }
    }

    /// This error listing `errors`, in the order they happened.
    pub fn with_errors(mut self, errors: impl IntoIterator<Item = CodedError>) -> Self {
        self.errors.extend(errors);
        self
    }
}
