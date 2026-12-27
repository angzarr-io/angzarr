//! [`Refusal`]: what answers as a [`CodedError`].

use std::fmt;

use angzarr_proto::CodedError;

/// What answers as a [`CodedError`]: a refusal or failure with a key, args
/// and a status of its own, however it is held (a store's error, an
/// upcaster's, a reads engine's). What a frontend maps to its transport's
/// status, and nothing else of it.
pub trait Refusal: fmt::Debug {
    /// This refusal as the coordinator answers it.
    fn coded(&self) -> CodedError;
}

impl Refusal for CodedError {
    fn coded(&self) -> CodedError {
        self.clone()
    }
}

#[cfg(test)]
#[path = "refusal.test.rs"]
mod tests;
