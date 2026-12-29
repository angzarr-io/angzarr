//! What the variables say that cannot be used: each a code and the variable's name, told
//! to a person by its en-US message. Never the value: it may hold a password.

use std::fmt;

use coded_diagnostic::{Arg, Diagnostic, Report, code};

/// What a variable takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Takes {
    Address,
    /// An address of `http`: over HTTP nothing is encrypted here.
    Unencrypted,
    Protocol,
    /// Nothing: it asks for compression, which there is none of.
    Uncompressed,
    Milliseconds,
    Headers,
    Certificate,
    Sampler,
    Ratio,
    Attributes,
    Text,
}

/// A variable that is set to what cannot be used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Unusable {
    pub variable: String,
    pub takes: Takes,
}

impl Unusable {
    /// It in words.
    pub(crate) fn told(&self) -> String {
        struct Words<'a>(&'a Unusable);
        impl fmt::Display for Words<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                coded_diagnostic::catalog::render(EN_US.1, &Report::of(self.0), f)
            }
        }
        Words(self).to_string()
    }
}

impl fmt::Display for Unusable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Unusable {
    fn code(&self) -> &str {
        match self.takes {
            Takes::Address => code!("variable-address"),
            Takes::Unencrypted => code!("variable-encrypted"),
            Takes::Protocol => code!("variable-protocol"),
            Takes::Uncompressed => code!("variable-compression"),
            Takes::Milliseconds => code!("variable-milliseconds"),
            Takes::Headers => code!("variable-headers"),
            Takes::Certificate => code!("variable-certificate"),
            Takes::Sampler => code!("variable-sampler"),
            Takes::Ratio => code!("variable-ratio"),
            Takes::Attributes => code!("variable-attributes"),
            Takes::Text => code!("variable-text"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("variable", self.variable.as_str().into())]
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
