//! [`Denied`]: the real reason a request was refused after the caller was
//! identified. It is the audit log's, never the caller's: the caller is
//! answered as [`Denied::answered`] says, PERMISSION_DENIED naming the
//! operation, or, for an aggregate beyond the arrival's reach, as a
//! missing aggregate is answered.

use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};

use crate::{Arrival, Hidden, PermissionDenied, Reach};

/// Why the gate refused a request: one variant per step that can fail after
/// `identify`. Carries what the request named (an aggregate, a type URL), never
/// a credential: nothing here has one to carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Denied {
    /// The aggregate is not served as far as the request arrived from.
    NotExposed(Hidden),
    /// The body kind is allowed, the type is not.
    TypeNotAllowed { type_url: String },
    /// No body of this kind is allowed (`kind` is `"none"` for a request
    /// with no body).
    BodyKindNotAllowed { kind: &'static str },
    /// The principal does not own a stream the request names, in `aggregate`.
    NotOwner { aggregate: String },
    /// The principal may not use this read operation.
    SelectionNotAllowed { operation: &'static str },
    /// The principal may not do this administration operation.
    AdminNotAllowed { operation: &'static str },
}

impl Denied {
    /// How the caller of `operation` is answered (decision 14.143; the
    /// owner's ruling 2026-12-10, PERMISSION_DENIED everywhere): a caller
    /// not allowed the request, its operation, its body or type, or a
    /// stream it names, is [`PermissionDenied`] naming the operation and
    /// nothing of why (the owner accepts that a caller can then learn by
    /// probing which streams exist). An aggregate not served as far as the
    /// request arrived from ([`Denied::NotExposed`]) is no caller's
    /// permission but the listener's: `None`, answered as the endpoint
    /// answers an aggregate it does not serve.
    pub fn answered(&self, operation: &'static str) -> Option<PermissionDenied> {
        match self {
            Denied::NotExposed(_) => None,
            Denied::TypeNotAllowed { .. }
            | Denied::BodyKindNotAllowed { .. }
            | Denied::NotOwner { .. }
            | Denied::SelectionNotAllowed { .. }
            | Denied::AdminNotAllowed { .. } => Some(PermissionDenied { operation }),
        }
    }

    /// The audit log's reason, one stable word: `not_exposed`,
    /// `type_not_allowed`, `body_kind_not_allowed`, `not_owner`,
    /// `selection_not_allowed` or `admin_not_allowed`.
    pub fn reason(&self) -> &'static str {
        match self {
            Denied::NotExposed(_) => "not_exposed",
            Denied::TypeNotAllowed { .. } => "type_not_allowed",
            Denied::BodyKindNotAllowed { .. } => "body_kind_not_allowed",
            Denied::NotOwner { .. } => "not_owner",
            Denied::SelectionNotAllowed { .. } => "selection_not_allowed",
            Denied::AdminNotAllowed { .. } => "admin_not_allowed",
        }
    }
}

impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Denied {
    fn code(&self) -> &str {
        match self {
            Denied::NotExposed(_) => code!("denied-not-exposed"),
            Denied::TypeNotAllowed { .. } => code!("denied-type-not-allowed"),
            Denied::BodyKindNotAllowed { .. } => code!("denied-body-kind-not-allowed"),
            Denied::NotOwner { .. } => code!("denied-not-owner"),
            Denied::SelectionNotAllowed { .. } => code!("denied-selection-not-allowed"),
            Denied::AdminNotAllowed { .. } => code!("denied-admin-not-allowed"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            Denied::NotExposed(hidden) => vec![
                ("aggregate", hidden.aggregate.as_str().into()),
                ("arrival", hidden.arrival.as_str().into()),
                ("reach", hidden.reach.as_str().into()),
            ],
            Denied::TypeNotAllowed { type_url } => vec![("type_url", type_url.as_str().into())],
            Denied::BodyKindNotAllowed { kind } => vec![("kind", (*kind).into())],
            Denied::NotOwner { aggregate } => vec![("aggregate", aggregate.as_str().into())],
            Denied::SelectionNotAllowed { operation } | Denied::AdminNotAllowed { operation } => {
                vec![("operation", (*operation).into())]
            }
        }
    }
}

impl std::error::Error for Denied {}

/// One value of every variant, for the catalog parity test.
pub(crate) fn samples() -> Vec<Box<dyn Diagnostic>> {
    let variants = [
        Denied::NotExposed(Hidden {
            aggregate: "player".to_string(),
            arrival: Arrival::Ip,
            reach: Reach::Loopback,
        }),
        Denied::TypeNotAllowed {
            type_url: "type.example/Deal".to_string(),
        },
        Denied::BodyKindNotAllowed { kind: "fact" },
        Denied::NotOwner {
            aggregate: "player".to_string(),
        },
        Denied::SelectionNotAllowed {
            operation: "subscribe",
        },
        Denied::AdminNotAllowed {
            operation: "end_edition",
        },
    ];
    variants
        .into_iter()
        .map(|d| Box::new(d) as Box<dyn Diagnostic>)
        .collect()
}

#[cfg(test)]
#[path = "denied.test.rs"]
mod tests;
