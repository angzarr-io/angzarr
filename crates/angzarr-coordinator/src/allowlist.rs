//! [`Allowlist`]: the closed set of what a principal may send, which reads
//! it may use and which administration it may do, as DATA the platform
//! enforces. An application's code cannot over-grant: what is not listed is
//! refused, whatever its `owns` or `identify` does.

use std::collections::BTreeSet;

use angzarr_proto::v1::{CommandBook, ReferenceBook};

use crate::Denied;

/// What a sent body is: a command (a `CommandBook`, asks the aggregate to
/// decide) or a fact (a `ReferenceBook`, records what already happened).
/// Distinct kinds: a principal that may send one may not, by that, send the
/// other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BodyKind {
    Command,
    Fact,
}

impl BodyKind {
    /// As an arg: `"command"` or `"fact"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            BodyKind::Command => "command",
            BodyKind::Fact => "fact",
        }
    }
}

/// A read operation a principal may use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReadOp {
    Events,
    Correlated,
    ListStreams,
    Subscribe,
}

impl ReadOp {
    /// As an arg: `"events"`, `"correlated"`, `"list_streams"` or
    /// `"subscribe"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            ReadOp::Events => "events",
            ReadOp::Correlated => "correlated",
            ReadOp::ListStreams => "list_streams",
            ReadOp::Subscribe => "subscribe",
        }
    }
}

/// An administration operation a principal may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AdminOp {
    /// `EndEdition`: end every stream of an edition.
    EndEdition,
}

impl AdminOp {
    /// As an arg: `"end_edition"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            AdminOp::EndEdition => "end_edition",
        }
    }
}

/// The closed set: (body kind, type URL) pairs a principal may send, the
/// read operations it may use, and the administration it may do. Empty by
/// default (nothing is allowed);
/// a type URL is matched exactly, with no pattern, prefix or case folding.
/// Built by the application's `identify` for the principal it returns, and
/// read from nowhere else: a credential's metadata cannot widen it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Allowlist {
    /// Open for everything: only [`Trusted`](crate::Trusted) mints one.
    unrestricted: bool,
    send: BTreeSet<(BodyKind, String)>,
    reads: BTreeSet<ReadOp>,
    admin: BTreeSet<AdminOp>,
}

impl Allowlist {
    /// Nothing allowed.
    pub fn none() -> Allowlist {
        Allowlist::default()
    }

    /// Everything allowed: no list at all. Crate-private: the one holder is
    /// [`Trusted`](crate::Trusted), whose point is that it identifies nobody.
    pub(crate) fn unrestricted() -> Allowlist {
        Allowlist {
            unrestricted: true,
            ..Allowlist::default()
        }
    }

    /// Also allow sending a `kind` body of type `type_url`.
    pub fn send(mut self, kind: BodyKind, type_url: impl Into<String>) -> Allowlist {
        self.send.insert((kind, type_url.into()));
        self
    }

    /// Also allow the read operation `op`.
    pub fn read(mut self, op: ReadOp) -> Allowlist {
        self.reads.insert(op);
        self
    }

    /// Also allow the administration operation `op`.
    pub fn admin(mut self, op: AdminOp) -> Allowlist {
        self.admin.insert(op);
        self
    }

    /// Whether a `kind` body of type `type_url` may be sent, or the
    /// [`Denied`] that says why not: no body of that kind is allowed at all
    /// ([`Denied::BodyKindNotAllowed`]), or that type is not
    /// ([`Denied::TypeNotAllowed`]). An empty type URL is never allowed.
    pub fn permits_body(&self, kind: BodyKind, type_url: &str) -> Result<(), Denied> {
        if self.unrestricted {
            return Ok(());
        }
        if !self.send.iter().any(|(listed, _)| *listed == kind) {
            return Err(Denied::BodyKindNotAllowed {
                kind: kind.as_str(),
            });
        }
        if !type_url.is_empty() && self.send.contains(&(kind, type_url.to_string())) {
            Ok(())
        } else {
            Err(Denied::TypeNotAllowed {
                type_url: type_url.to_string(),
            })
        }
    }

    /// Whether `book`'s command may be sent: a command of its payload's
    /// type URL ([`permits_body`](Allowlist::permits_body)); a book with no
    /// payload has the empty URL.
    pub fn permits(&self, book: &CommandBook) -> Result<(), Denied> {
        let payload = book.page.as_ref().and_then(|page| page.payload.as_ref());
        self.permits_body(
            BodyKind::Command,
            url(payload.map(|any| any.type_url.as_str())),
        )
    }

    /// Whether `book`'s fact may be sent, as [`permits`](Allowlist::permits)
    /// a command's.
    pub fn permits_fact(&self, book: &ReferenceBook) -> Result<(), Denied> {
        let payload = book.page.as_ref().and_then(|page| page.payload.as_ref());
        self.permits_body(
            BodyKind::Fact,
            url(payload.map(|any| any.type_url.as_str())),
        )
    }

    /// Whether the read operation `op` may be used.
    pub fn permits_read(&self, op: ReadOp) -> Result<(), Denied> {
        if self.unrestricted || self.reads.contains(&op) {
            Ok(())
        } else {
            Err(Denied::SelectionNotAllowed {
                operation: op.as_str(),
            })
        }
    }

    /// Whether the administration operation `op` may be done.
    pub fn permits_admin(&self, op: AdminOp) -> Result<(), Denied> {
        if self.unrestricted || self.admin.contains(&op) {
            Ok(())
        } else {
            Err(Denied::AdminNotAllowed {
                operation: op.as_str(),
            })
        }
    }
}

/// A payload's type URL; none is the empty URL, which is never allowed.
fn url(type_url: Option<&str>) -> &str {
    type_url.unwrap_or("")
}

#[cfg(test)]
#[path = "allowlist.test.rs"]
mod tests;
