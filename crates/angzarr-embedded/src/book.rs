//! Addressing a stream and wrapping an input for it, as every caller of
//! the kernel does: angzarr's wire types, built in one place.
//!
//! - [`CoverExt::natural`]: the stream of the entity a natural key names,
//!   its root the key's UUIDv5 under its aggregate ([`ids::compute_root`]),
//!   in the main edition.
//! - [`CommandBookExt::command`]: a client's command to a stream, with no
//!   ids and no expected sequence, its payload packed (or
//!   [`CommandBookExt::command_of`] an aggregate's payload, packing it);
//!   [`CommandBookExt::at`] sends it at the head its sender read,
//!   [`CommandBookExt::with_id`] under the sender's command id.
//! - [`ReferenceBookExt::fact`]: an external fact to a stream, from its
//!   origin, with no ids (its fact id is its origin's derivation).
//!
//! All are extension traits on the wire types, so a book is still a
//! [`CommandBook`] or a [`ReferenceBook`]: nothing parallel to angzarr's
//! types.

use angzarr_proto::ids;
use angzarr_proto::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, FactOrigin,
    FactPage, Handling, ReferenceBook, Sequence, Uuid,
};
use angzarr_proto::Any;

use super::payload::Payload;

/// A [`Cover`] addressed by a natural key.
pub trait CoverExt: Sized {
    /// The main-edition stream of `aggregate` whose root is `key`'s
    /// ([`ids::compute_root`]): the stream of the one entity `key` names.
    /// An aggregate holding `':'` derives no root, so its cover has none, and
    /// the kernel's check refuses it ([`Malformed::NoRoot`](super::Malformed::NoRoot)).
    fn natural(aggregate: &str, key: &str) -> Self;
}

impl CoverExt for Cover {
    fn natural(aggregate: &str, key: &str) -> Cover {
        Cover {
            aggregate: aggregate.to_string(),
            root: ids::compute_root(aggregate, key).ok(),
            edition: None,
        }
    }
}

/// A [`CommandBook`] built for one client's command.
pub trait CommandBookExt: Sized {
    /// A client's command carrying `payload` (packed: an aggregate's
    /// [`Payload::into_any`](super::Payload::into_any), or [`pack`](super::pack)
    /// of a message) to `cover`: no command id, which its client says
    /// ([`CommandBookExt::with_id`]) and without which it is refused, no
    /// correlation, no expected
    /// sequence (it is decided on the stream as it is when it is loaded).
    fn command(cover: Cover, payload: Any) -> Self;

    /// [`CommandBookExt::command`] of an aggregate's command payload, packed
    /// by its [`Payload::into_any`](super::Payload::into_any): the generated
    /// command enum's value, or one of its variants'.
    fn command_of(cover: Cover, payload: impl Payload) -> Self;

    /// The same book, sent at `head`: its client's expected sequence, the
    /// head its sender read (`ClientProvenance.handling`), judged by the
    /// command's conflict mode when it is not the head it is loaded at
    /// (decision 14.122). A book whose command is not a client's is
    /// unchanged: only a client's command carries Handling.
    fn at(self, head: u64) -> Self;

    /// The same book, under the client's command id `command_id`.
    fn with_id(self, command_id: Uuid) -> Self;
}

impl CommandBookExt for CommandBook {
    fn command(cover: Cover, payload: Any) -> CommandBook {
        CommandBook {
            cover: Some(cover),
            page: Some(CommandPage {
                payload: Some(payload),
                provenance: Some(command_page::Provenance::Client(ClientProvenance {
                    handling: None,
                })),
                ..CommandPage::default()
            }),
        }
    }

    fn command_of(cover: Cover, payload: impl Payload) -> CommandBook {
        CommandBook::command(cover, payload.into_any())
    }

    fn at(mut self, head: u64) -> CommandBook {
        if let Some(command_page::Provenance::Client(client)) =
            self.page.as_mut().and_then(|page| page.provenance.as_mut())
        {
            client.handling = Some(Handling {
                expected_sequence: Some(Sequence::at(head)),
            });
        }
        self
    }

    fn with_id(mut self, command_id: Uuid) -> CommandBook {
        self.page
            .get_or_insert_with(CommandPage::default)
            .command_id = Some(command_id);
        self
    }
}

/// A [`ReferenceBook`] built for one external fact.
pub trait ReferenceBookExt: Sized {
    /// An external fact carrying `payload` (packed) to `cover`, from
    /// `origin`: no fact id (the kernel derives it from the origin's
    /// external id) and no correlation.
    fn fact(cover: Cover, payload: Any, origin: FactOrigin) -> Self;

    /// [`ReferenceBookExt::fact`] of an aggregate's fact payload, packed by
    /// its [`Payload::into_any`](super::Payload::into_any).
    fn fact_of(cover: Cover, payload: impl Payload, origin: FactOrigin) -> Self;
}

impl ReferenceBookExt for ReferenceBook {
    fn fact(cover: Cover, payload: Any, origin: FactOrigin) -> ReferenceBook {
        ReferenceBook {
            cover: Some(cover),
            page: Some(FactPage {
                payload: Some(payload),
                provenance: Some(fact_page::Provenance::External(origin)),
                ..FactPage::default()
            }),
        }
    }

    fn fact_of(cover: Cover, payload: impl Payload, origin: FactOrigin) -> ReferenceBook {
        ReferenceBook::fact(cover, payload.into_any(), origin)
    }
}

#[cfg(test)]
#[path = "book.test.rs"]
mod tests;
