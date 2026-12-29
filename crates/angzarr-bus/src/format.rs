//! The name of the format that a message's business content is written in, beside the message:
//! in one header of one name on every broker, so that whoever reads the broker knows how to read
//! the content before he opens the message.
//!
//! - **The event says the same** ([`EventPage::serialization`]), and the header is made from
//!   that ([`of`]). A name that nobody here knows is passed on as it is: only business logic,
//!   by its component library, reads the content.
//! - **Protobuf is named too.** A message without the header, or with an empty one, is protobuf
//!   all the same.
//! - **If header and event disagree**, the message is damaged: a driver says that it cannot be
//!   read ([`is_said`]).
//! - **An event that is announced** names the format that its content has where it is kept,
//!   though it brings none: that is what its receiver reads next.
//! - **A deleted stream's** last event is angzarr's own message, and those are always protobuf.
//!
//! The formats' names are in angzarr-project's `distributed-transport.md` §4.

use angzarr_proto::v1::EventPage;

/// The header.
pub const HEADER: &str = "angzarr-format";

/// What an event is written in that names nothing.
pub const PROTOBUF: &str = "protobuf";

/// The name that stands beside the message of `page`.
pub fn of(page: &EventPage) -> &str {
    let named = page.serialization.as_ref();
    named_or_protobuf(named.map(|named| named.format.as_str()))
}

/// Whether the [`HEADER`] of the message that brought `page` names the same format as the page:
/// `said` is its text, and none where there is no such header.
pub fn is_said(page: &EventPage, said: Option<&str>) -> bool {
    named_or_protobuf(said) == of(page)
}

fn named_or_protobuf(name: Option<&str>) -> &str {
    name.filter(|name| !name.is_empty()).unwrap_or(PROTOBUF)
}

#[cfg(test)]
#[path = "format.test.rs"]
mod tests;
