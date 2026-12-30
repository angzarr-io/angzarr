//! The stream key, what a read answers, and a position's key.

use crate::time::Timestamp;
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{Cover, EventPage};

use crate::error::StoreError;

/// One stream: `(aggregate, edition, root)`, borrowed. `edition` `None` is the
/// main timeline, which has no name (types.proto, `Cover.edition`).
///
/// Core's key, kept: `Copy`, no allocation per call, and a root that is
/// always 16 bytes by type. The wire [`Cover`] converts both ways
/// ([`StreamRef::to_cover`], `TryFrom<&Cover>`), refusing a malformed one
/// at the boundary rather than in every backend.
///
/// The derived order is the port's listing order: by aggregate, then main
/// first (`None` sorts first), then each edition by name, then root as bytes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct StreamRef<'a> {
    pub aggregate: &'a str,
    pub edition: Option<&'a str>,
    pub root: Uuid,
}

impl<'a> StreamRef<'a> {
    /// A stream on the main timeline.
    pub const fn main(aggregate: &'a str, root: Uuid) -> Self {
        StreamRef {
            aggregate,
            edition: None,
            root,
        }
    }

    /// A stream in the named edition.
    pub const fn in_edition(aggregate: &'a str, edition: &'a str, root: Uuid) -> Self {
        StreamRef {
            aggregate,
            edition: Some(edition),
            root,
        }
    }

    /// The stream as a wire `Cover`.
    pub fn to_cover(&self) -> Cover {
        Cover {
            aggregate: self.aggregate.to_string(),
            root: Some(self.root.into()),
            edition: self.edition.map(str::to_string),
        }
    }

    /// Itself, its names being ones that every store can hold: refused
    /// ([`StoreError::MalformedStream`]) with a NUL character, which a database may
    /// take for a text's end or not take at all.
    pub(crate) fn nameable(self) -> Result<Self, StoreError> {
        let holds = |name: &str| name.contains('\0');
        match holds(self.aggregate) || self.edition.is_some_and(holds) {
            true => Err(StoreError::malformed_stream(self)),
            false => Ok(self),
        }
    }
}

/// A wire `Cover` as a stream key. Refused
/// ([`StoreError::MalformedStream`]): no root, a root that is not 16 bytes,
/// an edition set to the empty string (types.proto: "a set empty string is
/// malformed and refused INVALID_ARGUMENT wherever a Cover is accepted"), a NUL
/// character in a name.
impl<'a> TryFrom<&'a Cover> for StreamRef<'a> {
    type Error = StoreError;

    fn try_from(cover: &'a Cover) -> Result<Self, StoreError> {
        let malformed = || StoreError::malformed_stream(cover.clone());
        let root = cover.root.as_ref().ok_or_else(malformed)?;
        let root = Uuid::try_from(root).map_err(|_| malformed())?;
        let edition = match cover.edition.as_deref() {
            Some("") => return Err(malformed()),
            edition => edition,
        };
        let stream = StreamRef {
            aggregate: &cover.aggregate,
            edition,
            root,
        };
        stream.nameable()
    }
}

/// A stream's place, owned: its fields, ordered as [`StreamRef`] orders
/// them (aggregate, then main before each edition by name, then root as
/// bytes). What a store's maps key a stream by.
pub(crate) type Key = (String, Option<String>, Uuid);

/// `stream`'s [`Key`].
pub(crate) fn key(stream: StreamRef<'_>) -> Key {
    (
        stream.aggregate.to_string(),
        stream.edition.map(str::to_string),
        stream.root,
    )
}

/// The stream at `key`, as a wire `Cover`.
pub(crate) fn cover(key: &Key) -> Cover {
    StreamRef {
        aggregate: &key.0,
        edition: key.1.as_deref(),
        root: key.2,
    }
    .to_cover()
}

/// Where a stream stands: the sequence its next event gets, and when its
/// last event was recorded. A stream with no events is at 0, with none:
/// "no such stream" and "empty" are the same answer.
#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub struct Head {
    pub next_sequence: u64,
    pub last_recorded_at: Option<Timestamp>,
}

impl Head {
    /// The head of the stream that `whole` is, read from its first event to its end.
    pub(crate) fn of(whole: &Slice) -> Head {
        let last = whole.pages.last();
        Head {
            next_sequence: last.map_or(0, |page| page.plain_sequence() + 1),
            last_recorded_at: whole.last_recorded_at,
        }
    }
}

/// What a read answers: the pages asked for. Where the stream ends no read says, for
/// no writer elsewhere does: a reader counts.
///
/// It is done once a read answers less than was asked: one with no upper end, or whose
/// last page is not the last sequence before that end. A read with an upper end that
/// answers no page says nothing: there may be nothing yet, or a delete took these events
/// and left its mark further on. The same read with no upper end tells.
#[derive(Clone, PartialEq, Default, Debug)]
pub struct Slice {
    /// The `recorded_at` of the stream's last event, the floor for the next event's:
    /// whatever range was read, but a store elsewhere knows it only where `pages` reach it.
    pub last_recorded_at: Option<Timestamp>,
    /// The pages with `from <= sequence < to`, in sequence order.
    pub pages: Vec<EventPage>,
}

/// A handler's position on one stream: angzarr's
/// `(handler, aggregate, edition, root)` key (ruling S3).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct PositionKey<'a> {
    /// The projector, policy or reactor whose position it is: each event
    /// reader keeps one per stream it consumes.
    pub handler: &'a str,
    /// The stream it consumes.
    pub stream: StreamRef<'a>,
}
