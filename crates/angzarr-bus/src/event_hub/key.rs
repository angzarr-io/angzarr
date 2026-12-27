//! [`StreamKey`]: the one way this crate's event hub names a stream.

use angzarr_ports::angzarr_proto::uuid::Uuid;
use angzarr_ports::{StoreError, StreamRef};
use angzarr_proto::v1::Cover;

/// A stream, named the one way: an aggregate, a root of 16 bytes, and an
/// edition that is never the empty text, the main timeline having none.
///
/// Whatever tells of a stream (a commit, a feed, a caller) is turned
/// into one before the hub keeps anything by it, so a stream has one entry
/// however it was spelled, and one that is no stream is refused where it came
/// in.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StreamKey {
    cover: Cover,
    root: Uuid,
}

impl StreamKey {
    /// The stream as the wire names it.
    pub fn cover(&self) -> &Cover {
        &self.cover
    }

    /// The stream as a store is asked for it.
    pub fn at(&self) -> StreamRef<'_> {
        StreamRef {
            aggregate: &self.cover.aggregate,
            edition: self.cover.edition.as_deref(),
            root: self.root,
        }
    }

    /// The stream as an error names it: `aggregate/root`, or
    /// `aggregate/root@edition`.
    pub(super) fn text(&self) -> String {
        let named = format!("{}/{}", self.cover.aggregate, self.root);
        match &self.cover.edition {
            Some(edition) => format!("{named}@{edition}"),
            None => named,
        }
    }
}

/// # Errors
///
/// [`StoreError::MalformedStream`]: no root, one that is not 16 bytes, or an
/// edition of the empty text (types.proto refuses it wherever a Cover is
/// accepted).
impl TryFrom<&Cover> for StreamKey {
    type Error = StoreError;

    fn try_from(cover: &Cover) -> Result<StreamKey, StoreError> {
        let stream = StreamRef::try_from(cover)?;
        Ok(StreamKey {
            cover: stream.to_cover(),
            root: stream.root,
        })
    }
}
