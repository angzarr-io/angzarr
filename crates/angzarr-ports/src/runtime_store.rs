//! The runtime's operational state: what a runtime keeps durably beside
//! its handlers' positions and its dead letters, and never as an event in
//! any aggregate's stream (decisions 14.163, 14.164 and 14.165). No
//! aggregate decided it, no handler folds it, and an operator's act on a
//! handler is no business fact. An export carries it with the positions
//! and the dead letters, and an import restores it
//! ([`ExportRow::Suspension`](crate::ExportRow::Suspension),
//! [`ImportRow::Suspension`](crate::ImportRow::Suspension)).
//!
//! It holds one kind of state, a [`Suspension`]: one event handler is handed
//! nothing of one stream or of a whole aggregate, as an operator says, or
//! nothing at all, as the store says once too many streams have stopped it
//! ([`FailedEvent::counts`](crate::FailedEvent::counts)), until the suspension
//! is lifted (`bus-interface.md` §6.1). Each kind of state is a typed record
//! of its own with its own operations on [`RuntimeStore`], never a key and
//! an opaque value.
//!
//! A coordinator's store keeps it, and offers it through
//! [`Store::runtime_store`](crate::Store::runtime_store). One that holds events
//! alone need not.

use std::future::Future;
use std::sync::Arc;

use crate::time::Timestamp;
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::Cover;

use crate::error::StoreError;
use crate::send::{MaybeSend, MaybeSync};
use crate::stream::StreamRef;

/// One suspension: the aggregate whose streams it holds, one stream of it or
/// all of them, or every stream of every aggregate, for one event handler.
/// `SuspendStream(component, stream)` and `SuspendAggregate(component,
/// aggregate)`, and the store's own of a whole handler, as a store keeps them.
///
/// Ordered by aggregate, a whole handler's first, then the whole aggregate before each stream (main
/// before each edition by name, then by root, as [`StreamRef`] orders them),
/// then by component: the order a store lists
/// suspensions in.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Suspension {
    /// The aggregate whose streams it holds; empty, with no stream, every
    /// aggregate: the whole handler ([`Suspension::of_handler`]).
    pub aggregate: String,
    /// The one stream it holds, in its edition alone (decision 14.180);
    /// `None`, every stream of the aggregate, in main and in every edition.
    pub stream: Option<SuspendedStream>,
    /// The one event handler it holds, by its component name (never
    /// empty).
    pub component: String,
}

/// The stream of its aggregate a [`Suspension`] holds.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SuspendedStream {
    /// The edition the stream is in, never empty; `None`, main.
    pub edition: Option<String>,
    /// The stream's root.
    pub root: Uuid,
}

impl Suspension {
    /// `stream`, in its edition alone, for `component`.
    pub fn of_stream(stream: StreamRef<'_>, component: &str) -> Suspension {
        Suspension {
            aggregate: stream.aggregate.to_string(),
            stream: Some(SuspendedStream {
                edition: stream.edition.map(str::to_string),
                root: stream.root,
            }),
            component: component.to_string(),
        }
    }

    /// Every stream of `aggregate`, for `component`.
    pub fn of_aggregate(aggregate: &str, component: &str) -> Suspension {
        Suspension {
            aggregate: aggregate.to_string(),
            stream: None,
            component: component.to_string(),
        }
    }

    /// Every stream `component` follows, of every aggregate.
    pub fn of_handler(component: &str) -> Suspension {
        Suspension::of_aggregate("", component)
    }

    /// Whether it holds the whole handler ([`Suspension::of_handler`]).
    pub fn is_of_handler(&self) -> bool {
        self.aggregate.is_empty() && self.stream.is_none()
    }

    /// The stream it holds; `None`, the whole aggregate, or the whole handler.
    pub fn stream(&self) -> Option<StreamRef<'_>> {
        self.stream.as_ref().map(|held| StreamRef {
            aggregate: &self.aggregate,
            edition: held.edition.as_deref(),
            root: held.root,
        })
    }

    /// What it holds, as a `Cover`: its stream's, or the aggregate's name
    /// alone for the whole aggregate, none for the whole handler.
    pub fn scope(&self) -> Cover {
        self.stream().map_or_else(
            || Cover {
                aggregate: self.aggregate.clone(),
                ..Cover::default()
            },
            |stream| stream.to_cover(),
        )
    }

    /// Whether it holds `component` on `stream`: its component; its
    /// stream, in its edition, or any of the whole aggregate,
    /// in whatever edition; or any at all of the whole handler.
    pub fn covers(&self, component: &str, stream: StreamRef<'_>) -> bool {
        let holds =
            self.aggregate == stream.aggregate && self.stream().is_none_or(|held| held == stream);
        self.component == component && (holds || self.is_of_handler())
    }

    /// The refusal of lifting it where it is not in place
    /// ([`StoreError::SuspensionNotFound`]).
    pub fn not_found(&self) -> StoreError {
        StoreError::SuspensionNotFound {
            suspension: Box::new(self.clone()),
        }
    }
}

/// A suspension in place, and since when.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Suspended {
    pub suspension: Suspension,
    pub since: Timestamp,
}

/// The runtime's durable operational state, beside its positions
/// and its dead letters ([the module](self)). Every call is atomic on its
/// own; none is part of a handling step's [`Write`](crate::Write), but a store
/// that keeps this state suspends a whole handler in the write of the failure
/// that is one too many ([`FailedEvent::counts`](crate::FailedEvent::counts)).
pub trait RuntimeStore: MaybeSend + MaybeSync {
    /// Put `suspended`'s suspension in place, durably. One already in place (the
    /// same aggregate, stream and component) is no error, and is left as it is,
    /// since when it is.
    fn suspend(
        &self,
        suspended: &Suspended,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// Lift exactly `suspension`, and nothing else: another suspension
    /// covering the same streams (of the whole aggregate) stays in place.
    /// One not in place is refused [`StoreError::SuspensionNotFound`], and
    /// nothing is changed.
    ///
    /// It searches for nothing and hands nobody anything: each stream goes on
    /// with its next event, at the program's next start, when somebody asks for
    /// it (MANAGE-RESUME-001), or, in a store that other copies use
    /// ([`Store::is_shared`](crate::Store::is_shared)), once a copy looks for what waits.
    /// The handler's dead letters stay, and after its whole suspension is
    /// lifted none of them counts towards the next one
    /// ([`Letter::counts`](crate::Letter::counts)).
    fn resume_suspension(
        &self,
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// `component`'s suspensions, in their order ([`Suspension`]).
    fn suspensions(
        &self,
        component: &str,
    ) -> impl Future<Output = Result<Vec<Suspended>, StoreError>> + MaybeSend;

    /// Whether any suspension in place holds `component` on `stream`
    /// ([`Suspension::covers`]).
    fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend;
}

impl<T: RuntimeStore + ?Sized> RuntimeStore for Arc<T> {
    fn suspend(
        &self,
        suspended: &Suspended,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).suspend(suspended)
    }

    fn resume_suspension(
        &self,
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).resume_suspension(suspension)
    }

    fn suspensions(
        &self,
        component: &str,
    ) -> impl Future<Output = Result<Vec<Suspended>, StoreError>> + MaybeSend {
        (**self).suspensions(component)
    }

    fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend {
        (**self).is_suspended(component, stream)
    }
}

#[cfg(test)]
#[path = "runtime_store.test.rs"]
mod tests;
