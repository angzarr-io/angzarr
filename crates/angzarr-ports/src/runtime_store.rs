//! The runtime's operational state: what a runtime keeps durably beside
//! its handlers' positions and its dead letters, and never as an event in
//! any aggregate's stream (decisions 14.163, 14.164 and 14.165). No
//! aggregate decided it, no handler folds it, and an operator's act on a
//! handler is no business fact. An export carries it with the positions
//! and the letters, and an import restores it
//! ([`ExportRow::Suspension`](crate::ExportRow::Suspension),
//! [`ImportRow::Suspension`](crate::ImportRow::Suspension)).
//!
//! It holds one kind of state, a [`Suspension`]: an operator's command
//! that one event handler, or every handler reading the scope, is handed
//! nothing of one stream or of a whole aggregate until the suspension is
//! lifted (`bus-interface.md` §6.1). Each kind of state is a typed record
//! of its own with its own operations on [`RuntimeStore`], never a key and
//! an opaque value.
//!
//! Opt-in, as the outbox and the dead letters are: a store that keeps it
//! offers it through [`EventStore::runtime_store`](crate::EventStore::runtime_store),
//! and one that keeps none offers none and refuses to import it
//! ([`StoreError::ImportUnkeptRow`]).

use std::future::Future;
use std::sync::Arc;

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::Cover;

use crate::error::StoreError;
use crate::send::{MaybeSend, MaybeSync};
use crate::stream::StreamRef;

/// One suspension: the aggregate whose streams it holds, one stream of it or
/// all of them, for one event handler or for every handler reading the
/// aggregate. `SuspendStream(component?, stream)` and
/// `SuspendAggregate(component?, aggregate)`, as a store keeps them.
///
/// Ordered by aggregate, then the whole aggregate before each stream (main
/// before each edition by name, then by root, as [`StreamRef`] orders them),
/// then every handler before each component by name: the order a store lists
/// suspensions in.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Suspension {
    /// The aggregate whose streams it holds.
    pub aggregate: String,
    /// The one stream it holds, in its edition alone (decision 14.180);
    /// `None`, every stream of the aggregate, in main and in every edition.
    pub stream: Option<SuspendedStream>,
    /// The one event handler it holds, by its component name (never
    /// empty); `None`, every event handler reading the aggregate.
    pub component: Option<String>,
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
    /// `stream`, in its edition alone, for every event handler.
    pub fn of_stream(stream: StreamRef<'_>) -> Suspension {
        Suspension {
            aggregate: stream.aggregate.to_string(),
            stream: Some(SuspendedStream {
                edition: stream.edition.map(str::to_string),
                root: stream.root,
            }),
            component: None,
        }
    }

    /// Every stream of `aggregate`, for every event handler.
    pub fn of_aggregate(aggregate: &str) -> Suspension {
        Suspension {
            aggregate: aggregate.to_string(),
            stream: None,
            component: None,
        }
    }

    /// The same scope, for `component` alone.
    pub fn for_component(self, component: &str) -> Suspension {
        Suspension {
            component: Some(component.to_string()),
            ..self
        }
    }

    /// The stream it holds; `None`, the whole aggregate.
    pub fn stream(&self) -> Option<StreamRef<'_>> {
        self.stream.as_ref().map(|held| StreamRef {
            aggregate: &self.aggregate,
            edition: held.edition.as_deref(),
            root: held.root,
        })
    }

    /// What it holds, as a `Cover`: its stream's, or the aggregate's name
    /// alone for the whole aggregate.
    pub fn scope(&self) -> Cover {
        self.stream().map_or_else(
            || Cover {
                aggregate: self.aggregate.clone(),
                ..Cover::default()
            },
            |stream| stream.to_cover(),
        )
    }

    /// Whether it holds `component` on `stream`: its component, or every
    /// handler; its aggregate, and its root or the whole aggregate; in
    /// whatever edition the stream is.
    pub fn covers(&self, component: &str, stream: StreamRef<'_>) -> bool {
        self.component.as_deref().is_none_or(|c| c == component)
            && self.aggregate == stream.aggregate
            && (self.stream.as_ref()).is_none_or(|held| held.root == stream.root)
    }

    /// The refusal of lifting it where it is not in place
    /// ([`StoreError::SuspensionNotFound`]).
    pub fn not_found(&self) -> StoreError {
        StoreError::SuspensionNotFound {
            suspension: Box::new(self.clone()),
        }
    }
}

/// Opt-in: the runtime's durable operational state, beside its positions
/// and its dead letters ([the module](self)). Every call is atomic on its
/// own; none is part of a handling step's [`Write`](crate::Write).
pub trait RuntimeStore: MaybeSend + MaybeSync {
    /// Put `suspension` in place, durably. One already in place (the same
    /// aggregate, stream and component, or every handler) is no error, and
    /// is left as it is.
    fn suspend(
        &self,
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// Lift exactly `suspension`, and nothing else: another suspension
    /// covering the same streams (of the whole aggregate, for every
    /// handler) stays in place. One not in place is refused
    /// [`StoreError::SuspensionNotFound`], and nothing is changed.
    fn resume_suspension(
        &self,
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// `component`'s suspensions, in their order ([`Suspension`]): every
    /// one naming it and every one for every handler. Which aggregates
    /// the component reads is the runtime's to know, not the store's, so
    /// one for every handler is listed whatever its aggregate.
    fn suspensions(
        &self,
        component: &str,
    ) -> impl Future<Output = Result<Vec<Suspension>, StoreError>> + MaybeSend;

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
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).suspend(suspension)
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
    ) -> impl Future<Output = Result<Vec<Suspension>, StoreError>> + MaybeSend {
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
