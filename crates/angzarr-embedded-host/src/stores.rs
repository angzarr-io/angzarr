//! Where an [`App`](crate::App)'s streams are kept: one store, or one per
//! tenant or project, resolved per call. The host supplies it, and closes
//! what it opened: a store the host built and handed over (an `Arc` of
//! the adapter, which is one [`Stores`] itself) is never closed by the
//! App, so after [`App::shutdown`](crate::App::shutdown) the host closes
//! it (`SqliteStore::close`). A [`Stores`] that opens stores itself
//! (lazily, per tenant) closes them in [`Stores::close_opened`], which the
//! shutdown awaits once the application's children have stopped.

use std::future::Future;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::buffer::Buffer;
use angzarr_embedded::{
    CommitNotify, DeadLetterStore, Delete, EventStore, ListStreams, Processed, Store, StoreError,
};

/// Where an application's streams are kept, by key: an `Arc` of one store
/// (its key `()`), or the application's own resolver for a store per
/// tenant or project. Each call names its key; the stores are never
/// related to each other (ordering is per stream only).
pub trait Stores: Send + Sync {
    /// What a call names its store by: `()` for one store, a tenant or a
    /// project for many. Compared to find the store it opened already.
    type Key: Clone + PartialEq + Send + Sync;
    /// A store as the application holds it: opened by [`Stores::store`] at
    /// the first call that names its key, and held until
    /// [`App::shutdown`](crate::App::shutdown). A store that is an angzarr-ports
    /// `DeadLetterStore` keeps the call's dead letters durably. It keeps
    /// the policies' record of what they processed and lists its streams,
    /// so a catch-up tells a policy of a stream deleted since (decision
    /// 14.68). It deletes a stream that a handler deletes, in a build with the
    /// `delete` feature ([`Delete`]).
    /// It keeps the facts that an ingester took in until they are sent ([`Buffer`]).
    /// `'static`: a medium that refused a write is tested on tasks of the
    /// host's spawner, which hold the store (decision 14.200).
    type Store: Store
        + Delete
        + DeadLetterStore
        + Buffer
        + Processed
        + ListStreams
        + CommitNotify
        + Send
        + Sync
        + 'static;

    /// The store of `key`, opened (and migrated, backed up first, as every
    /// open of a store does) if it is not open already. Asked once per key:
    /// the application runs every call of `key` over the store answered. A
    /// store that cannot be had fails the call ([`StoreError`]), and the
    /// next call asks again.
    ///
    /// [`App::shutdown`](crate::App::shutdown) waits for no store that is being
    /// opened. This future is then dropped where it waits; or, where its thread
    /// was in it, it goes on to its next wait or its end, which may be after
    /// [`Stores::close_opened`], and the store it answers is dropped. A set that
    /// keeps what it opens is asked to close it again then.
    fn store(
        &self,
        key: &Self::Key,
    ) -> impl Future<Output = Result<Self::Store, StoreError>> + Send;

    /// The name of the store of `key`, as the runtime's readiness names
    /// it: the store that is full, damaged, lost, locked or wedged
    /// (`RuntimeFailure.store`, decision 14.164), its own and no other's, so that
    /// one store's trouble stops nothing of another; and as what its event handlers report does, a
    /// handler suspended in it above all ([`crate::report::Report`]). A tenant's or a project's name, a file's path;
    /// one store's own name ([`EventStore::name`]).
    ///
    /// One name for each key, and none empty. Two keys of one name share their
    /// conditions: a full disk of either pauses the handlers of both, and a write
    /// that lands in the one says that the other takes writes too. An empty name is
    /// the runtime's own: a report of its store reads as one of the application as a
    /// whole.
    fn named(&self, key: &Self::Key) -> String;

    /// The keys whose stores the start opens
    /// ([`AppBuilder::start`](crate::AppBuilder::start)), in their order. Any
    /// other is opened by the first call that names its key.
    fn at_start(&self) -> Vec<Self::Key>;

    /// Closes the stores this set opened itself, awaited by
    /// [`App::shutdown`](crate::App::shutdown) once the application's
    /// children have stopped, so a caller that goes on finds them closed.
    /// Asked again, by the call that was opening a store as the application
    /// stopped, where [`Stores::store`] may have opened it since, and by another
    /// stop: it closes what is open by then, and what it closed before is no
    /// error. What it answers that call is told to nobody. An opening that a set
    /// goes on with apart from [`Stores::store`]'s future is the set's own to
    /// close.
    ///
    /// No handler is at work in a store by then, but a call that the stop cut off may
    /// still be on its way out of one. A close waits for what that call has of the
    /// store, and refuses what it asks for later, as `SqliteStore::close` does.
    ///
    /// A store the host opened and handed over is the host's to close:
    /// by default nothing is closed. Not `close`: on an `Arc` of an adapter
    /// (one store), a trait method `close` in scope would be found before
    /// the adapter's own (`SqliteStore::close`), and a host's close of its
    /// store would close nothing.
    fn close_opened(&self) -> impl Future<Output = Result<(), StoreError>> + Send {
        std::future::ready(Ok(()))
    }
}

/// One store for every call, the host's: its key `()`, opened at start,
/// named by its own name ([`EventStore::name`]), and never
/// closed by the App (the host keeps a clone and closes it after
/// [`App::shutdown`](crate::App::shutdown)).
impl<S> Stores for Arc<S>
where
    S: Store
        + Delete
        + DeadLetterStore
        + Buffer
        + Processed
        + ListStreams
        + CommitNotify
        + Send
        + Sync
        + 'static,
{
    type Key = ();
    type Store = Arc<S>;

    async fn store(&self, _key: &()) -> Result<Arc<S>, StoreError> {
        Ok(Arc::clone(self))
    }

    fn named(&self, _key: &()) -> String {
        EventStore::name(&**self).to_string()
    }

    fn at_start(&self) -> Vec<()> {
        vec![()]
    }
}

#[cfg(test)]
#[path = "stores.test.rs"]
pub(crate) mod tests;
