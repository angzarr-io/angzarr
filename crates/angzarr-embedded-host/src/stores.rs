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

use angzarr_embedded::angzarr_ports::{Changes, FeedCursors};
use angzarr_embedded::{
    CommitNotify, EventStore, ListStreams, Outbox, Processed, Store, StoreError,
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
    /// so a resume tells a policy of a stream purged since (decision
    /// 14.68).
    /// `'static`: a medium that refused a write is tested, and what is owed
    /// resent, on tasks of the host's spawner, which hold the store
    /// (decision 14.200).
    type Store: Store
        + Processed
        + ListStreams
        + Outbox
        + CommitNotify
        + Changes
        + FeedCursors
        + Send
        + Sync
        + 'static;

    /// The store of `key`, opened (and migrated, backed up first, as every
    /// open of a store does) if it is not open already. Asked once per key:
    /// the application runs every call of `key` over the store answered. A
    /// store that cannot be had fails the call ([`StoreError`]), and the
    /// next call asks again.
    fn store(
        &self,
        key: &Self::Key,
    ) -> impl Future<Output = Result<Self::Store, StoreError>> + Send;

    /// The name of the store of `key`, as the runtime's readiness names
    /// it: the store whose write is wedged (`WRITER_WEDGED`'s failure,
    /// decision 14.164). A tenant's or a project's name, a file's path;
    /// one store's own name ([`EventStore::name`]).
    fn named(&self, key: &Self::Key) -> String;

    /// The keys whose stores the application resumes at start by default
    /// ([`Kernel::resume`](angzarr_embedded::Kernel::resume)): the outbox
    /// entries each left unsent. The host may name others, or none
    /// ([`AppBuilder::resume_at_start`](crate::AppBuilder::resume_at_start)).
    /// A store opened later is resumed by the application
    /// ([`App::resume_in`](crate::App::resume_in)).
    fn at_start(&self) -> Vec<Self::Key>;

    /// Closes the stores this set opened itself, awaited by
    /// [`App::shutdown`](crate::App::shutdown) once the application's
    /// children have stopped, so a caller that goes on finds them closed.
    /// A store the host opened and handed over is the host's to close:
    /// by default nothing is closed. Not `close`: on an `Arc` of an adapter
    /// (one store), a trait method `close` in scope would be found before
    /// the adapter's own (`SqliteStore::close`), and a host's close of its
    /// store would close nothing.
    fn close_opened(self) -> impl Future<Output = Result<(), StoreError>> + Send
    where
        Self: Sized,
    {
        std::future::ready(Ok(()))
    }
}

/// One store for every call, the host's: its key `()`, resumed at start
/// by default, named by its own name ([`EventStore::name`]), and never
/// closed by the App (the host keeps a clone and closes it after
/// [`App::shutdown`](crate::App::shutdown)).
impl<S> Stores for Arc<S>
where
    S: Store
        + Processed
        + ListStreams
        + Outbox
        + CommitNotify
        + Changes
        + FeedCursors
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
