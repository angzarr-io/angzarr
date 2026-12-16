//! Where an [`App`](crate::App)'s streams are kept: one store, or one per
//! tenant or project, resolved per call. The application supplies it; the
//! host opens none of its own but [`run`](crate::run)'s, a
//! [`OneStore`] of the config's SQLite file. [`App::shutdown`](crate::App::shutdown)
//! closes them, once its children have stopped ([`Stores::close`]).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use angzarr_embedded::{ListStreams, Processed, Store, StoreError};

/// Where an application's streams are kept, by key: [`OneStore`] for one
/// store (its key `()`), or the application's own resolver for a store per
/// tenant or project. Each call names its key; the stores are never
/// related to each other (ordering is per stream only).
pub trait Stores: Send + Sync {
    /// What a call names its store by: `()` for one store, a tenant or a
    /// project for many. Compared to find the store's memory of its
    /// handlers' failures (`App::kernel_in`).
    type Key: Clone + PartialEq + Send + Sync;
    /// A store as a call holds it: opened by [`Stores::store`], dropped
    /// when the call is done. A store that is an angzarr-ports
    /// `DeadLetterStore` keeps the call's dead letters durably. It keeps
    /// the policies' record of what they processed and lists its streams,
    /// so a resume tells a policy of a stream purged since (decision
    /// 14.68).
    /// `'static`: a write its medium refused is retried on a task of the
    /// host's spawner, which holds the store (decision 14.164).
    type Store: Store + Processed + ListStreams + Send + Sync + 'static;

    /// The store of `key`, opened (and migrated, backed up first, as every
    /// open of a store does) if it is not open already. A store that cannot
    /// be had fails the call ([`StoreError`]).
    fn store(
        &self,
        key: &Self::Key,
    ) -> impl Future<Output = Result<Self::Store, StoreError>> + Send;

    /// The name of the store of `key`, as the runtime's readiness names
    /// it: the store whose write is wedged (`WRITER_WEDGED`'s failure,
    /// decision 14.164). A tenant's or a project's name, a file's path.
    fn named(&self, key: &Self::Key) -> String;

    /// The keys whose stores the application resumes at start
    /// ([`Kernel::resume`](angzarr_embedded::Kernel::resume)): the outbox
    /// entries each left unsent. A store opened later is resumed by the
    /// application ([`App::resume_in`](crate::App::resume_in)).
    fn at_start(&self) -> Vec<Self::Key>;

    /// Closes every store, awaited by [`App::shutdown`](crate::App::shutdown)
    /// once the application's children have stopped, so a caller that goes
    /// on finds them closed: by default each is dropped.
    fn close(self) -> impl Future<Output = Result<(), StoreError>> + Send
    where
        Self: Sized,
    {
        std::future::ready(Ok(()))
    }
}

/// How a [`OneStore`] closes its store: the store in, its close's outcome
/// out.
type Closer<S> = Box<
    dyn FnOnce(S) -> Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send>> + Send + Sync,
>;

/// One store for every call: its key is `()`, and it is resumed at start.
pub struct OneStore<S> {
    store: Arc<S>,
    close: Option<Closer<S>>,
    name: String,
}

/// What a [`OneStore`] is named until it is named otherwise
/// ([`OneStore::named`]).
pub const ONE_STORE: &str = "store";

impl<S> OneStore<S> {
    /// `store`, dropped when it is closed.
    pub fn new(store: S) -> OneStore<S> {
        OneStore {
            store: Arc::new(store),
            close: None,
            name: ONE_STORE.to_string(),
        }
    }

    /// Named `name` in the runtime's readiness ([`Stores::named`]): its
    /// file's path, say. [`ONE_STORE`] until then.
    pub fn named(mut self, name: impl Into<String>) -> OneStore<S> {
        self.name = name.into();
        self
    }

    /// `store`, closed by `close` when it is closed ([`Stores::close`]):
    /// `|store: SqliteStore| store.close()` for SQLite's graceful close.
    /// A store still held elsewhere then (a handle a caller kept) is not
    /// closed, and goes with its last holder.
    pub fn closing<F, C>(store: S, close: C) -> OneStore<S>
    where
        C: FnOnce(S) -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), StoreError>> + Send + 'static,
    {
        OneStore {
            store: Arc::new(store),
            close: Some(Box::new(move |store| Box::pin(close(store)))),
            name: ONE_STORE.to_string(),
        }
    }

    /// The store.
    pub fn get(&self) -> &S {
        &self.store
    }

    /// The store, shared: what the App's bus is served on.
    pub(crate) fn shared(&self) -> Arc<S> {
        Arc::clone(&self.store)
    }
}

impl<S: Store + Processed + ListStreams + Send + Sync + 'static> Stores for OneStore<S> {
    type Key = ();
    type Store = Arc<S>;

    async fn store(&self, _key: &()) -> Result<Arc<S>, StoreError> {
        Ok(Arc::clone(&self.store))
    }

    fn named(&self, _key: &()) -> String {
        self.name.clone()
    }

    fn at_start(&self) -> Vec<()> {
        vec![()]
    }

    async fn close(self) -> Result<(), StoreError> {
        match (self.close, Arc::into_inner(self.store)) {
            (Some(close), Some(store)) => close(store).await,
            _ => Ok(()),
        }
    }
}
