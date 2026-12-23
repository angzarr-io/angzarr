//! One open store as the application runs over it ([`Open`]): the store and
//! the settings its calls run on. It stands on no [`App`](crate::App), so
//! what it does for one store is built and tested over that store alone.

use std::sync::{Arc, PoisonError};

#[cfg(test)]
use angzarr_embedded::{angzarr_ports::Holds, v1::ComponentReadiness, DeadLetterStore, Settings};
use angzarr_embedded::{EventStore, KernelError, Observed, RuntimeMemory, StoreError, WriteWatch};

use crate::app::App;
use crate::stores::Stores;

/// One open store. See the module.
#[cfg(test)]
pub(crate) struct Open<S> {
    settings: Arc<Settings>,
    store: S,
}

#[cfg(test)]
impl<S> Open<S> {
    /// `store`, open, for the application of `settings`.
    pub(crate) fn new(settings: Arc<Settings>, store: S) -> Open<S> {
        Open { settings, store }
    }
}

#[cfg(test)]
impl<S: DeadLetterStore> Open<S> {
    /// Component `component`'s readiness now, read from this store. `None`
    /// for a name no component of the application has.
    pub(crate) async fn readiness(
        &self,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        let Some(kind) = self.settings.registry().kind_of(component) else {
            return Ok(None);
        };
        let letters = self.store.letter_counts().await?.of(component);
        Ok(Some(letters.readiness(component, kind, Holds::default())))
    }
}

/// One store's watch: the hook every write to it is made with; its
/// ticking, while the store has a write lock of this process's; and the
/// tests of its medium while it refuses writes.
pub(crate) struct Watched<K> {
    pub(crate) key: K,
    pub(crate) watch: Arc<WriteWatch>,
    pub(crate) ticking: Option<crate::wedged::Watching>,
    pub(crate) recovering: Option<crate::wedged::Watching>,
}

/// What the runtime holds in memory of one store: what it keeps of its
/// handlers' failures (decision 14.165), and the store's name, whose view
/// of the state cache its kernels keep states in.
#[derive(Clone)]
pub(crate) struct Held {
    pub(crate) memory: Arc<RuntimeMemory>,
    pub(crate) store: String,
}

impl<R: Stores> App<R> {
    /// What the application holds in memory of the store of `key`: its
    /// handlers' failures ([`App::memory_of`]) and its name, its view of
    /// the state cache.
    pub(crate) fn held_of(&self, key: &R::Key) -> Held {
        Held {
            memory: self.memory_of(key),
            store: self.stores.named(key),
        }
    }

    /// What the application holds in memory of the failures of the store
    /// of `key`'s handlers ([`RuntimeMemory`]): one per store, from its
    /// first call on, gone with the application: a restart starts with
    /// none.
    pub(crate) fn memory_of(&self, key: &R::Key) -> Arc<RuntimeMemory> {
        let mut memories = (self.memories.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some((_, memory)) = memories.iter().find(|(k, _)| k == key) {
            return Arc::clone(memory);
        }
        let memory = Arc::new(RuntimeMemory::new());
        memories.push((key.clone(), Arc::clone(&memory)));
        memory
    }

    /// The store of `key`, as [`Stores::store`] opens it, watched from
    /// then on ([`App::watched_store`]).
    pub(crate) async fn opened(&self, key: &R::Key) -> Result<R::Store, StoreError> {
        Ok(self.watched_store(key).await?.0)
    }

    /// The store of `key`, as [`Stores::store`] opens it, and its wedge
    /// watch (decision 14.164; the owner's ruling of 2026-12-16): every
    /// store has its own, named by [`Stores::named`], begun the first time
    /// the App opens it, at start or lazily on a call, and ticking every
    /// `wedged_write_factor` of its lock waits on the host's timer, on a
    /// task of the host's spawner, until [`App::shutdown`]. A store with no
    /// write lock of this process's
    /// ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
    /// `None`) is watched but never ticks: nothing of it can wedge.
    ///
    /// Begun with it, through one handle of the runtime's own on the store,
    /// opened first, so that a store that cannot be opened twice is not
    /// taken for one watched: the tests of the store's medium while it
    /// refuses writes ([`crate::wedged::recovering`]), on a task for as
    /// long, and the resend of owed outputs ([`crate::owed`]), on the host's
    /// clock. None of them without a spawner (an App refused at start).
    pub(crate) async fn watched_store(
        &self,
        key: &R::Key,
    ) -> Result<(R::Store, Arc<WriteWatch>), StoreError> {
        let store = self.stores.store(key).await?;
        let watch = match self.watch_of(key) {
            Some(watch) => watch,
            None => self.watch_begun(key, self.stores.store(key).await?),
        };
        Ok((store, watch))
    }

    /// The watch of the store of `key`, once begun ([`App::watched_store`]).
    fn watch_of(&self, key: &R::Key) -> Option<Arc<WriteWatch>> {
        let watched = (self.watched.lock()).unwrap_or_else(PoisonError::into_inner);
        let found = watched.iter().find(|w| &w.key == key)?;
        Some(Arc::clone(&found.watch))
    }

    /// The watch of the store of `key` begun, `own` the runtime's own handle
    /// on it ([`App::watched_store`]); the one another call began meanwhile,
    /// if one did.
    fn watch_begun(&self, key: &R::Key, own: R::Store) -> Arc<WriteWatch> {
        let mut watched = (self.watched.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = watched.iter().find(|w| &w.key == key) {
            return Arc::clone(&found.watch);
        }
        let watch = self.core.watches.watch_of(self.stores.named(key));
        let mut begun = Watched {
            key: key.clone(),
            watch: Arc::clone(&watch),
            ticking: None,
            recovering: None,
        };
        if let Some(spawn) = &self.spawn {
            let time = || Arc::clone(&self.core.seams.time);
            begun.ticking = own.lock_wait().map(|lock_wait| {
                let bound = angzarr_embedded::wedge_bound(lock_wait, self.factor);
                crate::wedged::start(Arc::clone(&watch), time(), bound, &**spawn)
            });
            let own = Observed::new(own, self.conditions.clone()).watched(Arc::clone(&watch));
            let own = Arc::new(own);
            let backoff = self.core.seams.rejoin;
            let recovering = crate::wedged::recovering(Arc::clone(&own), time(), backoff, &**spawn);
            begun.recovering = Some(recovering);
            crate::owed::resend_on(&self.core, &self.held_of(key), own, spawn);
        }
        watched.push(begun);
        watch
    }

    /// The store of `key`, observed: every write and read the kernel makes
    /// on it sets and clears the runtime's conditions ([`Observed`]).
    pub(crate) async fn observed_of(
        &self,
        key: &R::Key,
    ) -> Result<Observed<R::Store>, KernelError> {
        self.observed_store(key).await.map_err(KernelError::Store)
    }

    /// [`App::observed_of`], its store's failure as the store answered it.
    pub(crate) async fn observed_store(
        &self,
        key: &R::Key,
    ) -> Result<Observed<R::Store>, StoreError> {
        let (store, watch) = self.watched_store(key).await?;
        Ok(Observed::new(store, self.conditions.clone()).watched(watch))
    }
}

#[cfg(test)]
#[path = "open.test.rs"]
mod tests;
