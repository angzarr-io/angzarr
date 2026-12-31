//! The state cache (decision 14.166; angzarr-project's `pipeline.md` §4): the
//! latest state of the aggregate streams a runtime handled lately, held in
//! memory in snapshot form, so the next step on a stream reads only the events
//! after it, never the stream from its start, and never the store's snapshot.
//!
//! - **What it holds.** A stream's state as a [`Snapshot`] (state, the
//!   sequence of the last event folded in, the program version), the form
//!   the store keeps one in ("snapshots are this state"): one mechanism,
//!   the aggregate's (the coordinator's load), reused, so a cached
//!   state is offered under the same checks a stored snapshot is (its
//!   state type and program version, snapshots.md §3, §4; one at or past the
//!   stream's head is dropped and the stream read from its start). A
//!   projector's state is never cached: a projector owns its own.
//! - **When it fills.** On demand only, never warmed at a start: a load
//!   keeps the snapshot it read from the store, and a step that commits
//!   keeps the state its answer carries, whether or not the snapshot
//!   policy stores it ([`crate::SnapshotPolicy`]).
//! - **Its budget.** A byte budget the host sets ([`StateCache::new`]):
//!   each entry counts its snapshot's encoded length and its key's.
//!   Past the budget, the entries least recently used go first; an entry
//!   larger than the whole budget is not kept. A budget of 0 keeps
//!   nothing.
//! - **Deletes.** A deleted stream's state goes from it, and a call that began before the
//!   delete puts none back ([`StateCache::deleted`]): it may hold what the delete took.
//! - **Per store.** A stream's key is its cover within one store: an
//!   application over several stores gives each its own view of one
//!   budget ([`StateCache::for_store`]), so two stores' streams of the
//!   same cover never meet.
//!
//! It is a cache: what it holds is what some step committed or the store
//! held, and the events after it are always read from the store, so a
//! write another process made is folded in, never missed. It needs no
//! runtime (std's `Mutex`), so it builds for `wasm32-unknown-unknown`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use angzarr_proto::v1::{Cover, Snapshot};
use prost::Message as _;

/// The latest states of the streams a runtime handled lately, in snapshot
/// form, within a byte budget, least recently used first out. Cloneable:
/// every clone, and every store's view of it ([`StateCache::for_store`]),
/// shares the one budget.
#[derive(Clone)]
pub struct StateCache {
    lru: Arc<Mutex<Lru>>,
    /// The store this view keys its streams within.
    store: Arc<str>,
}

impl std::fmt::Debug for StateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lru = self.locked();
        f.debug_struct("StateCache")
            .field("store", &self.store)
            .field("budget", &lru.budget)
            .field("used", &lru.used)
            .field("held", &lru.entries.len())
            .finish()
    }
}

/// A stream's key: its store, aggregate, root and edition.
type Key = (Arc<str>, String, Vec<u8>, Option<String>);

/// One stream's state, as last used.
struct Entry {
    snapshot: Snapshot,
    /// The sequence of the stream's snapshot in the store, if it has one:
    /// what the snapshot policy counts from.
    stored: Option<u64>,
    bytes: usize,
    used: u64,
}

struct Lru {
    budget: usize,
    used: usize,
    /// The use counter: each get and put takes the next.
    clock: u64,
    /// How many deletes it was told of.
    deletes: u64,
    entries: HashMap<Key, Entry>,
    /// The entries by their last use, oldest first.
    order: BTreeMap<u64, Key>,
}

impl StateCache {
    /// An empty cache holding at most `budget` bytes, for one store.
    pub fn new(budget: usize) -> StateCache {
        let lru = Lru {
            budget,
            used: 0,
            clock: 0,
            deletes: 0,
            entries: HashMap::new(),
            order: BTreeMap::new(),
        };
        StateCache {
            lru: Arc::new(Mutex::new(lru)),
            store: Arc::from(""),
        }
    }

    /// This cache's view for the store named `store`: its streams keyed
    /// within that store, the budget shared.
    pub fn for_store(&self, store: &str) -> StateCache {
        StateCache {
            lru: Arc::clone(&self.lru),
            store: Arc::from(store),
        }
    }

    /// The byte budget.
    pub fn budget(&self) -> usize {
        self.locked().budget
    }

    /// The bytes held now, every store's.
    pub fn used(&self) -> usize {
        self.locked().used
    }

    /// How many streams' states are held now, every store's.
    pub fn held(&self) -> usize {
        self.locked().entries.len()
    }

    /// `stream`'s state, if held, and the sequence of its stored snapshot, if
    /// it has one: used now.
    pub(crate) fn get(&self, stream: &Cover) -> Option<(Snapshot, Option<u64>)> {
        let key = self.key(stream);
        let mut lru = self.locked();
        let used = lru.tick();
        let entry = lru.entries.get_mut(&key)?;
        let was = std::mem::replace(&mut entry.used, used);
        let held = (entry.snapshot.clone(), entry.stored);
        lru.order.remove(&was);
        lru.order.insert(used, key);
        Some(held)
    }

    /// What a call that begins to read a stream now gives [`StateCache::put`].
    pub(crate) fn began(&self) -> u64 {
        self.locked().deletes
    }

    /// `snapshot` held as `stream`'s state, its stored one at `stored`, over
    /// any it held, unless one it holds is later; the least recently used
    /// dropped until it fits. Not where any stream was deleted since the call `began`:
    /// which one it was is not kept, and a state that is not here is read again.
    pub(crate) fn put(&self, stream: &Cover, snapshot: &Snapshot, stored: Option<u64>, began: u64) {
        let key = self.key(stream);
        let bytes = snapshot.encoded_len() + key_bytes(&key);
        let mut lru = self.locked();
        let later = (lru.entries.get(&key))
            .is_some_and(|held| held.snapshot.plain_sequence() > snapshot.plain_sequence());
        if later || lru.deletes != began {
            return;
        }
        lru.remove(&key);
        if bytes > lru.budget {
            return;
        }
        while lru.used + bytes > lru.budget {
            let Some((_, oldest)) = lru.order.pop_first() else {
                break;
            };
            lru.remove(&oldest);
        }
        let used = lru.tick();
        lru.used += bytes;
        lru.order.insert(used, key.clone());
        let entry = Entry {
            snapshot: snapshot.clone(),
            stored,
            bytes,
            used,
        };
        lru.entries.insert(key, entry);
    }

    /// `stream`'s state dropped: it claims events the stream does not
    /// hold.
    pub(crate) fn forget(&self, stream: &Cover) {
        let key = self.key(stream);
        self.locked().remove(&key);
    }

    /// `stream` is deleted: its state is dropped, and none that a call under way has
    /// read is kept.
    pub(crate) fn deleted(&self, stream: &Cover) {
        let key = self.key(stream);
        let mut lru = self.locked();
        lru.remove(&key);
        lru.deletes += 1;
    }

    fn key(&self, stream: &Cover) -> Key {
        let root = stream.root.as_ref().map(|root| root.value.to_vec());
        (
            Arc::clone(&self.store),
            stream.aggregate.clone(),
            root.unwrap_or_default(),
            stream.edition.clone().filter(|e| !e.is_empty()),
        )
    }

    fn locked(&self) -> MutexGuard<'_, Lru> {
        self.lru.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Lru {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn remove(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.used -= entry.bytes;
            self.order.remove(&entry.used);
        }
    }
}

/// What `key` counts toward the budget.
fn key_bytes(key: &Key) -> usize {
    key.0.len() + key.1.len() + key.2.len() + key.3.as_ref().map_or(0, String::len)
}

#[cfg(test)]
#[path = "state_cache.test.rs"]
mod tests;
