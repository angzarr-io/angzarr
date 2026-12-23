//! What an operator does with an application's dead letters, in process:
//! listed, read, replayed and deleted, as `DlqAdminService` answers.

use angzarr_embedded::angzarr_ports::LetterId;
use angzarr_embedded::{DeadLetterStore, DlqAdminError, Sampled, StoreError};
use angzarr_proto_transport_distributed::v1::{
    DeleteDeadLetterResponse, ReplayDeadLetterResponse, StoredDeadLetter,
};

use crate::app::App;
use crate::spawn::off_worker;
use crate::stores::Stores;

/// The store that could not be opened, as the admin answers it.
fn unavailable(cause: StoreError) -> DlqAdminError {
    DlqAdminError::StoreUnavailable { cause }
}

impl<R: Stores> App<R>
where
    R::Store: DeadLetterStore,
{
    /// ListDeadLetters: at most `limit` of the letters the store of `key`
    /// keeps, in id order, those after `after` (from the first with none).
    pub async fn list_dead_letters_in(
        &self,
        key: &R::Key,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<StoredDeadLetter>, DlqAdminError> {
        let open = self.open_in(key).await.map_err(unavailable)?;
        let store = open.store.inner();
        open.kernel.list_dead_letters(store, after, limit).await
    }

    /// GetDeadLetter: letter `id` of the store of `key`, with its replays;
    /// [`DlqAdminError::NotFound`] when it keeps none of that id.
    pub async fn dead_letter_in(
        &self,
        key: &R::Key,
        id: LetterId,
    ) -> Result<StoredDeadLetter, DlqAdminError> {
        let open = self.open_in(key).await.map_err(unavailable)?;
        open.kernel.dead_letter(open.store.inner(), id).await
    }

    /// DeleteDeadLetter: letter `id` removed from the store of `key`, its
    /// handler moved past the events it holds, never handed them, and what
    /// it held released. An id with no letter is answered, never a failure.
    pub async fn delete_dead_letter_in(
        &self,
        key: &R::Key,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<DeleteDeadLetterResponse, DlqAdminError> {
        let open = self.open_in(key).await.map_err(unavailable)?;
        let call = (open.kernel).delete_dead_letter(open.store.inner(), id, sampled);
        off_worker(self.may_block, call).await
    }

    /// ReplayDeadLetter: letter `id` of the store of `key` handed to its
    /// component once more, the replay recorded beside it. One that lands
    /// releases what the letter held; one that fails again is an answer,
    /// its failure the replay's why.
    pub async fn replay_dead_letter_in(
        &self,
        key: &R::Key,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<ReplayDeadLetterResponse, DlqAdminError> {
        let open = self.open_in(key).await.map_err(unavailable)?;
        let call = (open.kernel).replay_dead_letter(open.store.inner(), id, sampled);
        off_worker(self.may_block, call).await
    }
}

/// An application of one store: every call is the store's.
impl<R: Stores<Key = ()>> App<R>
where
    R::Store: DeadLetterStore,
{
    /// [`App::list_dead_letters_in`] the one store.
    pub async fn list_dead_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<StoredDeadLetter>, DlqAdminError> {
        self.list_dead_letters_in(&(), after, limit).await
    }

    /// [`App::dead_letter_in`] the one store.
    pub async fn dead_letter(&self, id: LetterId) -> Result<StoredDeadLetter, DlqAdminError> {
        self.dead_letter_in(&(), id).await
    }

    /// [`App::delete_dead_letter_in`] the one store.
    pub async fn delete_dead_letter(
        &self,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<DeleteDeadLetterResponse, DlqAdminError> {
        self.delete_dead_letter_in(&(), id, sampled).await
    }

    /// [`App::replay_dead_letter_in`] the one store.
    pub async fn replay_dead_letter(
        &self,
        id: LetterId,
        sampled: &Sampled,
    ) -> Result<ReplayDeadLetterResponse, DlqAdminError> {
        self.replay_dead_letter_in(&(), id, sampled).await
    }
}

#[cfg(test)]
#[path = "dead_letters.test.rs"]
mod tests;
