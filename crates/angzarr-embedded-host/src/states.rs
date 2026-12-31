//! What an application reads of its aggregates' states, and decides from
//! them: a stream loaded ([`App::load`]) or its events read ([`App::read_stream`]), a command shaped from the state it
//! is decided on ([`App::handle_shaped`]), and every stream folded
//! ([`App::fold_digest`]).

use std::convert::Infallible;

use angzarr_embedded::markup::AggregateRoot;
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{
    decode_events, Aggregate, Answer, Envelope, Failure, Folded, KernelError, Payload, Stream,
};
use angzarr_proto::unreachable::Logic;

use crate::app::{unopened, App};
use crate::spawn::off_worker;
use crate::stores::Stores;

impl<R: Stores> App<R> {
    /// The `D` stream `stream` in the store of `key` as a command to it
    /// finds it, and its head: its newest usable snapshot, then its events
    /// after it, upcast. A stream with no events is `D`'s fresh state at
    /// head 0; a cover of another aggregate is
    /// [`KernelError::WrongAggregate`].
    pub async fn load_in<D: Aggregate>(
        &self,
        key: &R::Key,
        stream: &Cover,
    ) -> Result<(Stream<D>, u64), KernelError> {
        let open = self.open_in(key, Some(Logic::Aggregate(D::NAME))).await?;
        let call = open.kernel.load(&*open.store, stream);
        off_worker(self.may_block, call).await
    }

    /// Every event of the stream that `root` names, in the store of `key`, each of
    /// its aggregate's own type, with where and when it was recorded
    /// ([`App::events_in`]). A stream that nobody wrote to, or that is deleted, has
    /// none.
    ///
    /// # Errors
    ///
    /// An event that cannot be read: it is never left out.
    pub async fn read_stream_in<A: AggregateRoot>(
        &self,
        key: &R::Key,
        root: &A,
    ) -> Result<Vec<Envelope<A::Event>>, KernelError> {
        let stream = root.stream();
        decode_events(&stream, &self.events_in(key, &stream).await?)
    }

    /// The command `command_id`, shaped from the state of the `D` stream `stream` in the
    /// store of `key`, sent at the head it was shaped from: `shape` is
    /// handed the state and answers the payload to send, if any, and a value
    /// that comes back beside the answer (`None`: nothing was sent). When
    /// the stream moved meanwhile, it is loaded and shaped again, up to the
    /// race re-run cap: never decided on a state `shape` did not see.
    pub async fn handle_shaped_in<D: Aggregate, P: Payload, T>(
        &self,
        key: &R::Key,
        stream: &Cover,
        command_id: Uuid,
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Infallible>> {
        let open = self
            .open_in(key, Some(Logic::Aggregate(D::NAME)))
            .await
            .map_err(unopened)?;
        let (store, now) = (&*open.store, self.now());
        let call = (open.kernel).handle_shaped::<D, _, P, T>(store, stream, command_id, now, shape);
        off_worker(self.may_block, call).await
    }

    /// Every stream of `D` with events of its own in the store of `key`,
    /// folded: its head, and its state as the snapshot it
    /// offers. What two builds compare after a store has crossed a schema.
    pub async fn fold_digest_in<D: Aggregate>(
        &self,
        key: &R::Key,
    ) -> Result<Vec<Folded>, KernelError> {
        let open = self.open_in(key, Some(Logic::Aggregate(D::NAME))).await?;
        let call = open.kernel.fold_digest::<D, _>(&*open.store);
        off_worker(self.may_block, call).await
    }
}

/// An application of one store: every call is the store's.
impl<R: Stores<Key = ()>> App<R> {
    /// [`App::load_in`] the one store.
    pub async fn load<D: Aggregate>(
        &self,
        stream: &Cover,
    ) -> Result<(Stream<D>, u64), KernelError> {
        self.load_in(&(), stream).await
    }

    /// [`App::read_stream_in`] the one store.
    pub async fn read_stream<A: AggregateRoot>(
        &self,
        root: &A,
    ) -> Result<Vec<Envelope<A::Event>>, KernelError> {
        self.read_stream_in(&(), root).await
    }

    /// [`App::handle_shaped_in`] the one store.
    pub async fn handle_shaped<D: Aggregate, P: Payload, T>(
        &self,
        stream: &Cover,
        command_id: Uuid,
        shape: impl FnMut(&D::State) -> (Option<P>, T),
    ) -> Result<(Option<Answer>, T), Failure<Infallible>> {
        self.handle_shaped_in::<D, P, T>(&(), stream, command_id, shape)
            .await
    }

    /// [`App::fold_digest_in`] the one store.
    pub async fn fold_digest<D: Aggregate>(&self) -> Result<Vec<Folded>, KernelError> {
        self.fold_digest_in::<D>(&()).await
    }
}

#[cfg(test)]
#[path = "states.test.rs"]
mod tests;
