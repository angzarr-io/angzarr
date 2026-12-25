//! What an operator asks of the dead letters (dead-letters.md, sections 6 and
//! 7), over the messages of `DeadLetterQueueService`.
//!
//! [`list_dead_letters`] answers them by pages, as the store has them.
//!
//! [`Kernel::put_back`] has the handler of each letter it is asked for given
//! what it missed on that stream, the failed event first, through the running
//! handler ([`EventHandlers`](crate::EventHandlers)), to the stream's end, as
//! whatever tells of the stream would. It answers a [`PutBack`], which tells of
//! each letter as its event ends ([`PutBack::next`]): handled, failed again and
//! why, or suspended. What became of it is read from the store: the handler's
//! position is past the event, or the letter is still there. One whose event
//! was deleted meanwhile is told as failed again, for a letter that is not
//! found. It writes nothing of its own: the handler's own step moves the
//! position, and takes the letter off with it.
//!
//! The letters are those kept as the call begins, in the order they were first
//! kept: one that a stream has only since is not put back. A caller that
//! leaves, dropping the [`PutBack`], has no further letter put back; the stream
//! of the one in hand is handled to its end (C-1159). It is an operator's act:
//! one line of the log says what it came to ([`crate::log::ACTS`]).

use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::{Mutex, PoisonError};

use angzarr_bus::event_hub::{StreamKey, Turned};
use angzarr_coordinator_base::Refusal;
use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{
    dead_letter_failure::Why, reason_args as args, AngzarrReason, ComponentKind, Cover,
    DeadLetterFailure,
};
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{
    Handled, ListDeadLettersRequest, ListDeadLettersResponse, ReplayedDeadLetter, Suspended,
};

use crate::error::cover_text;
use crate::handle::catch_up::{ended, stopped};
use crate::log;
use crate::route::spec_coded;
use crate::{
    CodedError, DeadLetterStore, EventStore, Kernel, Letter, LetterId, Sampled, Store, StoreError,
    StreamRef,
};

/// How many letters a page holds unless fewer are asked for, and at most: each
/// holds its event whole.
const PAGE: usize = 100;

/// Why a store's call failed, as any call answers it.
fn unavailable(error: StoreError) -> CodedError {
    error.coded()
}

/// The request's `field` is missing or malformed.
fn invalid(field: &str) -> CodedError {
    let field = (args::FIELD.to_string(), field.to_string());
    spec_coded(AngzarrReason::DeadLetterQueryInvalid, [field])
}

/// The stream that the request names, of no edition
/// ([`Cover::unknown_edition`]).
fn named(stream: &Cover) -> Result<StreamRef<'_>, CodedError> {
    if stream.aggregate.is_empty() {
        return Err(invalid("stream"));
    }
    if stream.unknown_edition().is_some() {
        return Err(invalid("stream.edition"));
    }
    StreamRef::try_from(stream).map_err(|_| invalid("stream"))
}

/// The page of `store`'s dead letters that `request` asks for, by id: of one
/// handler, of one stream, of both, or all.
///
/// # Errors
///
/// `ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID` for a stream, a page size or a
/// page token that cannot be, else the store's.
pub async fn list_dead_letters(
    store: &impl DeadLetterStore,
    request: &ListDeadLettersRequest,
) -> Result<ListDeadLettersResponse, CodedError> {
    let handler = Some(&*request.handler).filter(|handler| !handler.is_empty());
    let stream = request.stream.as_ref().map(named).transpose()?;
    let size = usize::try_from(request.page_size).map_err(|_| invalid("page_size"))?;
    let size = match size {
        0 => PAGE,
        size => size.min(PAGE),
    };
    let after = match &*request.page_token {
        "" => None,
        token => Some(LetterId(token.parse().map_err(|_| invalid("page_token"))?)),
    };
    // One more than the page: whether there is another.
    let letters = store.letters(handler, stream, after, size + 1).await;
    let mut letters = letters.map_err(unavailable)?;
    let more = letters.len() > size;
    letters.truncate(size);
    let last = letters.last().filter(|_| more);
    Ok(ListDeadLettersResponse {
        next_page_token: last.map(|last| last.id.0.to_string()).unwrap_or_default(),
        dead_letters: letters.into_iter().map(Into::into).collect(),
    })
}

/// One letter to put back: where its event is, and whose.
struct Named {
    id: LetterId,
    handler: String,
    kind: ComponentKind,
    stream: Cover,
    sequence: u64,
}

impl From<Letter> for Named {
    fn from(letter: Letter) -> Named {
        Named {
            id: letter.id,
            sequence: letter.event.plain_sequence(),
            handler: letter.handler,
            kind: letter.handler_kind,
            stream: letter.stream,
        }
    }
}

/// The letters of `store` that `which` names, by id.
async fn all_named(
    store: &impl DeadLetterStore,
    which: Option<&Which>,
) -> Result<VecDeque<Named>, CodedError> {
    let (handler, stream) = match which {
        Some(Which::Id(id)) => return Ok([one_named(store, *id).await?].into()),
        Some(Which::Handler(handler)) if !handler.is_empty() => (Some(&**handler), None),
        Some(Which::Stream(stream)) => (None, Some(named(stream)?)),
        _ => return Err(invalid("which")),
    };
    // By pages, so that no more than one page's events are held.
    let mut all = VecDeque::new();
    loop {
        let after = all.back().map(|last: &Named| last.id);
        let letters = store.letters(handler, stream, after, PAGE).await;
        let letters = letters.map_err(unavailable)?;
        if letters.is_empty() {
            return Ok(all);
        }
        all.extend(letters.into_iter().map(Named::from));
    }
}

/// No letter is `id`.
fn not_found(id: impl ToString) -> CodedError {
    let id = (args::ID.to_string(), id.to_string());
    spec_coded(AngzarrReason::DeadLetterNotFound, [id])
}

/// The letter `id`.
async fn one_named(store: &impl DeadLetterStore, id: i64) -> Result<Named, CodedError> {
    let missing = || not_found(id);
    let before = u64::try_from(id).ok().and_then(|id| id.checked_sub(1));
    let before = LetterId(before.ok_or_else(missing)?);
    let found = store.letters(None, None, Some(before), 1).await;
    let found = found.map_err(unavailable)?.into_iter().map(Named::from);
    let mut found = found.filter(|letter| i64::try_from(letter.id.0) == Ok(id));
    found.next().ok_or_else(missing)
}

/// What the log says a call to put back `which` was asked for.
fn asked_for(which: Option<&Which>) -> String {
    match which {
        None => "nothing".to_string(),
        Some(Which::Id(id)) => format!("dead letter {id}"),
        Some(Which::Handler(handler)) => format!("every one of {handler}"),
        Some(Which::Stream(stream)) => format!("every one on {}", cover_text(stream)),
    }
}

impl Kernel {
    /// The dead letters of `store` that `which` names, put back (see the
    /// module). Every refusal is answered here, before anything is handed.
    ///
    /// # Errors
    ///
    /// `ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID` where nothing is named,
    /// `ANGZARR_REASON_DEAD_LETTER_NOT_FOUND` for an id that no letter has,
    /// else the store's.
    pub async fn put_back<P>(
        &self,
        store: P,
        which: Option<Which>,
    ) -> Result<PutBack<P>, CodedError>
    where
        P: Deref,
        P::Target: Store + DeadLetterStore + Sized,
    {
        let mut act = log::Act::asked(log::PUT_BACK, asked_for(which.as_ref()));
        match all_named(&*store, which.as_ref()).await {
            Ok(letters) => {
                act.of(letters.len());
                Ok(PutBack {
                    kernel: self.clone(),
                    store,
                    letters,
                    following: None,
                    act,
                })
            }
            Err(refused) => {
                act.failed(&refused.key);
                Err(refused)
            }
        }
    }
}

/// A call to put back `which`, refused before a kernel was asked, `cause` the
/// store's that could not be opened: logged as every act is.
pub fn put_back_unopened(which: Option<&Which>, cause: StoreError) -> CodedError {
    let refused = unavailable(cause);
    log::Act::asked(log::PUT_BACK, asked_for(which)).failed(&refused.key);
    refused
}

/// What follows the event of a letter that `handler` went past, waited for: how
/// its turns on the later events ended.
struct Following {
    handler: String,
    /// Locked by nobody: a host shares the [`PutBack`] between threads, which a
    /// bare future is not made for.
    turned: Mutex<BoxFuture<'static, Turned>>,
}

/// Dead letters being put back ([`Kernel::put_back`]), one by one. No task runs
/// it: a letter is put back while [`PutBack::next`] is polled. Dropped, no
/// further letter is; the stream of the one in hand is handled to its end.
#[must_use = "a dead letter is put back only while `next` is polled"]
pub struct PutBack<P> {
    kernel: Kernel,
    store: P,
    /// What is left, the first the one in hand.
    letters: VecDeque<Named>,
    /// Handled with the last letter, and waited for before the next.
    following: Option<Following>,
    act: log::Act,
}

impl<P> PutBack<P>
where
    P: Deref,
    P::Target: Store + DeadLetterStore + Sized,
{
    /// What became of the next letter, once its event has ended, and what
    /// followed the last one's before; none, once each has.
    /// An error is the call's, and ends it: what the handler needs is away, or
    /// its process stops or has stopped.
    pub async fn next(&mut self) -> Option<Result<ReplayedDeadLetter, CodedError>> {
        if let Err(error) = self.followed().await {
            return Some(Err(self.ends(error)));
        }
        let Some(letter) = self.letters.front() else {
            self.act.end();
            return None;
        };
        let id = letter.id.0;
        let (outcome, following) = match self.tried(letter).await {
            Ok(tried) => tried,
            Err(error) => return Some(Err(self.ends(error))),
        };
        self.following = following;
        self.letters.pop_front();
        self.act.one(match outcome {
            Outcome::Handled(_) => "handled",
            Outcome::FailedAgain(_) => "failed_again",
            Outcome::Suspended(_) => "suspended",
        });
        Some(Ok(ReplayedDeadLetter {
            id: i64::try_from(id).unwrap_or(i64::MAX),
            outcome: Some(outcome),
        }))
    }

    /// The call ends for `error`.
    fn ends(&mut self, error: CodedError) -> CodedError {
        self.act.failed(&error.key);
        self.letters.clear();
        error
    }

    /// Wait for what follows the last letter's event. It is handled whether or
    /// not anybody waits: an event of it that fails has a letter of its own.
    async fn followed(&mut self) -> Result<(), CodedError> {
        let Some(following) = self.following.take() else {
            return Ok(());
        };
        let turned = following.turned.into_inner();
        let turned = turned.unwrap_or_else(PoisonError::into_inner).await;
        ended(&following.handler, turned).map(drop)
    }

    /// `letter`'s handler told of the event: what became of it, and what
    /// follows it, if the handler went past it.
    async fn tried(&self, letter: &Named) -> Result<(Outcome, Option<Following>), CodedError> {
        let name = &letter.handler;
        let Some(runs) = self.kernel.memory().on_tasks(name) else {
            return match self.kernel.handler_named(name) {
                Ok(()) => Err(stopped(name)),
                Err(_) => Ok((self.unknown(letter), None)),
            };
        };
        let stream = StreamKey::try_from(&letter.stream).map_err(unavailable)?;
        let mut port = self.kernel.port(&*self.store);
        let head = port.head(&letter.stream).await.map_err(unavailable)?;
        let past = letter.sequence + 1;
        // Both now: asked for once the event has ended, the later ones would
        // have a second round of tries where one of them has failed since.
        let (event, later) = (runs.tell(&stream, past), runs.tell(&stream, head));
        let reached = match ended(name, event.await)? {
            Turned::To { next } => next,
            turned => {
                // A letter that is gone by the write that moved the position
                // finds it moved.
                let kept = self.kept(letter, &stream).await?;
                let position = port.position(name, &letter.stream).await;
                let position = position.map_err(unavailable)?;
                if position < past {
                    return Ok((self.stood(letter, &turned, kept), None));
                }
                position
            }
        };
        let became = self.passed(letter, &stream, reached).await?;
        let following = Following {
            handler: name.clone(),
            turned: Mutex::new(later),
        };
        Ok((became, Some(following)))
    }

    /// `letter`, if the store has it still.
    async fn kept(&self, letter: &Named, stream: &StreamKey) -> Result<Option<Letter>, CodedError> {
        let name = Some(&*letter.handler);
        let kept = (self.store).letters(name, Some(stream.at()), None, 1).await;
        let kept = kept.map_err(unavailable)?.pop();
        // The handler may have failed on another event since.
        Ok(kept.filter(|kept| kept.id == letter.id))
    }

    /// What became of `letter`, `kept` or not, its handler not past its event
    /// once a turn ended so.
    fn stood(&self, letter: &Named, turned: &Turned, kept: Option<Letter>) -> Outcome {
        match (kept, turned) {
            // It went with its event, which was deleted meanwhile.
            (None, _) => self.gone(letter),
            (Some(_), Turned::Paused) => Outcome::Suspended(Suspended {}),
            (Some(_), Turned::Unread) => self.unknown(letter),
            (Some(kept), _) => Outcome::FailedAgain(kept.latest.into()),
        }
    }

    /// What became of `letter`, its handler at `reached`, past its event: it
    /// was handled, unless it was deleted and the handler given the delete.
    async fn passed(
        &self,
        letter: &Named,
        stream: &StreamKey,
        reached: u64,
    ) -> Result<Outcome, CodedError> {
        let past = letter.sequence + 1;
        // A delete takes every event before its own.
        let deleted = !self.has(stream, letter.sequence, past).await?
            && self.has(stream, past, reached).await?;
        Ok(match deleted {
            true => self.gone(letter),
            false => Outcome::Handled(Handled {}),
        })
    }

    /// Whether `stream` has an event from `from` on, before `to`.
    async fn has(&self, stream: &StreamKey, from: u64, to: u64) -> Result<bool, CodedError> {
        let read = EventStore::read(&*self.store, stream.at(), from, Some(to)).await;
        Ok(!read.map_err(unavailable)?.pages.is_empty())
    }

    /// The store has no such letter as `letter` any more, and its event was
    /// not handled.
    fn gone(&self, letter: &Named) -> Outcome {
        self.failed(&not_found(letter.id.0))
    }

    /// No running handler takes `letter`'s event.
    fn unknown(&self, letter: &Named) -> Outcome {
        let kind = letter.kind.as_str_name().to_string();
        let args = [
            (args::COMPONENT.to_string(), letter.handler.clone()),
            (args::COMPONENT_KIND.to_string(), kind),
        ];
        self.failed(&spec_coded(AngzarrReason::DeadLetterReceiverUnknown, args))
    }

    /// It failed again, now, for `error`.
    fn failed(&self, error: &CodedError) -> Outcome {
        Outcome::FailedAgain(DeadLetterFailure {
            at: Some(Sampled::at(self.kernel.time()).now),
            why: Some(Why::Reason(error.diagnostic())),
        })
    }
}

#[cfg(test)]
#[path = "dead_letters.test.rs"]
mod tests;
