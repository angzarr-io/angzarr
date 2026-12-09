//! `RemoteProjectorService`: a remote projector's push.
//! docs/design/remote-tail.md is the behaviour and `angzarr-store-remote`'s
//! tests are the contract.
//!
//! The writer's half is [`TailHub`], a [`RemoteProjector`] the kernel's
//! registry runs at its projector step (`Registry::remote_projector`): it
//! fans each committed book out to the subscribers that `Follow`ed, each
//! within its own credit, never blocking the commit. `Follow` is
//! bidirectional: the follower's opening and heartbeats go up, books come
//! down (docs/design/follow-credit.md).

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::slice::from_ref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use angzarr_bus::RemoteProjector;
use angzarr_coordinator::{Arrival, Gate, Principal, Reach, ReadOp, Served, Unauthenticated};
use angzarr_coordinator_base::{Code, Coded};
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_proto_transport_distributed::v1::DistributedReason;
use angzarr_proto_transport_tail::v1::follow_upstream::Item;
use angzarr_proto_transport_tail::v1::remote_projector_service_server::RemoteProjectorService;
use angzarr_proto_transport_tail::v1::{FollowRequest, FollowUpstream, ListStreamsRequest};
use angzarr_reads::{Invalid, Query, ReadError};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status, Streaming};

use crate::edge::{unimplemented, Presented};
use crate::opening::OpeningRefused;
use crate::{status, status_of, Edge, Queries};

/// The credit a `FollowRequest` that names none is given (capped by the
/// hub's maximum).
pub const DEFAULT_CREDIT: usize = 64;

/// One joined subscriber, as the writer sees it.
struct Subscriber {
    domains: BTreeSet<String>,
    /// Its credit's places: the books it is owed and the call's pump has not
    /// yet taken.
    tx: mpsc::Sender<EventBook>,
    /// Set when it was dropped for want of credit (its stream then ends
    /// RESOURCE_EXHAUSTED once what it was sent is read).
    dropped: Arc<AtomicBool>,
}

/// A join: the channel of the follower's credit, and the flag that says it
/// was dropped for it.
struct Joined {
    books: mpsc::Receiver<EventBook>,
    dropped: Arc<AtomicBool>,
    /// The credit the join was given: what was asked, defaulted and capped.
    credit: usize,
}

/// The subscribers of a remote projector, as the writer sees them: the
/// credit each holds, and the books pushed to them. [`TailHub::publish`] is
/// the kernel's projector step and NEVER BLOCKS: a subscriber with no credit
/// whose channel is full is dropped (its stream ends RESOURCE_EXHAUSTED
/// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`), one that disconnected is
/// forgotten; the commit is never held for either.
///
/// A subscriber's credit is the places of its channel and nothing else: a
/// book leaves it when the call's pump takes the book, and the pump takes
/// books for as long as the connection's flow control lets the follower
/// read. Nothing counts the books sent on one join. What a dropped
/// subscriber is owed is recovered by the catch-up of its next join.
pub struct TailHub {
    max_credit: NonZeroUsize,
    subscribers: Mutex<Vec<Subscriber>>,
}

impl TailHub {
    /// A hub whose subscribers may hold at most `max_credit` unsent books
    /// each (what a `FollowRequest.credit` is capped at).
    pub fn new(max_credit: NonZeroUsize) -> TailHub {
        TailHub {
            max_credit,
            subscribers: Mutex::new(Vec::new()),
        }
    }

    /// How many subscribers are joined now.
    pub fn subscribers(&self) -> usize {
        let held = self
            .subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        held.iter().filter(|s| !s.tx.is_closed()).count()
    }

    /// Join `domains` with `requested` credit (zero: the default), both
    /// capped by the hub's maximum.
    fn join(&self, domains: impl IntoIterator<Item = String>, requested: u32) -> Joined {
        let max = self.max_credit.get();
        let credit = match usize::try_from(requested).unwrap_or(usize::MAX) {
            0 => DEFAULT_CREDIT.min(max),
            asked => asked.min(max),
        };
        let (tx, rx) = mpsc::channel(credit);
        let dropped = Arc::new(AtomicBool::new(false));
        self.subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Subscriber {
                domains: domains.into_iter().collect(),
                tx,
                dropped: Arc::clone(&dropped),
            });
        Joined {
            books: rx,
            dropped,
            credit,
        }
    }
}

impl RemoteProjector for TailHub {
    fn name(&self) -> &str {
        "tail"
    }

    fn publish(&self, book: &EventBook) {
        let Some(cover) = &book.cover else {
            return;
        };
        // Held across the sends so one stream's books keep their commit
        // order; `try_send` never waits.
        let mut held = self
            .subscribers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        held.retain_mut(|subscriber| {
            if subscriber.tx.is_closed() {
                return false;
            }
            if !subscriber.domains.contains(&cover.domain) {
                return true;
            }
            if subscriber.tx.try_send(book.clone()).is_err() {
                subscriber.dropped.store(true, Ordering::SeqCst);
                return false;
            }
            true
        });
    }
}

/// A read half with a remote projector's hub beside its reads.
pub trait Tails: Queries {
    /// The hub subscribers `Follow`.
    fn tail(&self) -> &TailHub;
}

/// `reads`, served at loopback for every domain it is asked about, with
/// `hub` as the remote projector's push.
pub struct WithTail<R> {
    reads: R,
    hub: Arc<TailHub>,
}

impl<R> WithTail<R> {
    /// `reads`, followed through `hub` (which the kernel's registry also
    /// runs: `Registry::remote_projector`).
    pub fn new(reads: R, hub: Arc<TailHub>) -> WithTail<R> {
        WithTail { reads, hub }
    }
}

impl<R: Served> Served for WithTail<R> {
    fn reach(&self, domain: &str) -> Reach {
        self.reads.reach(domain)
    }
}

impl<R: Queries> Queries for WithTail<R> {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.events(query)
    }

    fn streams<'a>(
        &'a self,
        domain: Option<&'a str>,
    ) -> Option<BoxFuture<'a, Result<Vec<Cover>, ReadError>>> {
        self.reads.streams(domain)
    }
}

impl<R: Queries + MaybeSend + MaybeSync> Tails for WithTail<R> {
    fn tail(&self) -> &TailHub {
        &self.hub
    }
}

type Books =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<EventBook, Status>> + Send>>;
pub(crate) type Covers =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<Cover, Status>> + Send>>;

/// PERMISSION_DENIED: the identity is valid and may not use the operation.
fn permission_denied(denied: angzarr_coordinator::Denied) -> Status {
    status(&Coded::from_diagnostic(Code::PermissionDenied, &denied))
}

/// The streams the caller owns, of `domain` (every domain when `None`),
/// as the `ListStreams` answer.
pub(crate) async fn listed<C, R, G>(
    edge: &Edge<C, R, G>,
    presented: &Presented,
    domain: Option<&str>,
) -> Result<Response<Covers>, Status>
where
    C: Send + Sync + 'static,
    R: Queries + 'static,
    G: Gate + 'static,
{
    let session = edge.session(presented).await?;
    if !session.still_valid().await {
        return Err(status_of(&Unauthenticated.coded()));
    }
    session
        .authorize_streams(ReadOp::ListStreams, &[])
        .map_err(permission_denied)?;
    let Some(streams) = edge.coordinator.reads().streams(domain) else {
        return Err(unimplemented("list_streams"));
    };
    let mut covers = streams.await.map_err(|failure| status_of(&failure))?;
    covers.retain(|cover| {
        session
            .authorize_streams(ReadOp::ListStreams, from_ref(cover))
            .is_ok()
    });
    Ok(Response::new(Box::pin(tokio_stream::iter(
        covers.into_iter().map(Ok),
    ))))
}

/// The end of a follower that stopped reading:
/// `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`, with the args the key declares.
fn too_slow(name: &str, credit: usize) -> Status {
    status(&Coded::new(
        Code::ResourceExhausted,
        DistributedReason::SubscriberTooSlow.as_str_name(),
        [
            ("credit".to_string(), credit.to_string()),
            ("name".to_string(), name.to_string()),
        ],
    ))
}

/// What a `Follow` stream holds between books.
struct Pushed<C, R, G: Gate> {
    coordinator: Arc<angzarr_coordinator::Coordinator<C, R, G>>,
    arrival: Arrival,
    principal: Option<Principal<G::Identity>>,
    books: mpsc::Receiver<EventBook>,
    dropped: Arc<AtomicBool>,
    /// The follower's name and credit, which its drop's status names.
    name: String,
    credit: usize,
    done: bool,
}

impl<C, R, G> Pushed<C, R, G>
where
    C: Send + Sync + 'static,
    R: Tails + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    /// The next book the caller may be told, or the status that ends the
    /// stream.
    async fn next(&mut self) -> Option<Result<EventBook, Status>> {
        while !self.done {
            let Some(book) = self.books.recv().await else {
                self.done = true;
                return self
                    .dropped
                    .load(Ordering::SeqCst)
                    .then(|| Err(too_slow(&self.name, self.credit)));
            };
            let session = self
                .coordinator
                .open_as(self.arrival, self.principal.take()?);
            let valid = session.still_valid().await;
            let owned = session
                .authorize_streams(ReadOp::Follow, from_ref(book.cover.as_ref()?))
                .is_ok();
            self.principal = Some(session.into_principal());
            if !valid {
                self.done = true;
                return Some(Err(status_of(&Unauthenticated.coded())));
            }
            if owned {
                return Some(Ok(book));
            }
        }
        None
    }
}

/// Carry the pushed books to the response until the subscriber leaves, is
/// revoked, is dropped, or breaks the call's protocol (`ended`: what
/// [`listen`] refused). A subscriber that closes its upstream is not an end:
/// books keep flowing.
async fn pump<C, R, G>(
    mut pushed: Pushed<C, R, G>,
    tx: mpsc::Sender<Result<EventBook, Status>>,
    mut ended: oneshot::Receiver<Status>,
) where
    C: Send + Sync + 'static,
    R: Tails + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    let mut listening = true;
    loop {
        let item = tokio::select! {
            () = tx.closed() => return,
            refused = &mut ended, if listening => {
                match refused {
                    Ok(status) => {
                        let _ = tx.send(Err(status)).await;
                        return;
                    }
                    Err(_) => {
                        listening = false;
                        continue;
                    }
                }
            }
            item = pushed.next() => item,
        };
        let Some(item) = item else {
            return;
        };
        if tx.send(item).await.is_err() {
            return;
        }
    }
}

/// The call's opening: its first upstream item, which must be `open`.
async fn opened(upstream: &mut Streaming<FollowUpstream>) -> Result<FollowRequest, Status> {
    match upstream.message().await? {
        Some(FollowUpstream {
            item: Some(Item::Open(open)),
        }) => Ok(open),
        _ => Err(status(&OpeningRefused::NotOpen.coded())),
    }
}

/// Read what the follower sends after its opening until it half-closes or
/// leaves. A second `open` is told to the pump through `violation`, which
/// ends the call. Stops when the pump has gone (`violation` closed).
async fn listen(mut upstream: Streaming<FollowUpstream>, mut violation: oneshot::Sender<Status>) {
    loop {
        let item = tokio::select! {
            () = violation.closed() => return,
            item = upstream.message() => item,
        };
        match item {
            Ok(Some(FollowUpstream {
                item: Some(Item::Open(_)),
            })) => {
                let _ = violation.send(status(&OpeningRefused::OpenedTwice.coded()));
                return;
            }
            // A heartbeat's arrival is its whole message (notices.md §5):
            // presence reads it here.
            Ok(Some(_)) => {}
            // Half-closed or gone: books keep flowing until the pump's end.
            Ok(None) | Err(_) => return,
        }
    }
}

#[tonic::async_trait]
impl<C, R, G> RemoteProjectorService for Edge<C, R, G>
where
    C: Send + Sync + 'static,
    R: Tails + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    type FollowStream = Books;

    async fn follow(
        &self,
        request: Request<Streaming<FollowUpstream>>,
    ) -> Result<Response<Books>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        if !session.still_valid().await {
            return Err(status_of(&Unauthenticated.coded()));
        }
        session
            .authorize_streams(ReadOp::Follow, &[])
            .map_err(permission_denied)?;
        let mut upstream = request.into_inner();
        let FollowRequest {
            name,
            domains,
            credit,
            ..
        } = opened(&mut upstream).await?;
        if domains.is_empty() {
            return Err(status_of(&ReadError::from(Invalid::NoDomain)));
        }
        let Joined {
            books,
            dropped,
            credit,
        } = self.coordinator.reads().tail().join(domains, credit);
        let pushed = Pushed {
            coordinator: Arc::clone(&self.coordinator),
            arrival: presented.arrival,
            principal: Some(session.into_principal()),
            books,
            dropped,
            name,
            credit,
            done: false,
        };
        let (violation, ended) = oneshot::channel();
        tokio::spawn(listen(upstream, violation));
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(pump(pushed, tx, ended));
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }

    type ListStreamsStream = Covers;

    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<Covers>, Status> {
        let presented = Presented::of(&request)?;
        let domain = request.into_inner().domain;
        listed(self, &presented, domain.as_deref()).await
    }
}

#[cfg(test)]
#[path = "tail.test.rs"]
mod tests;
