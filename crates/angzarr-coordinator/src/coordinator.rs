//! [`Coordinator`]: the commands, the reads and the gate, composed; and
//! [`Session`], one identified caller's requests through it.
//!
//! Every request is evaluated in one order: identify; the operation is
//! allowed (the principal's [`Allowlist`](crate::Allowlist)); reach admits
//! every aggregate named; the gate owns every stream named; stamp; handle. Any
//! failure after identify is [`Denied`]: the audit sink gets the real reason,
//! and the caller is answered as [`Denied::answered`] says: a caller not
//! allowed the request (its operation, its body or type, a stream it names)
//! PERMISSION_DENIED naming the operation
//! ([`PermissionDenied`](crate::PermissionDenied), decision 14.143; the
//! owner's ruling 2026-12-10, everywhere), an aggregate not served as far as
//! the request arrived from exactly as the endpoint answers an aggregate it
//! does not serve. A bad credential ([`Unauthenticated`]) is shown, and,
//! once the gate has admitted it, a malformed input
//! ([`NoProvenance`](crate::NoProvenance)).

use std::sync::Arc;

use angzarr_coordinator_base::CodedError;
use angzarr_proto::v1::Cover;

use crate::{
    Allowlist, Arrival, AuditSink, Credential, Denied, Gate, Principal, ReadOp, Served,
    Unauthenticated,
};

/// The commands, the reads and the gate. `C` and `R` are the halves
/// ([`NoCommands`](crate::NoCommands) and [`NoReads`](crate::NoReads) where
/// one is absent, so the absence is in the type).
pub struct Coordinator<C, R, G: Gate> {
    commands: C,
    reads: R,
    gate: G,
    audit: Option<Arc<dyn AuditSink<G::Identity>>>,
}

impl<C, R, G: Gate> Coordinator<C, R, G> {
    /// `commands` and `reads` behind `gate`, with no audit sink.
    pub fn new(commands: C, reads: R, gate: G) -> Coordinator<C, R, G> {
        Coordinator {
            commands,
            reads,
            gate,
            audit: None,
        }
    }

    /// Real denial reasons go to `sink`.
    pub fn with_audit(mut self, sink: Arc<dyn AuditSink<G::Identity>>) -> Coordinator<C, R, G> {
        self.audit = Some(sink);
        self
    }

    /// The command half.
    pub fn commands(&self) -> &C {
        &self.commands
    }

    /// The read half.
    pub fn reads(&self) -> &R {
        &self.reads
    }

    /// The gate.
    pub fn gate(&self) -> &G {
        &self.gate
    }

    /// Identify the caller from what it presented, and open a [`Session`]
    /// for it; a missing, stale or revoked credential is [`Unauthenticated`].
    pub async fn open(
        &self,
        arrival: Arrival,
        credential: Option<&Credential>,
    ) -> Result<Session<'_, C, R, G>, Unauthenticated> {
        match self.gate.identify(arrival, credential).await {
            Ok(principal) => Ok(self.open_as(arrival, principal)),
            Err(unauthenticated) => {
                if let Some(sink) = &self.audit {
                    sink.unauthenticated(arrival);
                }
                Err(unauthenticated)
            }
        }
    }

    /// A [`Session`] for a principal the caller already holds, with no
    /// credential to present (an in-process frontend that identified its
    /// caller itself): every check after identify applies as it does to a
    /// caller identified by `open`.
    pub fn open_as(
        &self,
        arrival: Arrival,
        principal: Principal<G::Identity>,
    ) -> Session<'_, C, R, G> {
        Session {
            coordinator: self,
            arrival,
            principal,
        }
    }
}

/// One identified caller's requests, from one arrival, through the gate.
pub struct Session<'a, C, R, G: Gate> {
    coordinator: &'a Coordinator<C, R, G>,
    arrival: Arrival,
    principal: Principal<G::Identity>,
}

impl<C, R, G: Gate> Session<'_, C, R, G> {
    /// Who this session is.
    pub fn principal(&self) -> &Principal<G::Identity> {
        &self.principal
    }

    /// Where its requests arrive from.
    pub fn arrival(&self) -> Arrival {
        self.arrival
    }

    /// The principal, the session given up: for a caller that carries an
    /// identified caller past the session's borrow (a long-lived
    /// subscription, served on a task of its own, opens it again with
    /// [`Coordinator::open_as`] and the same arrival).
    pub fn into_principal(self) -> Principal<G::Identity> {
        self.principal
    }

    /// Whether the gate still holds this identity good: what a long-lived
    /// session asks before each request, and a subscription every few
    /// wakes.
    pub async fn still_valid(&self) -> bool {
        self.coordinator
            .gate
            .still_valid(self.principal.identity())
            .await
    }

    /// The caller still good ([`still_valid`](Session::still_valid)), or its
    /// refusal: UNAUTHENTICATED, shown, and told to the audit sink. Every
    /// command and reading call asks it first; an edge that reads by
    /// itself (a subscription) asks it before anything else.
    pub async fn ensure_valid(&self) -> Result<(), CodedError> {
        if self.still_valid().await {
            Ok(())
        } else {
            Err(self.revoked().coded())
        }
    }

    /// The real reason `denied` goes to the audit sink, and back, for the
    /// caller to be answered as [`Denied::answered`] says.
    pub(crate) fn refuse(&self, denied: Denied) -> Denied {
        if let Some(sink) = &self.coordinator.audit {
            sink.denied(self.principal.identity(), self.arrival, &denied);
        }
        denied
    }

    /// A revoked identity: audited, and shown as it is.
    fn revoked(&self) -> Unauthenticated {
        if let Some(sink) = &self.coordinator.audit {
            sink.unauthenticated(self.arrival);
        }
        Unauthenticated
    }

    /// Whether the gate owns the stream `cover` names.
    pub(crate) fn owns(&self, cover: &Cover) -> bool {
        self.coordinator.gate.owns(self.principal.identity(), cover)
    }

    /// The principal's allowlist.
    pub(crate) fn allowlist(&self) -> &Allowlist {
        self.principal.allowlist()
    }
}

impl<C, R: Served, G: Gate> Session<'_, C, R, G> {
    /// Whether the read operation `op` may be used on every stream `covers`
    /// names, or the [`Denied`] for the first step that fails, audited: the
    /// operation is allowed; reach admits every cover's aggregate; the gate
    /// owns EVERY cover. All or nothing: one cover refused refuses the
    /// request, so nothing is ever answered for the others.
    pub fn authorize_streams(&self, op: ReadOp, covers: &[Cover]) -> Result<(), Denied> {
        self.judge_streams(op, covers)
            .map_err(|denied| self.refuse(denied))
    }

    /// [`authorize_streams`](Session::authorize_streams) as its caller is
    /// answered ([`Denied::answered`]): `true`, the read goes on; `false`,
    /// a stream is beyond the arrival's reach, and is answered as an absent
    /// one; a caller not allowed it is PERMISSION_DENIED naming `op`.
    pub fn may_read(&self, op: ReadOp, covers: &[Cover]) -> Result<bool, CodedError> {
        match self.authorize_streams(op, covers) {
            Ok(()) => Ok(true),
            Err(denied) => match denied.answered(op.as_str()) {
                Some(permission) => Err(permission.coded()),
                None => Ok(false),
            },
        }
    }

    /// Whether `cover`'s stream stays in a listing for `op` (ListStreams,
    /// the streams an aggregate subscription is sent, the streams a root-less
    /// read by correlation finds): what
    /// [`authorize_streams`](Session::authorize_streams) would allow of a
    /// request naming it alone, and nothing told to the audit sink. A
    /// listing is a filter, not a request: a stream it leaves out was never
    /// asked for, so its caller was refused nothing.
    pub fn may_see(&self, op: ReadOp, cover: &Cover) -> bool {
        self.judge_streams(op, std::slice::from_ref(cover)).is_ok()
    }

    /// [`authorize_streams`](Session::authorize_streams)'s checks, in its
    /// order, told to no one.
    fn judge_streams(&self, op: ReadOp, covers: &[Cover]) -> Result<(), Denied> {
        self.allowlist().permits_read(op)?;
        for cover in covers {
            self.coordinator
                .reads
                .exposure()
                .admits(&cover.aggregate, self.arrival)
                .map_err(Denied::NotExposed)?;
        }
        match covers.iter().find(|cover| !self.owns(cover)) {
            Some(cover) => Err(Denied::NotOwner {
                aggregate: cover.aggregate.clone(),
            }),
            None => Ok(()),
        }
    }
}

#[cfg(feature = "reads")]
mod reads {
    use std::slice::from_ref;

    use angzarr_coordinator_base::{CodedError, Refusal};
    use angzarr_proto::v1::{Cover, EventBook, Sequence};
    use angzarr_reads::Query;

    use super::Session;
    use crate::{Gate, Queries, ReadOp};

    impl<C, R: Queries, G: Gate> Session<'_, C, R, G> {
        /// The books of `query`, through the gate. A query naming a stream
        /// (a root) is asked of the gate as a whole: a stream the caller
        /// may not read is PERMISSION_DENIED, one beyond the arrival's
        /// reach is answered as one with no events, empty at 0. A query
        /// naming none (a read by correlation) names no stream, so the
        /// operation alone is asked, and only the books of the streams the
        /// caller may see ([`Session::may_see`]) are answered.
        pub async fn events(&self, query: &Query) -> Result<Vec<EventBook>, CodedError> {
            self.ensure_valid().await?;
            if query.cover.root.is_none() {
                return self.events_of_no_stream(query).await;
            }
            if self.may_read(ReadOp::Events, from_ref(&query.cover))? {
                return self.books(query).await;
            }
            Ok(vec![EventBook {
                cover: Some(query.cover.clone()),
                next_sequence: Some(Sequence::at(0)),
                ..EventBook::default()
            }])
        }

        /// Every stream of `aggregate` (of every aggregate when `None`) the
        /// caller may list, each with its head. A stream is a filter, so a
        /// caller that owns none is answered no stream; one that may not
        /// list at all is PERMISSION_DENIED.
        pub async fn streams(
            &self,
            aggregate: Option<&str>,
        ) -> Result<Vec<(Cover, u64)>, CodedError> {
            self.ensure_valid().await?;
            if !self.may_read(ReadOp::ListStreams, &[])? {
                return Ok(Vec::new());
            }
            let streams = self.coordinator.reads.streams(aggregate).await;
            let mut streams = streams.map_err(|failure| failure.coded())?;
            streams.retain(|(cover, _)| self.may_see(ReadOp::ListStreams, cover));
            Ok(streams)
        }

        async fn events_of_no_stream(&self, query: &Query) -> Result<Vec<EventBook>, CodedError> {
            if !self.may_read(ReadOp::Events, &[])? {
                return Ok(Vec::new());
            }
            let mut books = self.books(query).await?;
            books.retain(|book| {
                let cover = book.cover.as_ref();
                cover.is_some_and(|cover| self.may_see(ReadOp::Events, cover))
            });
            Ok(books)
        }

        async fn books(&self, query: &Query) -> Result<Vec<EventBook>, CodedError> {
            let books = self.coordinator.reads.events(query).await;
            books.map_err(|failure| failure.coded())
        }
    }
}

#[cfg(feature = "commands")]
mod commands {
    use angzarr_coordinator_base::{Answer, Answered};
    use angzarr_proto::v1::{CommandBook, Cover, ReferenceBook};

    use super::Session;
    use crate::{AdminOp, Commands, Denied, Gate, NoProvenance, PermissionDenied, Served, Synced};

    impl<C: Commands + Served, R, G: Gate> Session<'_, C, R, G> {
        /// DECISION: the command, through the gate, to the endpoint's
        /// `handle`.
        pub async fn handle(&self, book: CommandBook) -> Result<Answer, C::Failure> {
            let book = self.admit("handle", book).await?;
            self.coordinator.commands.handle(book).await
        }

        /// ASYNC: as `handle`, to the endpoint's `handle_async`.
        pub async fn handle_async(&self, book: CommandBook) -> Result<(), C::Failure> {
            let book = self.admit("handle_async", book).await?;
            self.coordinator.commands.handle_async(book).await
        }

        /// SIMPLE: as `handle`, to the endpoint's `handle_sync`.
        pub async fn handle_sync(
            &self,
            book: CommandBook,
            projectors: Vec<String>,
        ) -> Result<Answer<Synced>, C::Failure> {
            let book = self.admit("handle_sync", book).await?;
            self.coordinator
                .commands
                .handle_sync(book, projectors)
                .await
        }

        /// The fact, through the gate, to the endpoint's `record`.
        pub async fn record(&self, book: ReferenceBook) -> Result<Answered, C::Failure> {
            let book = self.admit_fact("record", book).await?;
            self.coordinator.commands.record(book).await
        }

        /// As `record`, to the endpoint's `record_sync`.
        pub async fn record_sync(
            &self,
            book: ReferenceBook,
            projectors: Vec<String>,
        ) -> Result<Synced, C::Failure> {
            let book = self.admit_fact("record_sync", book).await?;
            self.coordinator
                .commands
                .record_sync(book, projectors)
                .await
        }

        /// `EndEdition`: an administration the principal's allowlist must
        /// list. Refused, it is PERMISSION_DENIED with the operation (the
        /// real reason audited; decision 14.143), and nothing is written.
        pub async fn end_edition(&self, name: String) -> Result<(), C::Failure> {
            self.ensure_valid().await?;
            if let Err(denied) = self.allowlist().permits_admin(AdminOp::EndEdition) {
                self.refuse(denied);
                return Err(PermissionDenied {
                    operation: AdminOp::EndEdition.as_str(),
                }
                .coded()
                .into());
            }
            self.coordinator.commands.end_edition(name).await
        }

        /// The gate's order for a command sent by `operation`: still
        /// valid; the body allowed; reach; ownership; stamp; the stamped
        /// book checked again; then its provenance (malformed, shown: the
        /// gate admitted the aggregate).
        async fn admit(
            &self,
            operation: &'static str,
            book: CommandBook,
        ) -> Result<CommandBook, C::Failure> {
            self.ensure_valid().await?;
            let aggregate = aggregate_of(book.cover.as_ref());
            let check = |book: &CommandBook| {
                self.allowlist()
                    .permits(book)
                    .and_then(|()| self.check_cover(book.cover.as_ref()))
                    .map_err(|denied| self.unserved(operation, &aggregate, denied))
            };
            check(&book)?;
            let stamped = self.coordinator.gate.stamp(self.principal.identity(), book);
            check(&stamped)?;
            NoProvenance::check_command(&stamped).map_err(|malformed| malformed.coded())?;
            Ok(stamped)
        }

        /// The gate's order for a fact, as [`admit`](Session::admit) a
        /// command's.
        async fn admit_fact(
            &self,
            operation: &'static str,
            book: ReferenceBook,
        ) -> Result<ReferenceBook, C::Failure> {
            self.ensure_valid().await?;
            let aggregate = aggregate_of(book.cover.as_ref());
            let check = |book: &ReferenceBook| {
                self.allowlist()
                    .permits_fact(book)
                    .and_then(|()| self.check_cover(book.cover.as_ref()))
                    .map_err(|denied| self.unserved(operation, &aggregate, denied))
            };
            check(&book)?;
            let stamped = self
                .coordinator
                .gate
                .stamp_fact(self.principal.identity(), book);
            check(&stamped)?;
            NoProvenance::check_fact(&stamped).map_err(|malformed| malformed.coded())?;
            Ok(stamped)
        }

        /// Reach admits the cover's aggregate, and the gate owns its stream.
        fn check_cover(&self, cover: Option<&Cover>) -> Result<(), Denied> {
            let cover = cover.cloned().unwrap_or_default();
            self.coordinator
                .commands
                .exposure()
                .admits(&cover.aggregate, self.arrival)
                .map_err(Denied::NotExposed)?;
            if self.owns(&cover) {
                Ok(())
            } else {
                Err(Denied::NotOwner {
                    aggregate: cover.aggregate,
                })
            }
        }

        /// `denied` audited, and the caller of `operation` answered as
        /// [`Denied::answered`] says: PERMISSION_DENIED, or, for an
        /// aggregate not served where the request arrived from, as the
        /// endpoint answers an aggregate it does not serve.
        fn unserved(&self, operation: &'static str, aggregate: &str, denied: Denied) -> C::Failure {
            match self.refuse(denied).answered(operation) {
                Some(permission) => permission.coded().into(),
                None => self.coordinator.commands.unknown_aggregate(aggregate),
            }
        }
    }

    /// The aggregate a cover names; none is the empty aggregate.
    fn aggregate_of(cover: Option<&Cover>) -> String {
        cover
            .map(|cover| cover.aggregate.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;

#[cfg(all(test, feature = "commands"))]
#[path = "session.test.rs"]
mod session_tests;
