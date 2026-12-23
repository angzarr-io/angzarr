use std::sync::Mutex;

use angzarr_coordinator_base::CodedError;
use angzarr_proto::v1::Sequence;
use angzarr_reads::Select;

use super::*;
use crate::support::{arc, block_on, cover, served, Sink, TestGate};
use crate::{
    Allowlist, Arrival, Coordinator, PermissionDenied, Principal, ReadOp, Session, Unauthenticated,
};

type Reading<'a> = Session<'a, (), Shelf, TestGate>;

/// A read half holding a stream of `table` and of `lobby` for each of roots
/// 1, 2 and 3, each at head 4, that notes every read asked of it.
struct Shelf {
    exposure: Exposure,
    asked: Mutex<Vec<&'static str>>,
}

impl Shelf {
    fn covers() -> Vec<Cover> {
        let of = |aggregate| (1..=3).map(move |root| cover(aggregate, root));
        of("table").chain(of("lobby")).collect()
    }

    fn ask(&self, read: &'static str) {
        self.asked.lock().unwrap().push(read);
    }
}

impl Served for Shelf {
    fn exposure(&self) -> &Exposure {
        &self.exposure
    }
}

/// `cover`'s stream as the shelf answers it: no pages, at head 4.
fn held(cover: Cover) -> EventBook {
    EventBook {
        cover: Some(cover),
        next_sequence: Some(Sequence::at(4)),
        ..EventBook::default()
    }
}

impl Queries for Shelf {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.ask("events");
        let mut covers = Shelf::covers();
        if query.cover.root.is_some() {
            covers.retain(|cover| *cover == query.cover);
        }
        Box::pin(async move { Ok(covers.into_iter().map(held).collect()) })
    }

    fn streams<'a>(
        &'a self,
        _aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.ask("streams");
        Box::pin(async {
            Ok(Shelf::covers()
                .into_iter()
                .map(|cover| (cover, 4))
                .collect())
        })
    }

    fn edition_known<'a>(&'a self, _name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.ask("edition_known");
        Box::pin(async { Ok(true) })
    }
}

fn coordinator() -> (Coordinator<(), Shelf, TestGate>, std::sync::Arc<Sink>) {
    let sink = arc(Sink::default());
    let shelf = Shelf {
        exposure: served(),
        asked: Mutex::default(),
    };
    let coordinator = Coordinator::new((), shelf, TestGate::new()).with_audit(sink.clone());
    (coordinator, sink)
}

/// The agent that owns roots 1 and 2, arrived from `arrival`, allowed every
/// read, or none.
fn reader(
    coordinator: &Coordinator<(), Shelf, TestGate>,
    arrival: Arrival,
    allowed: bool,
) -> Reading<'_> {
    let agent = coordinator.gate().principal("tok-both").identity().clone();
    let allowlist = match allowed {
        true => Allowlist::none()
            .read(ReadOp::Events)
            .read(ReadOp::ListStreams)
            .read(ReadOp::Subscribe),
        false => Allowlist::none(),
    };
    coordinator.open_as(arrival, Principal::new(agent, allowlist))
}

/// Every event of `cover`'s stream, or, naming no root, of every stream.
fn all_of(cover: Cover) -> Query {
    Query {
        cover,
        select: Select::All,
        correlation: None,
    }
}

/// A read that names no stream.
fn of_no_stream() -> Query {
    all_of(Cover::default())
}

/// Whether `session` may follow `stream`, asked as a subscription is: the
/// caller still good, then the stream.
fn follow(session: &Reading<'_>, stream: Cover) -> Result<bool, CodedError> {
    block_on(session.ensure_valid())?;
    session.may_read(ReadOp::Subscribe, &[stream])
}

/// What each reading call of `session` answers of `table`'s stream `root`:
/// a read by root, a read naming none, a listing, and a subscription.
fn every_read(session: &Reading<'_>, root: u8) -> [Result<(), CodedError>; 4] {
    let stream = cover("table", root);
    [
        block_on(session.events(&all_of(stream.clone()))).map(drop),
        block_on(session.events(&of_no_stream())).map(drop),
        block_on(session.streams(None)).map(drop),
        follow(session, stream).map(drop),
    ]
}

/// Why: an edge that reads through a session must not be able to forget
/// that a caller can be revoked while it is held: every reading call asks,
/// as every command call does, reads nothing for a revoked one, and tells
/// the audit log.
#[test]
fn a_revoked_caller_reads_nothing_and_is_audited() {
    let (coordinator, sink) = coordinator();
    let session = reader(&coordinator, Arrival::Loopback, true);
    assert_eq!(every_read(&session, 1), [Ok(()), Ok(()), Ok(()), Ok(())]);
    assert_eq!(*sink.unauthenticated.lock().unwrap(), []);
    coordinator.reads().asked.lock().unwrap().clear();

    coordinator.gate().revoke("tok-both");
    let refused = || Err(Unauthenticated.coded());
    assert_eq!(
        every_read(&session, 1),
        [refused(), refused(), refused(), refused()]
    );
    assert_eq!(coordinator.reads().asked.lock().unwrap().len(), 0);
    assert_eq!(
        *sink.unauthenticated.lock().unwrap(),
        [Arrival::Loopback; 4]
    );
}

/// Why: a caller not allowed a read is told so (decision 14.143), by the
/// operation and nothing more, whatever the edge; never answered as if
/// there were nothing to read.
#[test]
fn a_caller_not_allowed_a_read_is_denied_by_operation() {
    let (coordinator, _sink) = coordinator();
    let denied = |op: ReadOp| {
        Err(PermissionDenied {
            operation: op.as_str(),
        }
        .coded())
    };
    let unallowed = reader(&coordinator, Arrival::Loopback, false);
    let [events, list, follow] =
        [ReadOp::Events, ReadOp::ListStreams, ReadOp::Subscribe].map(denied);
    assert_eq!(
        every_read(&unallowed, 1),
        [events.clone(), events.clone(), list, follow.clone()]
    );
    // Root 3 is another's: refused where the read names it.
    let stranger = reader(&coordinator, Arrival::Loopback, true);
    assert_eq!(every_read(&stranger, 3), [events, Ok(()), Ok(()), follow]);
}

/// Why: that an aggregate is hidden from an arrival is the log's to know.
/// A stream of one is answered as one with no events, empty at 0, the
/// store not asked; and a subscription to it follows nothing.
#[test]
fn a_hidden_stream_is_answered_as_an_absent_one() {
    let (coordinator, sink) = coordinator();
    let session = reader(&coordinator, Arrival::Ip, true);
    for aggregate in ["table", "nowhere"] {
        let hidden = cover(aggregate, 1);
        let absent = EventBook {
            cover: Some(hidden.clone()),
            next_sequence: Some(Sequence::at(0)),
            ..EventBook::default()
        };
        assert_eq!(
            block_on(session.events(&all_of(hidden.clone()))),
            Ok(vec![absent])
        );
        assert_eq!(follow(&session, hidden), Ok(false));
    }
    assert_eq!(coordinator.reads().asked.lock().unwrap().len(), 0);
    assert_eq!(sink.reasons(), ["not_exposed"; 4]);
    // One in reach is read, and followed.
    let seen = cover("lobby", 1);
    assert_eq!(
        block_on(session.events(&all_of(seen.clone()))),
        Ok(vec![held(seen.clone())])
    );
    assert_eq!(follow(&session, seen), Ok(true));
}

/// Why: a read naming no stream is a filter: the caller is answered only
/// the streams it owns within its arrival's reach, and those left out were
/// never asked for, so nothing of them is audited.
#[test]
fn a_read_naming_no_stream_answers_only_what_its_caller_may_see() {
    let (coordinator, sink) = coordinator();
    let session = reader(&coordinator, Arrival::Ip, true);
    let mine = [cover("lobby", 1), cover("lobby", 2)];
    assert_eq!(
        block_on(session.events(&of_no_stream())),
        Ok(mine.clone().map(held).to_vec())
    );
    assert_eq!(
        block_on(session.streams(None)),
        Ok(mine.map(|cover| (cover, 4)).to_vec())
    );
    assert_eq!(sink.reasons(), Vec::<&str>::new());
}

/// The absent read half is a plain marker value.
#[test]
fn no_reads_is_a_marker_value() {
    assert_eq!(format!("{NoReads:?}"), "NoReads");
    assert_eq!(NoReads, NoReads);
}
