use std::collections::BTreeMap;

use angzarr_coordinator_base::{Code, Coded, Refusal};
use angzarr_proto::v1::{Cover, EventBook};
use coded_diagnostic::Diagnostic;

use super::*;
use crate::support::block_on;
use crate::{Arrival, Reach, Unauthenticated, Unimplemented};

/// An endpoint's own failure: its native unknown-aggregate, apart from a
/// coded refusal of the edge's.
#[derive(Clone, Debug, PartialEq)]
enum Failure {
    UnknownAggregate(String),
    Coded(Coded),
}

impl Refusal for Failure {
    fn coded(&self) -> Coded {
        match self {
            Failure::UnknownAggregate(aggregate) => Coded::new(
                Code::NotFound,
                "unknown-aggregate",
                [("aggregate".to_string(), aggregate.clone())],
            ),
            Failure::Coded(coded) => coded.clone(),
        }
    }
}

impl From<Coded> for Failure {
    fn from(coded: Coded) -> Failure {
        Failure::Coded(coded)
    }
}

/// An endpoint serving what its map says; it implements `handle` alone.
struct Endpoint(BTreeMap<String, Reach>);

impl Served for Endpoint {
    fn reach(&self, aggregate: &str) -> Reach {
        self.0.reach(aggregate)
    }
}

impl Commands for Endpoint {
    type Failure = Failure;

    fn unknown_aggregate(&self, aggregate: &str) -> Failure {
        Failure::UnknownAggregate(aggregate.to_string())
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Failure>> {
        Box::pin(async move {
            Ok(Answer::Accepted(Answered::applied(EventBook {
                cover: book.cover,
                ..EventBook::default()
            })))
        })
    }
}

fn endpoint() -> Endpoint {
    Endpoint([("table".to_string(), Reach::Loopback)].into())
}

fn cover(aggregate: &str) -> Option<Cover> {
    Some(Cover {
        aggregate: aggregate.to_string(),
        ..Cover::default()
    })
}

fn book(aggregate: &str) -> CommandBook {
    CommandBook {
        cover: cover(aggregate),
        ..CommandBook::default()
    }
}

fn fact(aggregate: &str) -> ReferenceBook {
    ReferenceBook {
        cover: cover(aggregate),
        ..ReferenceBook::default()
    }
}

/// An aggregate not served to the arrival is answered as the endpoint's own
/// unknown-aggregate, the real reason beside it for the log.
#[test]
fn an_unserved_aggregate_is_answered_as_the_endpoints_unknown_aggregate() {
    let unserved = route_command(&endpoint(), "table", Arrival::Ip).unwrap_err();
    assert_eq!(
        unserved.answer(),
        &Failure::UnknownAggregate("table".to_string())
    );
    assert_eq!(
        unserved.hidden(),
        Some(&Hidden {
            aggregate: "table".to_string(),
            arrival: Arrival::Ip,
            reach: Reach::Loopback,
        })
    );
    // An aggregate nothing names answers the same way, so hidden and missing
    // cannot be told apart.
    let missing = route_command(&endpoint(), "hand", Arrival::Loopback).unwrap_err();
    assert_eq!(
        missing.answer(),
        &Failure::UnknownAggregate("hand".to_string())
    );
    assert_eq!(missing.hidden().map(|h| h.reach), Some(Reach::None));
}

/// A served aggregate routes.
#[test]
fn a_served_aggregate_routes() {
    assert_eq!(
        route_command(&endpoint(), "table", Arrival::Loopback),
        Ok(())
    );
}

/// The endpoint's own failure is answered as it is, and has no hidden
/// reason.
#[test]
fn an_endpoint_failure_unserved_is_its_own_answer() {
    let failure = Failure::UnknownAggregate("x".to_string());
    let unserved = Unserved::Failed(failure.clone());
    assert_eq!(unserved.answer(), &failure);
    assert_eq!(unserved.hidden(), None);
}

/// A bad credential is not a hidden answer: it has its own code, names no
/// aggregate, arrival or reach, and the endpoint's own failure carries no hidden
/// reason.
#[test]
fn unauthenticated_is_not_hidden() {
    let hidden = route_command(&endpoint(), "table", Arrival::Ip).unwrap_err();
    let reason = hidden.hidden().expect("a hidden aggregate has its reason");
    assert_ne!(Unauthenticated.code(), reason.code());
    assert!(Unauthenticated.args().is_empty());
    let failed = Unserved::Failed(Failure::from(Coded::new(
        Code::Internal,
        "angzarr-coordinator-unauthenticated",
        [],
    )));
    assert_eq!(failed.hidden(), None);
}

/// An endpoint that takes `handle` alone answers every other operation
/// UNIMPLEMENTED under the edge's key, naming the operation: there is no
/// `Deliver` (decision 14.121), and facts are their own verbs.
#[test]
fn the_defaults_are_unimplemented_with_their_operation() {
    let endpoint = endpoint();
    let expect = |operation| Failure::Coded(Unimplemented { operation }.coded());
    assert_eq!(
        block_on(endpoint.handle_async(book("table"))),
        Err(expect("handle_async"))
    );
    assert_eq!(
        block_on(endpoint.handle_sync(book("table"), vec!["p".to_string()])),
        Err(expect("handle_sync"))
    );
    assert_eq!(
        block_on(endpoint.record(fact("table"))),
        Err(expect("record"))
    );
    assert_eq!(
        block_on(endpoint.record_sync(fact("table"), vec!["p".to_string()])),
        Err(expect("record_sync"))
    );
    assert_eq!(
        block_on(endpoint.end_edition("what-if".to_string())),
        Err(expect("end_edition"))
    );
    let answer = block_on(endpoint.handle(book("table"))).unwrap();
    assert_eq!(
        answer
            .accepted()
            .and_then(|answered| answered.events.as_ref())
            .and_then(|events| events.cover.clone()),
        cover("table")
    );
}

/// C-0588: a coordinator with no command half answers every input, and
/// `EndEdition`, UNIMPLEMENTED `DISTRIBUTED_REASON_COMMANDS_NOT_SERVED`
/// with the aggregate (none for `EndEdition`).
#[test]
fn no_commands_answers_every_input_commands_not_served() {
    let none = NoCommands;
    let coded = block_on(none.handle(book("table"))).unwrap_err();
    assert_eq!(coded.code, Code::Unimplemented);
    assert_eq!(coded.key, COMMANDS_NOT_SERVED);
    assert_eq!(
        coded.args.get("aggregate").map(String::as_str),
        Some("table")
    );
    assert_eq!(
        block_on(none.handle_async(book("table"))).unwrap_err(),
        coded
    );
    assert_eq!(
        block_on(none.handle_sync(book("table"), Vec::new())).unwrap_err(),
        coded
    );
    assert_eq!(block_on(none.record(fact("table"))).unwrap_err(), coded);
    assert_eq!(
        block_on(none.record_sync(fact("table"), Vec::new())).unwrap_err(),
        coded
    );
    let ended = block_on(none.end_edition("what-if".to_string())).unwrap_err();
    assert_eq!(ended.key, COMMANDS_NOT_SERVED);
    assert_eq!(ended.args.get("aggregate").map(String::as_str), Some(""));
    assert_eq!(none.unknown_aggregate("table"), coded);
    assert_eq!(none.reach("table"), Reach::None);
}
