use std::collections::BTreeMap;

use angzarr_coordinator_base::{Code, CodedError, Refusal};
use angzarr_proto::v1::{Cover, EventBook};

use super::*;
use crate::support::block_on;
use crate::{Reach, Unimplemented};

/// An endpoint's own failure: its native unknown-aggregate, apart from a
/// coded refusal of the edge's.
#[derive(Clone, Debug, PartialEq)]
enum Failure {
    UnknownAggregate(String),
    Coded(CodedError),
}

impl Refusal for Failure {
    fn coded(&self) -> CodedError {
        match self {
            Failure::UnknownAggregate(aggregate) => CodedError::new(
                Code::NotFound,
                "unknown-aggregate",
                [("aggregate".to_string(), aggregate.clone())],
            ),
            Failure::Coded(coded) => coded.clone(),
        }
    }
}

impl From<CodedError> for Failure {
    fn from(coded: CodedError) -> Failure {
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
