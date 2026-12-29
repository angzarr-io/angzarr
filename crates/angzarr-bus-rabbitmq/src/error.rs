//! Why the adapter failed: a key and args, the client's text verbatim in
//! `ext_err_txt`.

use std::fmt;

use angzarr_bus::{PublishFailure, PublishFault};
use coded_diagnostic::{code, Arg, Diagnostic};

/// What failed, against the RabbitMQ server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RabbitError {
    /// An exchange or a queue could not be made, or is there with other properties.
    Topology {
        /// Its name.
        name: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The server knows no delay for what is given back: it is older than 4.3.
    NoDelay,
    /// The name of an aggregate or a handler makes one that the server does not take: it
    /// has more than 255 bytes, or a zero among them.
    BadName {
        /// The name that the server was to be given.
        name: String,
    },
    /// A handler's queue could not be read.
    Consume {
        /// The queue.
        queue: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The connection or the queue behind an open feed is gone, for good.
    Lost {
        /// The queue.
        queue: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// An event could not be published, for the connection is gone, and the server may have it; or
    /// the server has no such exchange.
    Unreached {
        /// Its stream's aggregate.
        aggregate: String,
        /// Its sequence on its stream.
        sequence: u64,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The server would not have an event published: it is too large, or not allowed.
    Publish {
        /// Its stream's aggregate.
        aggregate: String,
        /// Its sequence on its stream.
        sequence: u64,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The server confirmed an event with a `basic.nack`: a queue that it goes to is at its length limit.
    /// Another queue may have it.
    Full {
        /// Its stream's aggregate.
        aggregate: String,
        /// Its sequence on its stream.
        sequence: u64,
    },
    /// The server did not confirm an event within
    /// [`Settings::answer_within`](crate::Settings::answer_within): a queue has no
    /// majority of its replicas, or the server is out of memory or disk. It may have it.
    Unanswered {
        /// Its stream's aggregate.
        aggregate: String,
        /// Its sequence on its stream.
        sequence: u64,
    },
}

impl fmt::Display for RabbitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for RabbitError {}

impl PublishFailure for RabbitError {
    fn fault(&self) -> PublishFault {
        match self {
            RabbitError::Unreached { .. } | RabbitError::Unanswered { .. } => PublishFault::Away,
            RabbitError::Full { .. } => PublishFault::Full,
            _ => PublishFault::Refused,
        }
    }
}

impl Diagnostic for RabbitError {
    fn code(&self) -> &str {
        match self {
            RabbitError::Topology { .. } => code!("topology"),
            RabbitError::NoDelay => code!("no-delay"),
            RabbitError::BadName { .. } => code!("bad-name"),
            RabbitError::Consume { .. } => code!("consume"),
            RabbitError::Lost { .. } => code!("lost"),
            RabbitError::Unreached { .. } => code!("unreached"),
            RabbitError::Publish { .. } => code!("publish"),
            RabbitError::Full { .. } => code!("full"),
            RabbitError::Unanswered { .. } => code!("unanswered"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let text = |value: &String| Arg::Str(value.clone());
        match self {
            RabbitError::Topology { name, ext_err_txt } => {
                vec![("name", text(name)), ("ext_err_txt", text(ext_err_txt))]
            }
            RabbitError::NoDelay => vec![],
            RabbitError::BadName { name } => vec![("name", text(name))],
            RabbitError::Consume { queue, ext_err_txt }
            | RabbitError::Lost { queue, ext_err_txt } => {
                vec![("queue", text(queue)), ("ext_err_txt", text(ext_err_txt))]
            }
            RabbitError::Unreached {
                aggregate,
                sequence,
                ext_err_txt,
            }
            | RabbitError::Publish {
                aggregate,
                sequence,
                ext_err_txt,
            } => vec![
                ("aggregate", text(aggregate)),
                ("sequence", Arg::Uint(*sequence)),
                ("ext_err_txt", text(ext_err_txt)),
            ],
            RabbitError::Full {
                aggregate,
                sequence,
            }
            | RabbitError::Unanswered {
                aggregate,
                sequence,
            } => vec![
                ("aggregate", text(aggregate)),
                ("sequence", Arg::Uint(*sequence)),
            ],
        }
    }
}
