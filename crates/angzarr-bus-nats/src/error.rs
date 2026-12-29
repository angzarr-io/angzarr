//! Why the adapter failed: a key and args, the client's text verbatim in
//! `ext_err_txt`.

use std::fmt;

use angzarr_bus::{PublishFailure, PublishFault};
use angzarr_coordinator_base::DiagnosticToWire as _;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::CodedError;
use coded_diagnostic::{code, Arg, Diagnostic};

/// What failed, against the NATS server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NatsError {
    /// The JetStream stream could not be created or brought to its settings.
    Stream {
        /// The stream's name.
        stream: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// A subscription's consumer could not be created.
    Consumer {
        /// The subscription.
        subscription: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// A subscription's messages could not be pulled: the live feed is lost,
    /// and the subscription rejoins.
    Pull {
        /// The subscription.
        subscription: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// A delivery's settlement could not be sent.
    Settle {
        /// The subscription.
        subscription: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// A subscription's consumer could not be removed when its feed closed.
    Close {
        /// The subscription.
        subscription: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// An event could not be published, for the server is not connected, or no stream
    /// answered for it in time. The server may have it.
    Unreached {
        /// The subject it was published to.
        subject: String,
        /// The event's sequence on its stream.
        sequence: u64,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The server did not store an event: the stream is at its limits, which refuses new
    /// messages, or the server or the account is, or more comes for it than it can store.
    Full {
        /// The subject it was published to.
        subject: String,
        /// The event's sequence on its stream.
        sequence: u64,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The server did not take an event.
    Publish {
        /// The subject it was published to.
        subject: String,
        /// The event's sequence on its stream.
        sequence: u64,
        /// The client's text.
        ext_err_txt: String,
    },
    /// The command bus could not be listened to.
    Listen {
        /// The subjects.
        subject: String,
        /// The client's text.
        ext_err_txt: String,
    },
    /// A question of the command bus is larger than the server takes (its
    /// `max_payload`, which its host sets): it was not sent.
    TooLarge {
        /// The question's subject.
        subject: String,
        /// Its size in bytes, with its headers.
        size: u64,
        /// The most the server takes.
        limit: u64,
    },
    /// A question of the command bus names another stream than its subject.
    Misaddressed {
        /// The subject.
        subject: String,
    },
    /// What answered a question of the command bus is no receiver: a JetStream
    /// stream that covers the subject, or another program.
    Stranger {
        /// The question's subject.
        subject: String,
    },
    /// The connection to the server is away: it was lost, or could not be made.
    Disconnected {
        /// The client's text.
        ext_err_txt: String,
    },
}

impl NatsError {
    /// This error under `code`, as a caller is answered it.
    pub(crate) fn coded(&self, code: Code) -> CodedError {
        CodedError::from_diagnostic(code, &self.to_wire())
    }
}

/// What a caller is told of the command bus, and no host is given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CallError {
    /// The question was answered, and its answer is larger than the server
    /// takes. It says of nothing that it was recorded.
    AnswerTooLarge {
        /// The question's subject.
        subject: String,
        /// The answer's size in bytes, with its headers.
        size: usize,
        limit: usize,
    },
    /// The subject is longer than the server takes, for its stream's names are.
    SubjectTooLong { size: usize, limit: usize },
    /// The client takes no such subject: its prefix is none.
    BadSubject {
        subject: String,
        ext_err_txt: String,
    },
}

impl CallError {
    /// This error under `code`, as a caller is answered it.
    pub(crate) fn coded(&self, code: Code) -> CodedError {
        CodedError::from_diagnostic(code, &self.to_wire())
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for CallError {}

impl Diagnostic for CallError {
    fn code(&self) -> &str {
        match self {
            CallError::AnswerTooLarge { .. } => code!("answer-too-large"),
            CallError::SubjectTooLong { .. } => code!("subject-too-long"),
            CallError::BadSubject { .. } => code!("bad-subject"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let bytes = |value: &usize| Arg::Uint(u64::try_from(*value).unwrap_or(u64::MAX));
        match self {
            CallError::AnswerTooLarge {
                subject,
                size,
                limit,
            } => vec![
                ("subject", Arg::Str(subject.clone())),
                ("answer_size", bytes(size)),
                ("answer_limit", bytes(limit)),
            ],
            CallError::SubjectTooLong { size, limit } => {
                vec![("length", bytes(size)), ("longest", bytes(limit))]
            }
            CallError::BadSubject {
                subject,
                ext_err_txt,
            } => vec![
                ("subject", Arg::Str(subject.clone())),
                ("ext_err_txt", Arg::Str(ext_err_txt.clone())),
            ],
        }
    }
}

impl fmt::Display for NatsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for NatsError {}

impl PublishFailure for NatsError {
    fn fault(&self) -> PublishFault {
        match self {
            NatsError::Unreached { .. } => PublishFault::Away,
            NatsError::Full { .. } => PublishFault::Full,
            _ => PublishFault::Refused,
        }
    }
}

impl Diagnostic for NatsError {
    fn code(&self) -> &str {
        match self {
            NatsError::Stream { .. } => code!("stream"),
            NatsError::Consumer { .. } => code!("consumer"),
            NatsError::Pull { .. } => code!("pull"),
            NatsError::Settle { .. } => code!("settle"),
            NatsError::Close { .. } => code!("close"),
            NatsError::Unreached { .. } => code!("unreached"),
            NatsError::Full { .. } => code!("full"),
            NatsError::Publish { .. } => code!("publish"),
            NatsError::Listen { .. } => code!("listen"),
            NatsError::TooLarge { .. } => code!("too-large"),
            NatsError::Misaddressed { .. } => code!("misaddressed"),
            NatsError::Stranger { .. } => code!("stranger"),
            NatsError::Disconnected { .. } => code!("disconnected"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let text = |value: &String| Arg::Str(value.clone());
        match self {
            NatsError::Stream {
                stream,
                ext_err_txt,
            } => vec![("stream", text(stream)), ("ext_err_txt", text(ext_err_txt))],
            NatsError::Consumer {
                subscription,
                ext_err_txt,
            }
            | NatsError::Pull {
                subscription,
                ext_err_txt,
            }
            | NatsError::Settle {
                subscription,
                ext_err_txt,
            }
            | NatsError::Close {
                subscription,
                ext_err_txt,
            } => vec![
                ("subscription", text(subscription)),
                ("ext_err_txt", text(ext_err_txt)),
            ],
            NatsError::Unreached {
                subject,
                sequence,
                ext_err_txt,
            }
            | NatsError::Full {
                subject,
                sequence,
                ext_err_txt,
            }
            | NatsError::Publish {
                subject,
                sequence,
                ext_err_txt,
            } => vec![
                ("subject", text(subject)),
                ("sequence", Arg::Uint(*sequence)),
                ("ext_err_txt", text(ext_err_txt)),
            ],
            NatsError::Listen {
                subject,
                ext_err_txt,
            } => vec![
                ("subject", text(subject)),
                ("ext_err_txt", text(ext_err_txt)),
            ],
            NatsError::TooLarge {
                subject,
                size,
                limit,
            } => vec![
                ("subject", text(subject)),
                ("size", Arg::Uint(*size)),
                ("limit", Arg::Uint(*limit)),
            ],
            NatsError::Misaddressed { subject } | NatsError::Stranger { subject } => {
                vec![("subject", text(subject))]
            }
            NatsError::Disconnected { ext_err_txt } => {
                vec![("ext_err_txt", text(ext_err_txt))]
            }
        }
    }
}
