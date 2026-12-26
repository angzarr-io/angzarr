//! Why the adapter failed: a key and args, the client's text verbatim in
//! `ext_err_txt`.

use std::fmt;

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
    /// An event could not be published, or the server did not take it (a
    /// stream at its limits refuses new messages).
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
    /// A question or an answer of the command bus is larger than the server
    /// takes (its `max_payload`, which its host sets).
    TooLarge {
        /// The question's subject.
        subject: String,
        /// Its size in bytes, without its headers.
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
}

impl NatsError {
    /// This error under `code`, as a caller is answered it.
    pub(crate) fn coded(&self, code: Code) -> CodedError {
        CodedError::from_diagnostic(code, &self.to_wire())
    }
}

impl fmt::Display for NatsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for NatsError {}

impl Diagnostic for NatsError {
    fn code(&self) -> &str {
        match self {
            NatsError::Stream { .. } => code!("stream"),
            NatsError::Consumer { .. } => code!("consumer"),
            NatsError::Pull { .. } => code!("pull"),
            NatsError::Settle { .. } => code!("settle"),
            NatsError::Close { .. } => code!("close"),
            NatsError::Publish { .. } => code!("publish"),
            NatsError::Listen { .. } => code!("listen"),
            NatsError::TooLarge { .. } => code!("too-large"),
            NatsError::Misaddressed { .. } => code!("misaddressed"),
            NatsError::Stranger { .. } => code!("stranger"),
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
            NatsError::Publish {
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
        }
    }
}
