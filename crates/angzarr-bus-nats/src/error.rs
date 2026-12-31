//! Why the adapter failed: a key and args, the client's text verbatim in
//! `ext_err_txt`.

use std::fmt;

use angzarr_bus::{PublishFailure, PublishFault};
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
    /// The connection to the server is away: it was lost, or could not be made.
    Disconnected {
        /// The client's text.
        ext_err_txt: String,
    },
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
            NatsError::Disconnected { ext_err_txt } => {
                vec![("ext_err_txt", text(ext_err_txt))]
            }
        }
    }
}
