//! Why the adapter failed: a key and args, the client's text verbatim in
//! `ext_err_txt`.

use std::fmt;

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
    /// An event's value is of a type the application's codec does not
    /// know, so it could not be put on the wire: nothing was published.
    Unencodable {
        /// The subject it was to be published to.
        subject: String,
        /// The event's sequence on its stream.
        sequence: u64,
        /// The value's type URL.
        type_url: String,
    },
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
            NatsError::Unencodable { .. } => code!("unencodable"),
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
            NatsError::Unencodable {
                subject,
                sequence,
                type_url,
            } => vec![
                ("subject", text(subject)),
                ("sequence", Arg::Uint(*sequence)),
                ("type_url", text(type_url)),
            ],
        }
    }
}
