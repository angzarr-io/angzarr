//! [`ListenError`]: why a listener could not be bound or kept serving. A
//! listener its host declared in a way the server cannot bind (loopback on
//! a wide address, TLS on a Unix socket or refused by the TLS layer, a zero
//! connection age's grace, a socket path with no directory) is a
//! misconfiguration, refused under its spec key and args (decision 14.157),
//! its English the spec's catalog (`angzarr_proto::REASONS_EN_US`); the
//! machine around it (a socket in use, a path that is not a socket, a
//! directory not private, a system call that failed) is this crate's own
//! code.

use std::fmt;
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::Path;

use angzarr_proto::v1::{reason_args, AngzarrReason};
use coded_diagnostic::{code, Arg, Diagnostic};

/// Why a listener could not be bound, or stopped serving.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListenError {
    /// A listener declared loopback is bound to an address that is not a
    /// loopback one: refused at bind, so no request arrives as loopback
    /// from the network. `ANGZARR_REASON_LISTENER_NOT_LOOPBACK`.
    LoopbackOnWideBind { addr: SocketAddr },
    /// A live listener holds the socket path.
    SocketInUse { path: String },
    /// The socket path exists and is not a socket: never removed.
    NotASocket { path: String },
    /// The socket's directory is not a directory we own with mode 0700.
    DirectoryNotPrivate { path: String },
    /// The socket path has no directory to put the socket in.
    /// `ANGZARR_REASON_LISTENER_SOCKET_NO_DIRECTORY`.
    NoDirectory { path: String },
    /// TLS was asked of a Unix socket listener: TLS is for TCP, and a Unix
    /// socket's protection is its mode and its directory.
    /// `ANGZARR_REASON_LISTENER_TLS_ON_UNIX_SOCKET`.
    TlsOnUds { path: String },
    /// The TLS configuration was refused (no identity, or a certificate or
    /// key that does not parse), with the TLS layer's `error`, its
    /// `ext_err_txt`. `ANGZARR_REASON_LISTENER_TLS_INVALID`.
    TlsConfig { error: String },
    /// The connection age's grace is zero: tonic panics on an age without
    /// a grace, so a grace is mandatory and never zero.
    /// `ANGZARR_REASON_LISTENER_AGE_GRACE_ZERO`.
    ZeroConnectionAgeGrace,
    /// The `limit` of a listener or of a subscription, by the method or the field
    /// that sets it, is zero: it would cut every request, connection or subscriber as
    /// soon as it waits, or ask the gate without a pause.
    ZeroLimit { limit: &'static str },
    /// A system call failed: `op` on `target`, with the system's `error`.
    Io {
        op: &'static str,
        target: String,
        error: String,
    },
}

impl ListenError {
    #[cfg(unix)]
    pub(crate) fn socket_in_use(path: &Path) -> ListenError {
        ListenError::SocketInUse {
            path: path.display().to_string(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn not_a_socket(path: &Path) -> ListenError {
        ListenError::NotASocket {
            path: path.display().to_string(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn directory_not_private(path: &Path) -> ListenError {
        ListenError::DirectoryNotPrivate {
            path: path.display().to_string(),
        }
    }

    #[cfg(unix)]
    pub(crate) fn no_directory(path: &Path) -> ListenError {
        ListenError::NoDirectory {
            path: path.display().to_string(),
        }
    }

    /// The error of `op` on `target`, as a closure for `map_err`.
    pub(crate) fn io<'a>(
        op: &'static str,
        target: impl fmt::Display + 'a,
    ) -> impl FnOnce(std::io::Error) -> ListenError + 'a {
        move |error| ListenError::Io {
            op,
            target: target.to_string(),
            error: error.to_string(),
        }
    }
}

impl fmt::Display for ListenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for ListenError {
    fn code(&self) -> &str {
        match self {
            ListenError::LoopbackOnWideBind { .. } => {
                AngzarrReason::ListenerNotLoopback.as_str_name()
            }
            ListenError::SocketInUse { .. } => code!("listen-socket-in-use"),
            ListenError::NotASocket { .. } => code!("listen-not-a-socket"),
            ListenError::DirectoryNotPrivate { .. } => code!("listen-directory-not-private"),
            ListenError::NoDirectory { .. } => {
                AngzarrReason::ListenerSocketNoDirectory.as_str_name()
            }
            ListenError::TlsOnUds { .. } => AngzarrReason::ListenerTlsOnUnixSocket.as_str_name(),
            ListenError::TlsConfig { .. } => AngzarrReason::ListenerTlsInvalid.as_str_name(),
            ListenError::ZeroConnectionAgeGrace => {
                AngzarrReason::ListenerAgeGraceZero.as_str_name()
            }
            ListenError::ZeroLimit { .. } => code!("listen-zero-limit"),
            ListenError::Io { .. } => code!("listen-io"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ListenError::LoopbackOnWideBind { addr } => {
                vec![(reason_args::ADDRESS, addr.to_string().into())]
            }
            ListenError::SocketInUse { path }
            | ListenError::NotASocket { path }
            | ListenError::DirectoryNotPrivate { path }
            | ListenError::NoDirectory { path }
            | ListenError::TlsOnUds { path } => vec![(reason_args::PATH, path.as_str().into())],
            ListenError::TlsConfig { error } => {
                vec![(reason_args::EXT_ERR_TXT, error.as_str().into())]
            }
            ListenError::ZeroConnectionAgeGrace => vec![],
            ListenError::ZeroLimit { limit } => vec![("limit", (*limit).into())],
            ListenError::Io { op, target, error } => vec![
                ("op", (*op).into()),
                ("target", target.as_str().into()),
                ("error", error.as_str().into()),
            ],
        }
    }
}

impl std::error::Error for ListenError {}

/// One of every variant, each once: [`crate::diagnostic_samples`].
pub(crate) fn samples() -> Vec<ListenError> {
    vec![
        ListenError::LoopbackOnWideBind {
            addr: SocketAddr::from(([0, 0, 0, 0], 7000)),
        },
        ListenError::SocketInUse {
            path: "/run/user/1000/angzarr/a.sock".to_string(),
        },
        ListenError::NotASocket {
            path: "/run/user/1000/angzarr/a.sock".to_string(),
        },
        ListenError::DirectoryNotPrivate {
            path: "/run/user/1000/angzarr".to_string(),
        },
        ListenError::NoDirectory {
            path: "a.sock".to_string(),
        },
        ListenError::TlsOnUds {
            path: "/run/user/1000/angzarr/a.sock".to_string(),
        },
        ListenError::TlsConfig {
            error: "no identity".to_string(),
        },
        ListenError::ZeroConnectionAgeGrace,
        ListenError::ZeroLimit {
            limit: "request_timeout",
        },
        ListenError::Io {
            op: "bind",
            target: "127.0.0.1:7000".to_string(),
            error: "address in use".to_string(),
        },
    ]
}
