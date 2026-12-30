//! [`ServeError`]: why a program does not serve its component.

use std::fmt;

use angzarr_coordinator_grpc::ListenError;
use angzarr_embedded::Misconfigured;
use angzarr_embedded::v1::ComponentDescriptor;
use coded_diagnostic::{Arg, Diagnostic, code};

/// Why a program does not serve its component. Its `Debug`, which a `main` that
/// returns it prints, is its en-US message, and its `Display` its code and args.
#[derive(Clone, PartialEq, Eq)]
pub enum ServeError {
    /// The registry refused what was registered: answered as its error, its code
    /// and args.
    Refused(Misconfigured),
    /// Not one component that a coordinator can attach to: `registered` the names
    /// of all, with commas between them.
    NotOneComponent { registered: String },
    /// `place` is where nothing can be served: neither the absolute path of a
    /// socket nor an IP address with a port; empty where none was given.
    NoPlace { place: String },
    /// `place` is not the absolute path of a socket, where an ingester's coordinator
    /// could be; empty where none was given.
    NoCoordinator { place: String },
    /// The place could not be listened on, or its listener failed: answered as the
    /// server's error, its code and args.
    Listen(ListenError),
    /// The signals that stop the program cannot be heard: the system's text.
    Signal { ext_err_txt: String },
}

impl ServeError {
    /// `registered`, all of them, where one was to be.
    pub(crate) fn not_one(registered: &[ComponentDescriptor]) -> ServeError {
        let names: Vec<_> = registered.iter().map(|one| one.name.as_str()).collect();
        ServeError::NotOneComponent {
            registered: names.join(", "),
        }
    }
}

impl fmt::Display for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl fmt::Debug for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let messages = [
            crate::EN_US,
            angzarr_embedded::EN_US,
            angzarr_coordinator_grpc::EN_US,
            angzarr_proto::REASONS_EN_US,
        ];
        let messages = messages.map(|(_, messages)| messages).join("\n");
        coded_diagnostic::catalog::render(&messages, self, f)
    }
}

impl std::error::Error for ServeError {}

impl Diagnostic for ServeError {
    fn code(&self) -> &str {
        match self {
            ServeError::Refused(cause) => cause.code(),
            ServeError::Listen(cause) => cause.code(),
            ServeError::NotOneComponent { .. } => code!("not-one-component"),
            ServeError::NoPlace { .. } => code!("no-place"),
            ServeError::NoCoordinator { .. } => code!("no-coordinator"),
            ServeError::Signal { .. } => code!("signal"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            ServeError::Refused(cause) => cause.args(),
            ServeError::Listen(cause) => cause.args(),
            ServeError::NotOneComponent { registered } => {
                vec![("registered", registered.as_str().into())]
            }
            ServeError::NoPlace { place } | ServeError::NoCoordinator { place } => {
                vec![("place", place.as_str().into())]
            }
            ServeError::Signal { ext_err_txt } => {
                vec![("ext_err_txt", ext_err_txt.as_str().into())]
            }
        }
    }
}

/// One value of each variant whose code is this crate's own.
pub(crate) fn samples() -> Vec<Box<dyn Diagnostic>> {
    vec![
        Box::new(ServeError::NotOneComponent {
            registered: "order, stock".to_string(),
        }),
        Box::new(ServeError::NoPlace {
            place: "somewhere".to_string(),
        }),
        Box::new(ServeError::NoCoordinator {
            place: "somewhere".to_string(),
        }),
        Box::new(ServeError::Signal {
            ext_err_txt: "too many open files".to_string(),
        }),
    ]
}
