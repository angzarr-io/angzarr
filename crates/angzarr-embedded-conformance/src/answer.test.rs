//! What a caller is answered, in the spec's terms: an outcome, a typed
//! refusal (OK, decision 14.124), or a status, a reason key and its args.
//! The kernel answers in process (a `Result<Answer, Failure<Infallible>>`);
//! a failure's wire form is the router's `CodedError` where the kernel
//! gives one (`KernelError::as_coded`, the router's own), and otherwise
//! the status its recovery stands for: a malformed input INVALID_ARGUMENT,
//! a bug INTERNAL, a retryable failure UNAVAILABLE.

use std::collections::BTreeMap;

use angzarr_embedded::angzarr_proto::google::rpc::Code;
use angzarr_embedded::angzarr_router::error::{CodedError, GrpcCode};
use angzarr_embedded::coded_diagnostic::{Arg, Diagnostic};
use angzarr_embedded::v1::DeliveryOutcome;
use std::convert::Infallible;

use angzarr_embedded::{Answer, Any, Failure, KernelError, Recovery, StepError};

/// One call's answer.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Answered {
    /// OK, accepted, delivered so.
    Ok(DeliveryOutcome),
    /// OK, refused with the command's typed refusal (decision 14.124).
    Refused(Any),
    /// Failed: a status, its reason key and args.
    Failed {
        status: GrpcCode,
        reason: String,
        args: BTreeMap<String, String>,
    },
}

/// A diagnostic's args, flat: a nested cause by its code, its own args
/// under `name.`.
fn flat(diagnostic: &dyn Diagnostic) -> BTreeMap<String, String> {
    let mut flat = BTreeMap::new();
    for (name, arg) in diagnostic.args() {
        match arg {
            Arg::Int(n) => flat.insert(name.to_string(), n.to_string()),
            Arg::Uint(n) => flat.insert(name.to_string(), n.to_string()),
            Arg::Str(s) => flat.insert(name.to_string(), s),
            Arg::Nested(cause) => {
                for (inner, value) in self::flat(cause.as_ref()) {
                    flat.insert(format!("{name}.{inner}"), value);
                }
                flat.insert(name.to_string(), cause.code().to_string())
            }
            Arg::List(errors) => {
                for (i, error) in errors.iter().enumerate() {
                    flat.insert(format!("{name}.{i}"), error.code().to_string());
                    for (inner, value) in self::flat(error.as_ref()) {
                        flat.insert(format!("{name}.{i}.{inner}"), value);
                    }
                }
                flat.insert(name.to_string(), format!("[{}]", errors.len()))
            }
        };
    }
    flat
}

fn coded(error: CodedError) -> Answered {
    Answered::Failed {
        status: error.grpc,
        reason: error.code,
        args: error.extras,
    }
}

/// The status a failure with no wire form of its own stands for.
fn by_recovery(recovery: Recovery) -> GrpcCode {
    match recovery {
        Recovery::Invalid => GrpcCode::InvalidArgument,
        Recovery::Business => GrpcCode::FailedPrecondition,
        Recovery::Retry => GrpcCode::Unavailable,
        Recovery::Bug => GrpcCode::Internal,
    }
}

fn kernel(error: &KernelError) -> Answered {
    if let KernelError::Router(error) = error {
        return coded(error.clone());
    }
    if let Some(error) = error.as_coded() {
        return coded(error);
    }
    Answered::Failed {
        status: by_recovery(error.recovery()),
        reason: error.code().to_string(),
        args: flat(error),
    }
}

impl Answered {
    /// `result`, as its caller is answered.
    pub(crate) fn of(result: &Result<Answer, Failure<Infallible>>) -> Answered {
        match result {
            Ok(Answer::Accepted(handled)) => Answered::Ok(handled.delivery()),
            Ok(Answer::Refused(rejected)) => Answered::Refused(rejected.refusal_object().clone()),
            Err(Failure::Rejected(never)) => match *never {},
            Err(Failure::Kernel(error)) => kernel(error),
            Err(failure @ Failure::Downstream { .. })
            | Err(failure @ Failure::Projection { .. }) => Answered::Failed {
                status: by_recovery(failure.recovery()),
                reason: failure.code().to_string(),
                args: flat(failure),
            },
        }
    }

    /// A reaction's failure as the bus reported it (decision 14.171: no
    /// caller is answered it): the status its step answered, its reason
    /// and args.
    pub(crate) fn of_failed(failed: &angzarr_embedded::angzarr_bus::Failed) -> Answered {
        let status = failed.status.expect("a step's failure carries its status");
        Answered::Failed {
            status: GrpcCode::from_wire(status as i32).expect("a gRPC status"),
            reason: failed.cause.code().to_string(),
            args: flat(&failed.cause),
        }
    }

    /// A kernel failure outside a call's answer (EndEdition's), as its
    /// caller is answered.
    pub(crate) fn of_kernel(error: &KernelError) -> Answered {
        kernel(error)
    }

    /// A policy step's failure, as the step is answered: its own error.
    pub(crate) fn of_step(error: &StepError) -> Answered {
        match error {
            StepError::Kernel(error) => kernel(error),
            StepError::Rejected(report) => Answered::Failed {
                status: GrpcCode::FailedPrecondition,
                reason: report.code().to_string(),
                args: flat(report),
            },
            StepError::PolicyFailed(report) => Answered::Failed {
                status: GrpcCode::Internal,
                reason: report.code().to_string(),
                args: flat(report),
            },
        }
    }

    /// The status, `None` when OK (accepted or refused).
    pub(crate) fn status(&self) -> Option<GrpcCode> {
        match self {
            Answered::Ok(_) | Answered::Refused(_) => None,
            Answered::Failed { status, .. } => Some(*status),
        }
    }

    /// The reason key, `None` when OK.
    pub(crate) fn reason(&self) -> Option<&str> {
        match self {
            Answered::Ok(_) | Answered::Refused(_) => None,
            Answered::Failed { reason, .. } => Some(reason),
        }
    }

    /// The arg `name`, if failed with one.
    pub(crate) fn arg(&self, name: &str) -> Option<&str> {
        match self {
            Answered::Ok(_) | Answered::Refused(_) => None,
            Answered::Failed { args, .. } => args.get(name).map(String::as_str),
        }
    }
}

/// A gRPC status by its spec name (`ABORTED`): `google.rpc.Code`'s.
pub(crate) fn status(name: &str) -> GrpcCode {
    Code::from_str_name(name)
        .and_then(|code| GrpcCode::from_wire(code as i32))
        .unwrap_or_else(|| panic!("no gRPC status {name}"))
}
