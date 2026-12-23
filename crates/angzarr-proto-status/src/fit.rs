//! An error's status made to fit the headers it travels in.

use angzarr_proto::CodedError;
use tonic::Status;

use crate::whole_status;

/// The most bytes of headers a status is sent in: the least any gRPC client
/// takes by default, 8 KiB. It is what gRPC suggests (PROTOCOL-HTTP2.md:
/// "Clients may limit the size of Response-Headers, Trailers, and
/// Trailers-Only, with a default of 8 KiB each suggested"), grpc-java's
/// default (`GrpcUtil.DEFAULT_MAX_HEADER_LIST_SIZE`), and where gRPC's C
/// core, which Python's is, starts to refuse some
/// (`GRPC_ARG_MAX_METADATA_SIZE`; all past 16 KiB). The others take more:
/// tonic 16 KiB (hyper's `DEFAULT_MAX_HEADER_LIST_SIZE`; h2 alone 16 MiB),
/// grpc-go 16 MiB (`defaultClientMaxHeaderListSize`). A client's own limit
/// is not known here, so a host that raises it gains nothing by it.
pub(crate) const HEADERS: usize = 8 * 1024;

/// What of [`HEADERS`] is left for the headers beside the message and the
/// details: the response's own (about 220 bytes: `:status`, `content-type`,
/// `grpc-status`, `date`) and what a host's layers add, a trace id say.
const OTHERS: usize = 1024;

/// What a header counts for beside its name and value (RFC 9113, section
/// 6.5.2).
const HEADER: usize = 32;

/// What a cut value ends with.
const CUT: &str = "[...]";

/// Whether `status` arrives whatever the client.
pub(crate) fn fits(status: &Status) -> bool {
    // A byte of the message is at most three, percent-encoded; the details
    // are base64 without padding.
    let message = "grpc-message".len() + HEADER + status.message().len() * 3;
    let details = (status.details().len() * 4).div_ceil(3);
    let details = "grpc-status-details-bin".len() + HEADER + details;
    message + details + OTHERS <= HEADERS
}

/// `error`'s status with its longest args cut: every one longer than the
/// greatest length that makes it fit is cut to that length, the others
/// whole. If it does not fit with every arg cut to its mark, there are too
/// many of them for any status, and its key alone is sent, the class its
/// caller decides on.
pub(crate) fn cut_to_fit(error: &CodedError) -> Status {
    let at = |most| whole_status(&cut(error, most));
    // The status at `fitting` fits, unless not even that does; the one at
    // `past` does not.
    let (mut fitting, mut past) = (CUT.len(), HEADERS);
    while past - fitting > 1 {
        let most = fitting + (past - fitting) / 2;
        match fits(&at(most)) {
            true => fitting = most,
            false => past = most,
        }
    }
    let status = at(fitting);
    match fits(&status) {
        true => status,
        false => whole_status(&CodedError::new(error.code, error.key.as_str(), [])),
    }
}

/// `error` with no arg of its own or of an error it lists longer than `most`
/// bytes.
fn cut(error: &CodedError, most: usize) -> CodedError {
    let args = (error.args.iter()).map(|(name, value)| (name.clone(), shortened(value, most)));
    CodedError::new(error.code, error.key.as_str(), args)
        .with_errors(error.errors.iter().map(|error| cut(error, most)))
}

/// `value`, whole when it is at most `most` bytes, else its beginning and
/// [`CUT`], together at most that many.
fn shortened(value: &str, most: usize) -> String {
    if value.len() <= most {
        return value.to_string();
    }
    let mut end = most.saturating_sub(CUT.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{CUT}", &value[..end])
}

#[cfg(test)]
#[path = "fit.test.rs"]
mod tests;
