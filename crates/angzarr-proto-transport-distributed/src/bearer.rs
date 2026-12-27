//! [`BearerInterceptor`]: a client's bearer credential, put on every call
//! as `authorization: Bearer <secret>` by tonic's own
//! [`Interceptor`], for the server's gate to identify.
//!
//! A host composes it (or any interceptor of its own) with its channel:
//! the clients of these services know nothing of credentials. A secret a
//! header cannot carry is refused when the interceptor is built
//! ([`BearerNotText`]), never sent mangled or left off.

use std::fmt;

use angzarr_proto::v1::AngzarrReason;
use coded_diagnostic::{Arg, Diagnostic};
use tonic::metadata::AsciiMetadataValue;
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// The header a bearer travels in.
const AUTHORIZATION: &str = "authorization";

/// Puts `authorization: Bearer <secret>` on every request it intercepts,
/// replacing any the request carried. Opaque: its `Debug` never prints the
/// secret, and the header is marked sensitive.
#[derive(Clone)]
pub struct BearerInterceptor {
    header: AsciiMetadataValue,
}

impl BearerInterceptor {
    /// The interceptor presenting `secret`. Refused ([`BearerNotText`]) for
    /// a secret an `authorization` header cannot carry: anything but
    /// visible ASCII and spaces.
    pub fn new(secret: &str) -> Result<BearerInterceptor, BearerNotText> {
        // Checked here: tonic's conversions let bytes past ASCII through,
        // which the server's gate cannot read as text.
        if !secret.bytes().all(|b| b == b' ' || b.is_ascii_graphic()) {
            return Err(BearerNotText);
        }
        let mut header =
            AsciiMetadataValue::try_from(format!("Bearer {secret}")).map_err(|_| BearerNotText)?;
        header.set_sensitive(true);
        Ok(BearerInterceptor { header })
    }
}

impl Interceptor for BearerInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        (request.metadata_mut()).insert(AUTHORIZATION, self.header.clone());
        Ok(request)
    }
}

impl fmt::Debug for BearerInterceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BearerInterceptor(<redacted>)")
    }
}

/// A bearer secret that is not visible ASCII, which an `authorization`
/// header cannot carry. The secret is never in the error.
/// `ANGZARR_REASON_BEARER_NOT_TEXT` (decision 14.157), whose text is
/// angzarr-proto's catalog's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BearerNotText;

impl fmt::Display for BearerNotText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for BearerNotText {}

impl Diagnostic for BearerNotText {
    fn code(&self) -> &str {
        AngzarrReason::BearerNotText.as_str_name()
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

#[cfg(test)]
#[path = "bearer.test.rs"]
mod tests;
