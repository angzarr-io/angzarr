//! A service's trait on `wasm32`, checked by building: compiled into the
//! wasm32 library (`just wasm` builds it beneath angzarr-embedded), not
//! under `cfg(test)`.
//!
//! Why: a browser's component holds handles that are neither `Send` nor
//! `Sync`, across the awaits of its calls. Were a service's trait, or the
//! future of a call, to ask for either there, no browser could run one.

use std::rc::Rc;
use std::sync::Arc;

use angzarr_proto::{BoxFuture, CodedError, Deadline};

use crate::v1::{CommandHandlerService, RecordRequest, RecordResponse};

/// A component holding a page's handle.
struct Browser(Rc<str>);

impl CommandHandlerService for Browser {
    fn record<'a>(
        &'a self,
        _request: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        let held = Rc::clone(&self.0);
        Box::pin(async move {
            std::future::ready(()).await;
            Ok(RecordResponse {
                rules_version: held.to_string(),
                ..RecordResponse::default()
            })
        })
    }
}

/// It is held as any component is.
const _: fn() = || {
    let _held: Arc<dyn CommandHandlerService> = Arc::new(Browser(Rc::from("page")));
};
