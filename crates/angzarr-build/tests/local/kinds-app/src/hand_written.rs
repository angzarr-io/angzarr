//! Components written by hand beside the generated ones, naming nothing of
//! the generator's but the domain layer's types and the names
//! (`crate::names`): a projector, angzarr-router's `ProjectorHandler`
//! registered with `Registry::projector_handler`, and a policy on
//! angzarr-router's `PolicyDispatch` standing in for the generated one
//! under its name.

use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::policy::{self, PolicyDispatch};
use angzarr_router::router::ProjectorHandler;
use prost::Name as _;

/// Counts the ledger's events, a committed book at a time.
pub struct Tally;

impl ProjectorHandler for Tally {
    fn name(&self) -> &str {
        "projector-tally"
    }

    async fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        let events = req.events.clone().unwrap_or_default();
        let aggregate = events
            .cover
            .as_ref()
            .map_or("", |cover| cover.aggregate.as_str());
        println!("tally: {} events from {aggregate}", events.pages.len());
        Ok(cpb::ProjectResponse::default())
    }
}

/// The generated LedgerAuditPolicy's reaction, written by hand on
/// angzarr-router's `PolicyDispatch`: each Noted audits the ledger's root.
/// What it declares of itself is not read: registered by the generated
/// policy's name, its name, sources, target and sends are its generated
/// descriptor's, which the kernel holds its outputs to.
pub fn ledger_audit() -> PolicyDispatch {
    PolicyDispatch::new(crate::names::LEDGERAUDITPOLICY, "audit").on_event(
        "ledger",
        &crate::wire::Noted::full_name(),
        |_event, page| {
            let root = page.cover.and_then(|cover| cover.root.clone());
            let audit = angzarr_embedded::markup::pack_message(&crate::domain::Audit {});
            Ok(vec![policy::command(root, audit)])
        },
    )
}
