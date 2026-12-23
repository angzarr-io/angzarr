//! Components written by hand in place of generated ones, naming nothing of
//! the generator's but the domain layer's types and the names
//! (`crate::names`): the tally, a `ProjectorService`, and a
//! policy on angzarr-router's `PolicyDispatch`, each registered by the
//! generated one's descriptor (`Registry::described_projector`,
//! `Registry::described_policy`): the proto stays their only declaration.

use angzarr_router::Deadline;
use angzarr_router::cpb;
use angzarr_router::cpb::ProjectorService;
use angzarr_router::error::CodedError;
use angzarr_router::policy::{self, PolicyDispatch};
use angzarr_router::send::BoxFuture;
use prost::Name as _;

/// Counts the ledger's events, a committed book at a time. Its name is its
/// descriptor's once registered.
pub struct Tally;

impl ProjectorService for Tally {
    fn project<'a>(
        &'a self,
        req: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let events = req.events.clone().unwrap_or_default();
            let aggregate = events
                .cover
                .as_ref()
                .map_or("", |cover| cover.aggregate.as_str());
            println!("tally: {} events from {aggregate}", events.pages.len());
            Ok(cpb::ProjectResponse::default())
        })
    }
}

/// The generated LedgerAuditPolicy's reaction, written by hand on
/// angzarr-router's `PolicyDispatch`: each Noted audits the ledger's root.
/// What it declares of itself is not read: registered by the generated
/// policy's name, its name, sources, target and sends are its generated
/// descriptor's, which the kernel holds its outputs to.
pub fn ledger_audit() -> PolicyDispatch {
    PolicyDispatch::new(crate::names::LEDGERAUDITPOLICY).on_event(
        "ledger",
        &crate::wire::Noted::full_name(),
        |_event, page| {
            let root = page.cover.and_then(|cover| cover.root.clone());
            let audit = angzarr_embedded::markup::pack_message(&crate::domain::RunAudit {});
            Ok(vec![policy::command(root, audit)])
        },
    )
}
