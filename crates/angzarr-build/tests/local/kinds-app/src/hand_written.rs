//! Components written by hand beside the generated ones, naming nothing of
//! the generator's but the domain layer's types and the names
//! (`crate::names`): a projector, angzarr-router's `ProjectorHandler`
//! registered with `Registry::projector_handler`, and a policy on the
//! kernel's `Policy` standing in for the generated one under its name.

use angzarr_embedded::Any;
use angzarr_embedded::markup::{Commands, Policy, PolicyContext, Report, TypeName, decode_message};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::router::ProjectorHandler;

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

/// The generated LedgerAuditPolicy's reaction, written by hand against the
/// kernel's `Policy`: each Noted audits the ledger's root.
#[derive(Clone, Debug, Default)]
pub struct LedgerAudit;

impl Policy for LedgerAudit {
    const NAME: &'static str = crate::names::LEDGERAUDITPOLICY;
    type Sources = crate::adapters::LedgerState;
    type Target = crate::adapters::AuditState;
    const EVENTS: &'static [TypeName] = &[TypeName::of::<crate::wire::Noted>()];
    const SENDS: &'static [TypeName] = &[TypeName::of::<crate::wire::Audit>()];

    fn on_event(
        &self,
        event: &Any,
        ctx: &PolicyContext,
    ) -> Result<Option<Commands<Self::Target>>, Report> {
        match decode_message::<crate::domain::Noted>(event) {
            Ok(Some(_)) => {
                let audit = Commands::none().to(ctx.source_root().clone(), crate::domain::Audit {});
                Ok(Some(audit))
            }
            Ok(None) => Ok(None),
            Err(error) => Err(Report::of(&error)),
        }
    }
}
