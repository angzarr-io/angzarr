//! A restart's catch-up of the handlers their park marks no longer halt
//! (decisions 14.165 and 14.168; C-1207; the owner's ruling of
//! 2026-12-16).
//!
//! A halt lives only in the runtime's memory, so a restart re-derives it
//! from the park marks alone: a handler that has parked more streams than
//! its park bound is halted again, and one with none parked or within the
//! bound is not. The restart cannot tell a halt that lifted from a handler
//! that never halted, so the rule is over what the marks say. Each
//! handler with at least one stream parked within its bound catches up every
//! stream it is behind on at that moment ([`Kernel::catch_up`] of
//! [`Scope::Behind`]), as the admin lift of a halt does
//! ([`Kernel::delete_dead_letter`]'s release, C-1162): the events dropped
//! while it was halted are read again. A handler with no letter reads no
//! event and lists no stream (C-1211); one still past its bound stays
//! halted and reads nothing. Its park marks alone are read to tell which.

use super::catch_up::CatchUpError;
use super::*;
use angzarr_ports::{Changes, FeedCursors, ListStreams, Processed};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, StreamCatchUp};

/// One handler a restart caught up: its name, and the catch-up's answer.
#[derive(Debug)]
pub struct Lifted {
    /// The event handler's registered name (or its bus subscription's).
    pub handler: String,
    /// What its catch-up of every stream it is behind on came to.
    pub caught: Result<Vec<StreamCatchUp>, CatchUpError>,
}

impl<'k> Kernel<'k> {
    /// At a restart, every event handler (the registry's, and each a bus
    /// this kernel's memory serves subscribes) whose letters in `store`
    /// hold it within its park bound, caught up on every stream it is
    /// behind on, at `sampled`, in turn (see the module). A handler with
    /// no letter holding it, or halted by its letters, is left as it is,
    /// none of its events read. A store that keeps no letters lifts none.
    pub async fn lift_at_restart<
        S: Store + crate::Outbox + ListStreams + Processed + Changes + FeedCursors,
    >(
        &self,
        store: &S,
        sampled: &Sampled,
    ) -> Vec<Lifted> {
        let mut lifted = Vec::new();
        for handler in self.event_handlers() {
            if let Some(caught) = self.lifted(store, &handler, sampled).await {
                lifted.push(Lifted { handler, caught });
            }
        }
        lifted
    }

    /// Every event handler's name: the registry's projectors, policies and
    /// process managers, then each a served bus subscribes.
    fn event_handlers(&self) -> Vec<String> {
        let registry = self.registry;
        let projectors = registry.projectors().iter().map(|p| p.name.clone());
        let policies = registry.all_policies().map(|p| p.name().to_string());
        let managers = registry.all_managers().map(|m| m.name.clone());
        let mut names: Vec<String> = projectors.chain(policies).chain(managers).collect();
        for served in self.memory.served_names() {
            if !names.contains(&served) {
                names.push(served);
            }
        }
        names
    }

    /// `handler` caught up on every stream it is behind on, when its
    /// park marks hold it and do not halt it; `None` when it is not caught
    /// up. A store that cannot say which marks hold it is the answer.
    async fn lifted<S: Store + crate::Outbox + ListStreams + Processed + Changes + FeedCursors>(
        &self,
        store: &S,
        handler: &str,
        sampled: &Sampled,
    ) -> Option<Result<Vec<StreamCatchUp>, CatchUpError>> {
        let sources = match self.registry.sources_of(handler) {
            sources if !sources.is_empty() => sources,
            _ => self.memory.served_by(handler)?.sources(handler)?,
        };
        let letters = CallLetters::new(self.dead_letters, None);
        let held = match self
            .port(store, &letters)
            .held_streams(handler, &sources)
            .await
        {
            Ok(held) => held,
            Err(cause) => return Some(Err(CatchUpError::StoreUnavailable { cause })),
        };
        let setting = self.failure_setting(handler);
        if held.is_empty() || (self.memory).settle(handler, (setting, held.len()), self.metrics) {
            return None;
        }
        let behind = Scope::Behind(CatchUpBehind { aggregate: None });
        Some(self.catch_up(store, handler, behind, sampled).await)
    }
}

#[cfg(test)]
#[path = "restart_lift.test.rs"]
mod tests;
