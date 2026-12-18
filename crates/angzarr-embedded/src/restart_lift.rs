//! A start's catch-up of the handlers their park marks do not halt
//! (decisions 14.168 and 14.176; C-1207).
//!
//! A halt is read from the park marks, running or restarted alike, so a
//! start re-derives nothing: a handler with more streams parked than its
//! park bound (under HALT, any) is halted, and one within it is not. A
//! release that lifts a halt catches its handler up on every stream it is
//! behind on ([`Kernel::delete_dead_letter`]'s release, C-1162), since the
//! events of its other streams were dropped while it was halted; a crash
//! between the release and that catch-up leaves them unread. So each
//! handler with at least one stream parked and no halt catches up every
//! stream it is behind on at the start ([`Kernel::catch_up`] of
//! [`Scope::Behind`]), and its halt is gauged as the marks have it.
//! A handler with no letter reads no event and lists no stream; one its
//! marks halt reads nothing. Its park marks alone are read to tell which.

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
    /// this kernel's memory serves subscribes) whose park marks in `store`
    /// hold a stream of it and do not halt it, caught up on every stream
    /// it is behind on, at `sampled`, in turn (see the module). A handler
    /// with no stream parked, or halted by its marks, is left as it is,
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
    /// park marks hold it and do not halt it, its halt gauged as they have
    /// it; `None` when it is not caught up. A store that cannot say which
    /// marks hold it is the answer.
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
        if held.is_empty() {
            return None;
        }
        let halted = self.failure_setting(handler).halts_at(held.len());
        self.metrics.handler_halted(handler, halted);
        if halted {
            return None;
        }
        let behind = Scope::Behind(CatchUpBehind { aggregate: None });
        Some(self.catch_up(store, handler, behind, sampled).await)
    }
}

#[cfg(test)]
#[path = "restart_lift.test.rs"]
mod tests;
