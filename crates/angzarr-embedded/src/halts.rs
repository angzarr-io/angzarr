//! Who is waiting and why: a handler's streams parked by their letters, the
//! handler halted by how many are, and the streams it holds in memory at a
//! failure no letter records. Whether a step is handed ([`Kernel::stopped`]),
//! the park set at a failure, and the halt alerted when that park halts the
//! handler.

use angzarr_ports::metrics::Metrics;
use angzarr_proto::v1::Cover;

use super::dead_letter::CallLetters;
use super::failures::{FailureSetting, OnHandlerFailure, RuntimeMemory};
use super::handle::Kernel;
use super::log;
use super::registry::Registry;
use super::store::{Parking, Store, StoreError, StorePort};

impl Kernel {
    /// Whether event handler `handler`, its position at `position` on
    /// `stream`, is handed nothing there (decision 14.163): its stream
    /// parked, or the handler halted, under its failure setting. What a
    /// bus serving it asks before each step.
    pub(crate) async fn stopped<S: Store>(
        &self,
        store: &S,
        handler: &str,
        stream: &Cover,
        position: u64,
    ) -> Result<bool, StoreError> {
        let letters = CallLetters::new(self.settings.dead_letters(), None);
        let mut port = self.port(store, &letters);
        self.stopped_in(&mut port, (handler, stream, position))
            .await
    }

    /// Whether `handler`, at `position` on `stream`, is handed nothing
    /// there, as `port`'s store says ([`Kernel::stopped`]): never at the
    /// letter a replay re-delivers; its stream parked (its park mark names
    /// a letter, whatever the setting now: decision 14.168); or the
    /// handler halted ([`Kernel::halted_in`]).
    pub(crate) async fn stopped_in<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        (handler, stream, position): (&str, &Cover, u64),
    ) -> Result<bool, StoreError> {
        let replays = (self.replaying.as_ref())
            .is_some_and(|r| r.handler == handler && &r.stream == stream && r.position == position);
        if replays {
            return Ok(false);
        }
        if port.parked(handler, stream).await? {
            return Ok(true);
        }
        self.halted_in(port, handler).await
    }

    /// Whether event handler `handler` is halted now (decisions 14.163 and
    /// 14.176): its streams parked, as the park marks in `port`'s store
    /// stand, call for a halt under its failure setting. Read, never
    /// remembered: running and restarted alike.
    pub(crate) async fn halted_in<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        handler: &str,
    ) -> Result<bool, StoreError> {
        let sources = halt_sources(self.registry(), &self.memory, handler);
        let setting = self.failure_setting(handler);
        halted_by_marks(port, handler, (setting, &sources)).await
    }

    /// The halt alerted and gauged when the write that has just parked a
    /// stream of `handler`'s leaves it halted ([`alert_if_halted`]).
    pub(crate) async fn alert_halted<S: Store>(&self, port: &mut StorePort<'_, S>, handler: &str) {
        let sources = halt_sources(self.registry(), &self.memory, handler);
        let setting = self.failure_setting(handler);
        alert_if_halted(port, handler, (setting, &sources), self.measured_by()).await;
    }

    /// Projector `name`'s stream `stream` held at its letter (decisions
    /// 14.163 and 14.168): the letter kept, where its run starts, parking
    /// the stream in the same write, then the halt alerted when the letter
    /// halts it; the position is not moved. A letter not kept leaves the
    /// run owed, handed again, and halts nothing.
    pub(crate) async fn held_at_letter<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        name: &str,
        stream: &Cover,
    ) -> Result<(), StoreError> {
        let park = Parking {
            handler: name,
            stream,
            at: None,
        };
        port.park_letters(None, Some(park)).await?;
        self.alert_halted(port, name).await;
        Ok(())
    }

    /// Whether event handler `component`, `held` of its streams parked (its
    /// park marks), is halted (decisions 14.163, 14.168 and 14.176): under
    /// HALT if any is, under PARK if more are than its park bound. What a
    /// host reports as HALTED: a function of the marks alone, running or
    /// restarted.
    pub fn halted(&self, component: &str, held: usize) -> bool {
        self.failure_setting(component).halts_at(held)
    }

    /// The streams event handler `component`, run inline, holds in memory
    /// at a retryable failure it did not retry (decision 14.165): no
    /// letter records them. What a host names among its held streams.
    pub fn held_in_memory(&self, component: &str) -> Vec<Cover> {
        self.memory.held_streams(component)
    }
}

/// The aggregates event handler `handler` reads, over which its park
/// marks are counted: the registry's, else those of the bus `memory`
/// holds that serves it; none when neither knows it.
pub(crate) fn halt_sources(
    registry: &Registry,
    memory: &RuntimeMemory,
    handler: &str,
) -> Vec<String> {
    match registry.sources_of(handler) {
        sources if !sources.is_empty() => sources,
        _ => (memory.served_by(handler))
            .and_then(|standing| standing.sources(handler))
            .unwrap_or_default(),
    }
}

/// Whether `handler`, under `setting`, is halted now (decision 14.176):
/// its streams of `sources` that the park marks `port` reads hold call
/// for a halt. Under SKIP nothing is read: SKIP never halts.
pub(crate) async fn halted_by_marks<S: Store>(
    port: &mut StorePort<'_, S>,
    handler: &str,
    (setting, sources): (FailureSetting, &[String]),
) -> Result<bool, StoreError> {
    if setting.mode == OnHandlerFailure::Skip {
        return Ok(false);
    }
    let held = port.held_streams(handler, sources).await?;
    Ok(setting.halts_at(held.len()))
}

/// `handler`'s halt alerted (decision 14.163) and gauged on `metrics`
/// (`angzarr.handler_halted`, decision 14.164: no probe shows a halt)
/// when the write that has just parked one of its streams leaves it
/// halted under `setting`: its parked streams of `sources`, read after
/// the write, call for it (decision 14.176). A release landing before the
/// read may leave it within its bound: then it is not halted, and nothing
/// is alerted. A store that cannot be read alerts nothing; its failure is
/// the next read's.
pub(crate) async fn alert_if_halted<S: Store>(
    port: &mut StorePort<'_, S>,
    handler: &str,
    (setting, sources): (FailureSetting, &[String]),
    metrics: &dyn Metrics,
) {
    if setting.mode == OnHandlerFailure::Skip {
        return;
    }
    let Ok(held) = port.held_streams(handler, sources).await else {
        return;
    };
    if setting.halts_at(held.len()) {
        log::halted(handler, setting.park_bound.get(), held.len());
        metrics.handler_halted(handler, true);
    }
}
