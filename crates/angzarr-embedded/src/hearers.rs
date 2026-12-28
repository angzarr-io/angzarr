//! [`OutboxHearers`]: who has to hear of what the kernel saves, so that the store keeps for
//! each what it has not had yet.

use angzarr_ports::Hearer;

use super::settings::Settings;

/// The event handlers of an application, as a save or a purge names them.
#[derive(Clone, Copy)]
pub(crate) struct OutboxHearers<'s> {
    settings: &'s Settings,
}

impl<'s> OutboxHearers<'s> {
    pub(crate) fn of(settings: &'s Settings) -> OutboxHearers<'s> {
        OutboxHearers { settings }
    }

    /// Those that follow `aggregate`, a policy and a reactor with the start time that the
    /// host gave it. Whether they run now is not asked: one that is stopped or suspended
    /// has what it missed kept.
    pub(crate) fn following<'a>(&'a self, aggregate: &'a str) -> Vec<Hearer<'a>> {
        let registry = self.settings.registry();
        let reacting = registry.all_policies().map(|policy| {
            let from = self.settings.start_time(policy.name());
            (policy.name(), policy.sources(), from)
        });
        let projecting = (registry.projectors().iter())
            .map(|projector| (&*projector.name, &projector.sources[..], None));
        let follows = |sources: &[String]| sources.iter().any(|source| source == aggregate);
        (reacting.chain(projecting))
            .filter(|(_, sources, _)| follows(sources))
            .map(|(name, _, from)| Hearer {
                name,
                aggregate,
                from,
            })
            .collect()
    }
}
