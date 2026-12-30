//! [`OutboxHearers`]: who has to hear of what the kernel saves, so that the store keeps for
//! each what it has not had yet.

use angzarr_ports::Hearer;

use super::publish::PUBLISHER;
use super::settings::Settings;

/// The event handlers of an application, and what sends its events to a broker, as a save
/// or a delete names them.
#[derive(Clone, Copy)]
pub(crate) struct OutboxHearers<'s> {
    settings: &'s Settings,
}

impl<'s> OutboxHearers<'s> {
    pub(crate) fn of(settings: &'s Settings) -> OutboxHearers<'s> {
        OutboxHearers { settings }
    }

    /// Those that follow `aggregate`, the publisher whichever it is. Whether they run now is not asked: one that is stopped
    /// or suspended has what it missed kept. Nor is a start time, which the handler looks at
    /// itself: what is older goes as it passes over that.
    pub(crate) fn following<'a>(&'a self, aggregate: &'a str) -> Vec<Hearer<'a>> {
        let registry = self.settings.registry();
        let reacting = (registry.all_policies()).map(|policy| (policy.name(), policy.sources()));
        let projecting = (registry.projectors().iter()).map(|one| (&*one.name, &one.sources[..]));
        let follows = |sources: &[String]| sources.iter().any(|source| source == aggregate);
        let handlers = (reacting.chain(projecting)).filter(|(_, sources)| follows(sources));
        let publisher = self.settings.publishes().map(|_| PUBLISHER);
        (handlers.map(|(name, _)| name).chain(publisher))
            .map(|name| Hearer { name, aggregate })
            .collect()
    }
}
