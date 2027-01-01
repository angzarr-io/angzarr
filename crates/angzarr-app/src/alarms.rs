//! The alarms that a component sets: commands to the scheduler, which is a package's.

use angzarr_embedded::Registry;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded_host::{Configured, HostError};

/// How the types of the messages begin that the scheduler takes.
const ALARMS: &str = "io.angzarr.scheduler.";

/// The aggregate of the scheduler's.
const SCHEDULER: &str = "scheduler";

/// Refuses a component of `application`, all of them registered and no package to come, that
/// sets alarms which would never go off: its scheduler is not here, nor reached elsewhere.
pub(crate) fn go_off(application: &mut Configured) -> Result<(), HostError> {
    let registry = application.registry();
    let mut elsewhere = registry.catalog().remotes();
    match sets_alarms(registry) {
        Some(component) if !elsewhere.any(|one| one == SCHEDULER) => {
            let component = component.to_string();
            Err(HostError::NoScheduler { component })
        }
        _ => Ok(()),
    }
}

/// The first component of `registry` that sets alarms.
fn sets_alarms(registry: &Registry) -> Option<&str> {
    let sends = |sends: &[String]| sends.iter().any(|sent| sent.starts_with(ALARMS));
    let mut all = registry.descriptors().iter();
    let sets = all.find(|component| match &component.kind {
        Some(Kind::Policy(policy)) => sends(&policy.sends),
        Some(Kind::Reactor(reactor)) => sends(&reactor.sends),
        _ => false,
    });
    sets.map(|component| component.name.as_str())
}
