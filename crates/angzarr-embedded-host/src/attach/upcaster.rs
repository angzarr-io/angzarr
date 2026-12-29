//! The upcaster beside the business process that is attached to: a second process, at a
//! place of its own ([`Attach::upcaster`]), which brings the component's old events to
//! their present form.
//!
//! Nothing waits for it, the start neither: until it is described, and whenever it is
//! away, only what is of an old type waits (of a policy, a projector or a reactor every
//! event does until it is first described), and the runtime stays ready
//! (`RUNTIME_CONDITION_UPCASTER_UNAVAILABLE`). A try that fails is logged as one of the
//! business process is, but that a whole outage is one alert, once the quick tries are
//! spent. What it says that it is, the kernel checks: whatever is no upcaster of this
//! component is refused there with an alert, and asked again once its connection has
//! ended.

use std::convert::Infallible;
use std::sync::{Arc, Mutex, OnceLock};

use angzarr_embedded::log::NotDescribed;
use angzarr_embedded::Spawn;
use angzarr_proto::v1::{component_descriptor::Kind, ComponentDescriptor};
use tokio::sync::oneshot;

use super::{Attach, Holds, Keeper, Named, Place, Pulse};
use crate::config::ComponentKindConfig;
use crate::error::HostError;
use crate::host::{hosted, ChildExit, End, Supervised, SupervisorEvent};
use crate::remote::{causes, Link, Timed};

/// An upcaster that is kept already, its component not known yet.
pub(super) struct Beside {
    component: Arc<Named>,
    link: Arc<Link>,
    stop: oneshot::Sender<()>,
    ended: oneshot::Receiver<ChildExit>,
}

impl Attach {
    /// The component's upcaster, which serves at `place`: none until given. A start does
    /// not wait for it.
    pub fn upcaster(mut self, place: Place) -> Attach {
        self.upcaster = Some(place);
        self
    }

    /// The upcaster at `place` kept from here on.
    pub(super) fn beside(&self, place: Place, spawn: &Arc<dyn Spawn>) -> Beside {
        let link = Arc::new(Link::default());
        let component = Arc::new(Named {
            place: place.to_string(),
            name: OnceLock::new(),
        });
        let keeper = self.keeper(
            (Arc::clone(&component), place),
            spawn,
            Arc::clone(&link),
            Pulse::of(self, true),
        );
        let (stop, stopped) = oneshot::channel();
        let (end, ended) = oneshot::channel();
        spawn.spawn(Box::pin(async move {
            keeper.run_upcaster(stopped).await;
            let _ = end.send(ChildExit::LetGo);
        }));
        Beside {
            component,
            link,
            stop,
            ended,
        }
    }
}

impl Beside {
    /// It as the upcaster of the component that `descriptor` describes.
    pub(super) fn of(self, descriptor: &ComponentDescriptor, timed: Timed) -> Supervised {
        let name = format!("{}-upcaster", descriptor.name);
        let _ = self.component.name.set(name.clone());
        let upcasts = match &descriptor.kind {
            Some(Kind::Aggregate(aggregate)) => aggregate.aggregate.clone(),
            // An event handler's own.
            _ => descriptor.name.clone(),
        };
        let parts = (name.clone(), Default::default(), self.link, timed);
        Supervised {
            name,
            hosted: hosted(ComponentKindConfig::Upcaster, parts, upcasts),
            stop: Mutex::new(Some(self.stop)),
            ended: tokio::sync::Mutex::new(End::Awaited(self.ended)),
        }
    }
}

impl Keeper {
    /// Keeps the upcaster described until `stop`, as [`Keeper::run`] does the business
    /// process.
    async fn run_upcaster(self, stop: oneshot::Receiver<()>) {
        tokio::select! {
            biased;
            _ = stop => {}
            never = self.upcaster_kept() => match never {},
        }
        self.link.withdraw_upcaster(causes::NOT_RUNNING);
    }

    async fn upcaster_kept(&self) -> Infallible {
        let mut failed: u32 = 0;
        loop {
            failed = self.upcaster_turn(failed).await;
            self.pause(failed).await;
        }
    }

    /// The upcaster dialled, asked, and its rules held, until its connection ends; how
    /// many turns in a row have brought none, `failed` before.
    async fn upcaster_turn(&self, failed: u32) -> u32 {
        let failing = failed.saturating_add(1);
        let (channel, ended, descriptor) = match self.described().await {
            Ok(described) => described,
            Err(error) => {
                self.upcaster_away(failing, &error).await;
                return failing;
            }
        };
        let holds = Holds::Upcaster(descriptor);
        if let Err(cause) = self.given(channel.clone(), &holds) {
            let refused = HostError::Descriptor {
                aggregate: self.component.get().to_string(),
                cause,
            };
            self.told(SupervisorEvent::Misconfigured(&refused)).await;
            // Its end says that the process may be another.
            let _ = ended.await;
            self.link.withdraw_upcaster(causes::NOT_RUNNING);
            return failing;
        }
        self.told(SupervisorEvent::Applied(true)).await;
        let given = self.held(&channel, ended, &holds).await;
        self.link.withdraw_upcaster(causes::NOT_RUNNING);
        if given {
            self.told(SupervisorEvent::Applied(false)).await;
        }
        0
    }

    /// The `failed`th try in a row, which failed: an alert once the quick tries are
    /// spent, one for the whole outage.
    async fn upcaster_away(&self, failed: u32, error: &HostError) {
        let alert = self.quick_tries_spent(failed);
        let place = self.place.to_string();
        let never = *self.link.generation.borrow() == 0;
        let level = match error {
            HostError::DescribeUnreached { .. } if never => NotDescribed::StillToCome,
            _ => NotDescribed::Away,
        };
        angzarr_embedded::log::not_described((self.component.get(), &place), failed, level, error);
        if alert {
            self.upcaster_stays_away(error);
        }
        self.told(SupervisorEvent::NotDescribed { error, alert })
            .await;
    }
}

impl Keeper {
    /// The upcaster alerted as away for `error`, once for one outage.
    pub(super) fn upcaster_stays_away(&self, error: &HostError) {
        if let Some(upcaster) = &self.link.registered().upcaster {
            upcaster.stays_away(error);
        }
    }
}

#[cfg(test)]
#[path = "upcaster.test.rs"]
mod tests;
