//! A process that is attached to and hangs: its connection stays open and nothing comes of
//! it, so only its health says so. It is asked what a child is asked, by the same code
//! ([`checked`]), and judged by the same threshold ([`Vitals`]).
//!
//! While it hangs it is given no work: a business process as one that is away
//! (`RUNTIME_CONDITION_UNREGISTERED`: not ready, still live), an upcaster as one that is
//! away too (`RUNTIME_CONDITION_UPCASTER_UNAVAILABLE`), with one alert. Once it answers it
//! goes on, on the connection that it has, whose end alone could say that it is another.
//! It is never stopped from here: whoever runs it is told that it hangs
//! ([`Attach::hangs`]), and restarts it. A long call is no hang, so long as the process
//! answers beside it.
//!
//! One whose health does not know the question is refused, as a child is stopped for it:
//! it gets no work until its connection has ended. It is not said to hang, for a restart
//! would bring the same program back.

use std::sync::{Arc, Mutex, PoisonError};

use angzarr_proto::v1::{ComponentDescriptor, RuntimeCondition};
use tokio::sync::watch;
use tonic::transport::Channel;

use super::{Attach, Keeper};
use crate::config::Supervision;
use crate::error::HostError;
use crate::host::{SupervisorEvent, Verdict};
use crate::remote::causes;
use crate::rpc::Ended;
use crate::vitals::{alive, checked, not_alive, Vitals};

/// Whether each of the processes that are attached to hangs, now and at each change: for
/// whoever runs them, who alone can restart them. One that is not there, or has ended,
/// does not.
#[derive(Clone, Debug, Default)]
pub struct Hangs {
    logic: Arc<watch::Sender<bool>>,
    upcaster: Arc<watch::Sender<bool>>,
}

impl Hangs {
    /// The component's own process.
    pub fn logic(&self) -> watch::Receiver<bool> {
        self.logic.subscribe()
    }

    /// Its upcaster.
    pub fn upcaster(&self) -> watch::Receiver<bool> {
        self.upcaster.subscribe()
    }
}

impl Attach {
    /// Whether the processes hang, shared: there before [`Attach::start`], as
    /// [`Attach::runtime_conditions`] is.
    pub fn hangs(&self) -> Hangs {
        self.hangs.clone()
    }
}

/// What a kept process is, and is given work as.
pub(super) enum Holds {
    Logic,
    Upcaster(ComponentDescriptor),
}

/// One process's health over its connections.
pub(super) struct Pulse {
    supervision: Supervision,
    vitals: Mutex<Vitals>,
    hangs: Arc<watch::Sender<bool>>,
}

impl Pulse {
    /// That of the process, or of its `upcaster`.
    pub(super) fn of(attach: &Attach, upcaster: bool) -> Pulse {
        Pulse {
            supervision: attach.supervision.clone(),
            vitals: Mutex::new(Vitals::new(&attach.supervision)),
            hangs: Arc::clone(match upcaster {
                true => &attach.hangs.upcaster,
                false => &attach.hangs.logic,
            }),
        }
    }

    /// Nothing is held against the process that comes next, or that has just answered.
    pub(super) fn anew(&self) {
        self.vitals().launched();
        self.hangs(false);
    }

    /// Whether it counts as alive, now that it has been seen `live`, or not.
    fn judged(&self, live: bool, now: std::time::Duration) -> bool {
        let is_up = self.vitals().seen(live, now) == Verdict::Up;
        self.hangs(!is_up);
        is_up
    }

    fn vitals(&self) -> std::sync::MutexGuard<'_, Vitals> {
        self.vitals.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn hangs(&self, now: bool) {
        self.hangs
            .send_if_modified(|hangs| std::mem::replace(hangs, now) != now);
    }
}

impl Keeper {
    /// The process on `channel`, which did not describe itself, asked whether it is alive:
    /// the system takes connections for one that hangs from its start on.
    pub(super) async fn still_alive(&self, channel: &Channel) {
        match alive(&self.pulse.supervision, channel, &self.clock).await {
            Ok(live) => {
                self.pulse.judged(live, self.clock.now());
            }
            Err(_) => self.pulse.anew(),
        }
    }

    /// The process, given work on `channel` already, asked every check interval until its
    /// connection has `ended`: given none while it hangs. Whether it was given some to the
    /// end.
    pub(super) async fn held(&self, channel: &Channel, mut ended: Ended, holds: &Holds) -> bool {
        let mut given = true;
        loop {
            let live = tokio::select! {
                biased;
                _ = &mut ended => break,
                live = checked(&self.pulse.supervision, channel, &self.clock) => live,
            };
            let live = match live {
                Ok(live) => live,
                Err(code) => {
                    self.unserved(code, given, holds).await;
                    let _ = ended.await;
                    given = false;
                    break;
                }
            };
            let is_up = self.pulse.judged(live, self.clock.now());
            if std::mem::replace(&mut given, is_up) != is_up {
                self.changed(is_up, channel, holds).await;
            }
            let verdict = if is_up { Verdict::Up } else { Verdict::Down };
            self.told(SupervisorEvent::Judged(verdict)).await;
        }
        self.pulse.anew();
        given
    }

    /// The process given its work again, or none from here on.
    async fn changed(&self, is_up: bool, channel: &Channel, holds: &Holds) {
        match is_up {
            true => {
                // As before: the same process, on the same connection.
                let _ = self.given(channel.clone(), holds);
            }
            false => {
                let error = not_alive(self.component.get(), &self.pulse.supervision);
                self.withdrawn(&error, holds);
            }
        }
        self.told(SupervisorEvent::Applied(is_up)).await;
    }

    /// The process, which answered that it does not serve its liveness, by the name of
    /// that `code`: refused.
    async fn unserved(&self, code: &'static str, given: bool, holds: &Holds) {
        let mut error = not_alive(self.component.get(), &self.pulse.supervision);
        if let HostError::NotServing { status, .. } = &mut error {
            *status = code.to_string();
        }
        self.withdrawn(&error, holds);
        if given {
            self.told(SupervisorEvent::Applied(false)).await;
        }
        self.told(SupervisorEvent::Misconfigured(&error)).await;
    }

    /// `channel` as the way to the process: work goes there from here on. Refused is an
    /// upcaster that is none of this component.
    pub(super) fn given(
        &self,
        channel: Channel,
        holds: &Holds,
    ) -> Result<(), angzarr_embedded::Misconfigured> {
        self.link.publish(channel);
        match holds {
            Holds::Logic => {
                (self.conditions).clear(RuntimeCondition::Unregistered, "");
                Ok(())
            }
            Holds::Upcaster(descriptor) => self.link.describe_upcaster(descriptor.clone()),
        }
    }

    /// No work from here on, for `error`: an alert.
    fn withdrawn(&self, error: &HostError, holds: &Holds) {
        match holds {
            Holds::Logic => {
                self.link.withdraw(causes::NOT_SERVING);
                let place = self.place.to_string();
                angzarr_embedded::log::not_alive((self.component.get(), &place), error);
                self.unregistered(Some(error));
            }
            Holds::Upcaster(_) => {
                self.link.withdraw_upcaster(causes::NOT_SERVING);
                self.upcaster_stays_away(error);
            }
        }
    }
}

#[cfg(test)]
#[path = "hangs.test.rs"]
mod tests;
