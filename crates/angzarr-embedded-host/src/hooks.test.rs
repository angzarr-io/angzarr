//! Where a test holds every supervisor, to force an interleaving rather
//! than wait for it, and hears what it does: a host's observer
//! ([`Launcher::observed_by`]), where a test moves it, its time
//! ([`Host::launcher`](crate::Host::launcher)), and where a test reads them back, its
//! metrics ([`Launcher::metrics`]), as a host gives them.

use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;

use tonic_health::pb::health_check_response::ServingStatus;

use angzarr_embedded::angzarr_ports::metrics::Recorder;

use crate::clock::ManualClock;
use crate::error::HostError;
use crate::host::{Launcher, Observer, SupervisorEvent, Verdict};

/// What a test holds its supervisors at, and hears from them: nothing
/// until set.
#[derive(Clone, Default)]
pub(crate) struct Hooks {
    /// Awaited by a supervisor once it has told `start` its first child is
    /// up, before it does anything else.
    pub(crate) reported_up: Option<Arc<tokio::sync::Notify>>,
    /// Told, by a supervisor, each health status it has acted on: `true`
    /// once it has published its child's connection, `false` once it has
    /// withdrawn it.
    pub(crate) applied: Option<Sender<bool>>,
    /// The host's time, which the test moves; tokio's when unset.
    pub(crate) clock: Option<Arc<ManualClock>>,
    /// Told, by a supervisor, each verdict it reaches on its child's health
    /// once it is up (a check's, or its health watch's), once it has acted
    /// on it: published or withdrawn the child, or stopped it.
    pub(crate) judged: Option<Sender<Verdict>>,
    /// Awaited by a supervisor once a running child has ended (exited, or
    /// stopped for its liveness), before it launches another.
    pub(crate) relaunching: Option<Arc<tokio::sync::Notify>>,
    /// Told, by a supervisor, each child process it has launched, as it
    /// launches it.
    pub(crate) launched: Option<Sender<()>>,
    /// Told, by a starting child's readiness, each health status a check
    /// answers before it is ready.
    pub(crate) starting: Option<Sender<ServingStatus>>,
    /// Told, by a supervisor, why a child it launched again (once its first
    /// came up) did not come up or was refused, once it has stopped it.
    pub(crate) relaunch_failed: Option<Sender<HostError>>,
    /// Told, by a supervisor, why it stopped a running child that breaks
    /// the protocol, once it has stopped it.
    pub(crate) misconfigured: Option<Sender<HostError>>,
    /// Told, by a supervisor, the restart backoff's delay before each
    /// launch it waits for, as it begins to wait it out.
    pub(crate) restart_delayed: Option<Sender<Duration>>,
    /// What the host measures through, for the test to read back.
    pub(crate) metrics: Option<Arc<Recorder>>,
    /// What the host's tasks log, for the test to read back.
    pub(crate) logged: Option<angzarr_embedded::testing::Logged>,
}

impl Hooks {
    /// The host's time: the test's clock when it has one, else tokio's.
    pub(crate) fn time(&self) -> Arc<dyn angzarr_embedded::Time> {
        match &self.clock {
            Some(clock) => clock.clone(),
            None => Arc::new(crate::TokioTime::new()),
        }
    }

    /// `launcher`, its supervisors held and heard at these hooks.
    pub(crate) fn on(self, launcher: Launcher) -> Launcher {
        let launcher = match &self.metrics {
            Some(metrics) => launcher.metrics(metrics.clone()),
            None => launcher,
        };
        let launcher = match &self.logged {
            Some(logged) => launcher.spawn_on(Arc::new(crate::counted::Logging(logged.clone()))),
            None => launcher,
        };
        launcher.observed_by(self.observer())
    }

    /// The observer that tells and holds where these hooks say.
    pub(crate) fn observer(self) -> Observer {
        Arc::new(move |_: &str, event: &SupervisorEvent<'_>| {
            let held = match event {
                SupervisorEvent::ReportedUp => self.reported_up.clone(),
                SupervisorEvent::Relaunching => self.relaunching.clone(),
                _ => {
                    self.told(event);
                    None
                }
            };
            Box::pin(async move {
                if let Some(hold) = held {
                    hold.notified().await;
                }
            })
        })
    }

    /// `event` told to the hook that listens for it.
    fn told(&self, event: &SupervisorEvent<'_>) {
        match event {
            SupervisorEvent::Launched => tell(&self.launched, ()),
            SupervisorEvent::Starting(name) => {
                let status = ServingStatus::from_str_name(name).expect("a health status");
                tell(&self.starting, status);
            }
            SupervisorEvent::Applied(serving) => tell(&self.applied, *serving),
            SupervisorEvent::Judged(verdict) => tell(&self.judged, *verdict),
            SupervisorEvent::RelaunchFailed(error) => {
                tell(&self.relaunch_failed, (*error).clone());
            }
            SupervisorEvent::Misconfigured(error) => tell(&self.misconfigured, (*error).clone()),
            SupervisorEvent::RestartDelayed(delay) => tell(&self.restart_delayed, *delay),
            _ => {}
        }
    }
}

/// `value` sent where `to` says, when it says anywhere; a test gone
/// listening is no failure of the supervisor's.
fn tell<T>(to: &Option<Sender<T>>, value: T) {
    if let Some(to) = to {
        let _ = to.send(value);
    }
}
