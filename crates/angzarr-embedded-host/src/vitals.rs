//! A child's health as its supervisor judges it: the child protocol's
//! supervision (angzarr-project's `docs/design/child-protocol.md`, section
//! 8; decision 14.63).
//!
//! A child serves two named statuses (decision 14.164): its readiness,
//! `angzarr-readiness`, which only withdraws it, and its liveness,
//! `angzarr-liveness`, which restarts it. Every check interval the
//! supervisor sends the child a [grpc.health.v1] `Check` of its liveness,
//! within a deadline ([`asked`]), beside the health watches it holds from
//! when it was first ready on: a child wedged with its watch still SERVING
//! answers no check. Each time it sees the child's liveness, by a check or
//! its watch, it asks [`Vitals::seen`] what to do: keep it (up, a failure
//! below the failure threshold included), withdraw it (down: unhealthy,
//! its calls failing retryably), restart it (unhealthy for its whole
//! grace, unbroken, after the restart backoff's delay, [`restart_delay`]),
//! or give it up (so, past its component's restart limit: it stays down). A child whose health answers
//! a name NOT_FOUND, or UNIMPLEMENTED, breaks the protocol ([`Answer::Unserved`]).
//!
//! The checks run on a [`Clock`]: the host's time
//! ([`Host::launcher`](crate::Host::launcher)), in a test one
//! the test moves itself.
//!
//! [grpc.health.v1]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#grpc-health

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::runtime_readiness::LIVENESS_SERVICE;
use tonic::transport::Channel;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use crate::config::{signed, Supervision};
use crate::error::HostError;
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{Backoff, Time};

/// What the supervisor does with a child whose health it has just seen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Healthy: its calls are sent to it.
    Up,
    /// Unhealthy, within its grace: it is sent no call.
    Down,
    /// Unhealthy for its whole grace: stop it and launch another.
    Restart,
    /// Unhealthy for its whole grace once its component has been
    /// restarted as often as its limit: stop it, and launch none.
    GiveUp,
}

/// One component's health over its children's lives: how long its
/// current child has been unhealthy or healthy, and how many children it
/// has restarted for their health since its count last cleared.
pub(crate) struct Vitals {
    grace: Duration,
    limit: u32,
    /// How many liveness failures in a row make the child down (C-1202).
    threshold: u32,
    /// The liveness failures in a row of the current child.
    failures: u32,
    /// How long a child must be healthy, unbroken, for the count to clear
    /// (decision 14.67).
    reset: Duration,
    restarts: u32,
    /// When the current child was first seen unhealthy, unbroken since;
    /// `None` while it is healthy.
    unhealthy_since: Option<Duration>,
    /// When the current child was first seen healthy, unbroken since;
    /// `None` while it is unhealthy, or not yet seen.
    healthy_since: Option<Duration>,
}

impl Vitals {
    /// A component's, under `supervision`'s grace, restart limit and reset
    /// window, none of its children restarted yet.
    pub(crate) fn new(supervision: &Supervision) -> Vitals {
        Vitals {
            grace: Duration::from_millis(supervision.unhealthy_grace_ms),
            limit: supervision.unhealthy_restart_limit,
            threshold: supervision.liveness_failure_threshold.get(),
            failures: 0,
            reset: Duration::from_millis(supervision.unhealthy_reset_ms),
            restarts: 0,
            unhealthy_since: None,
            healthy_since: None,
        }
    }

    /// A child launched: healthy until it is seen otherwise, its healthy
    /// window not begun until it is seen so. Its component's restarts are
    /// counted on.
    pub(crate) fn launched(&mut self) {
        self.unhealthy_since = None;
        self.healthy_since = None;
        self.failures = 0;
    }

    /// The restarts for liveness counted since the count last cleared:
    /// the `n`th waits the restart backoff's delay `n - 1`
    /// ([`restart_delay`]), so the delays grow until the count clears.
    pub(crate) fn restarts(&self) -> u32 {
        self.restarts
    }

    /// The current child's health seen `serving` (or not) at `now`: up,
    /// its component's restart count cleared once it has been seen healthy
    /// for the whole reset window, unbroken; up still, a failure below the
    /// failure threshold changing nothing (C-1202); down; or, unhealthy
    /// since at least the grace before `now` (from the first failure of
    /// the run), restarted (each restart counted) or, past the restart
    /// limit, given up.
    pub(crate) fn seen(&mut self, serving: bool, now: Duration) -> Verdict {
        if serving {
            self.unhealthy_since = None;
            self.failures = 0;
            let since = *self.healthy_since.get_or_insert(now);
            if now.saturating_sub(since) >= self.reset {
                self.restarts = 0;
            }
            return Verdict::Up;
        }
        let since = *self.unhealthy_since.get_or_insert(now);
        self.failures = self.failures.saturating_add(1);
        if self.failures < self.threshold {
            return Verdict::Up;
        }
        self.healthy_since = None;
        if now.saturating_sub(since) < self.grace {
            return Verdict::Down;
        }
        if self.restarts >= self.limit {
            return Verdict::GiveUp;
        }
        self.restarts += 1;
        Verdict::Restart
    }
}

/// `supervision`'s restart backoff as the curve every backoff waits on,
/// after gRPC's connection backoff (decision 14.164; `health.md` §7):
/// from its `initial_backoff_ms`, times its `restart_backoff_multiplier`
/// each restart, at most its `max_backoff_ms`, jittered by its
/// `restart_backoff_jitter`.
pub(crate) fn restart_backoff(supervision: &Supervision) -> Backoff {
    Backoff {
        initial: signed(supervision.initial_backoff_ms.get()),
        multiplier: supervision.restart_backoff_multiplier.get(),
        max: signed(supervision.max_backoff_ms.get()),
        jitter: supervision.restart_backoff_jitter.get(),
    }
}

/// The restart backoff's delay `attempt` (0 the first): its curve's
/// ([`restart_backoff`], [`Backoff::delay`]), `draw` uniform in `[0, 1)`
/// (0 the least, 0.5 none), to the millisecond.
pub(crate) fn restart_delay(supervision: &Supervision, attempt: u32, draw: f64) -> Duration {
    let delay = restart_backoff(supervision).delay(attempt, draw);
    // In whole milliseconds, as every supervision time is; a cast from a
    // float saturates, so no delay overflows.
    Duration::from_millis((delay.as_secs_f64() * 1_000.0).round() as u64)
}

/// What a supervisor's checks run on: the host's time, read as what has
/// passed on it, so that a computer's clock that is set moves no check.
#[derive(Clone)]
pub(crate) struct Clock {
    time: Arc<dyn Time>,
}

impl Clock {
    pub(crate) fn of(time: Arc<dyn Time>) -> Clock {
        Clock { time }
    }

    /// What has passed on the host's time ([`Time::steady`]).
    pub(crate) fn now(&self) -> Duration {
        self.time.steady()
    }

    /// Ends once `duration` has passed on the clock, counted from now.
    pub(crate) fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        self.time.sleep(duration)
    }
}

/// What one `Check` of a named status answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    /// The status the child's health holds for the name.
    Status(ServingStatus),
    /// The name is not served: answered NOT_FOUND, or UNIMPLEMENTED (no
    /// health service at all), by that code's name. The child breaks the
    /// protocol (child-protocol.md §2 and §8): it is
    /// misconfigured, not starting or unhealthy.
    Unserved(&'static str),
    /// No answer: the check failed otherwise, or passed its deadline.
    Unanswered,
}

/// What one `Check` of `service` on `channel` answers, given `deadline` on
/// `clock`.
pub(crate) async fn asked(
    channel: &Channel,
    service: &str,
    deadline: Duration,
    clock: &Clock,
) -> Answer {
    let mut health = HealthClient::new(channel.clone());
    let request = HealthCheckRequest {
        service: service.to_string(),
    };
    tokio::select! {
        answered = health.check(request) => match answered {
            Ok(answer) => Answer::Status(
                ServingStatus::try_from(answer.into_inner().status)
                    .unwrap_or(ServingStatus::Unknown),
            ),
            Err(refused) => unserved(refused.code()).map_or(Answer::Unanswered, Answer::Unserved),
        },
        _ = clock.sleep(deadline) => Answer::Unanswered,
    }
}

/// The liveness of the process on `channel`, by a `Check` given `supervision`'s deadline:
/// SERVING or not (a check unanswered included), or, refused, the name of the code that
/// says that its health does not serve the name. What a child and a process that is
/// attached to are both asked.
pub(crate) async fn alive(
    supervision: &Supervision,
    channel: &Channel,
    clock: &Clock,
) -> Result<bool, &'static str> {
    let deadline = Duration::from_millis(supervision.health_check_deadline_ms.get());
    match asked(channel, LIVENESS_SERVICE, deadline, clock).await {
        Answer::Status(status) => Ok(status == ServingStatus::Serving),
        Answer::Unserved(code) => Err(code),
        Answer::Unanswered => Ok(false),
    }
}

/// [`alive`], once `supervision`'s check interval has passed on `clock`.
pub(crate) async fn checked(
    supervision: &Supervision,
    channel: &Channel,
    clock: &Clock,
) -> Result<bool, &'static str> {
    let interval = Duration::from_millis(supervision.health_check_interval_ms.get());
    clock.sleep(interval).await;
    alive(supervision, channel, clock).await
}

/// What `component`'s process is reported with that is asked every check interval and is
/// not alive.
pub(crate) fn not_alive(component: &str, supervision: &Supervision) -> HostError {
    HostError::NotServing {
        component: component.to_string(),
        status: "NOT_SERVING".to_string(),
        timeout_ms: supervision.health_check_interval_ms.get(),
        exited: None,
    }
}

/// The name of `code` when it says a health name is not served: NOT_FOUND
/// or UNIMPLEMENTED.
fn unserved(code: tonic::Code) -> Option<&'static str> {
    match code {
        tonic::Code::NotFound => Some("NOT_FOUND"),
        tonic::Code::Unimplemented => Some("UNIMPLEMENTED"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "vitals.test.rs"]
mod tests;
