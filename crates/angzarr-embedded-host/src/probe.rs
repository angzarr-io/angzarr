//! The child conformance probe: one child launched as the host launches
//! it, taken through the child protocol (angzarr-project's
//! `docs/design/child-protocol.md`) a step at a time, each reported as
//! passed or as the keyed failure the host would have refused it with. What
//! a client library for a new language runs against its own child shim,
//! without an application around it.
//!
//! The steps, in order ([`Step`]): launch it; wait for its gRPC health to
//! report SERVING on the socket the host chose, within the start limit (there
//! is no handshake line: decision 14.80); describe it, its descriptor of the
//! kind its entry says and valid; hand it one input ([`Input`]: a command for
//! an aggregate, a book of events for a policy or a projector), which it must
//! answer, not refuse; and stop it, after which it must have exited by itself,
//! with status 0, on its stdin's end. A step that fails ends the probe: the
//! child is stopped, and every step after it is not run. An upcaster sidecar is
//! described, its descriptor the upcaster arm (its rules are checked against
//! its component's once it is registered, decision 14.155), and takes no input:
//! that step is not run for it.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::{KernelError, Spawn, Time};
use angzarr_proto::v1 as pb;
use angzarr_router::cpb::{self, CommandHandlerService, PolicyService, ProjectorService};
use angzarr_router::Deadline;
use coded_diagnostic::Report;
use file_system::Fs;

use crate::config::{
    placement, ComponentConfig, ComponentKindConfig, Languages, Placement, Supervision,
};
use crate::error::HostError;
use crate::host::{socket_dir, unobserved, ChildExit, Supervisor, Up};
use crate::output::ChildOutput;
use crate::remote::{
    Link, RemoteCommandHandler, RemotePolicyHandler, RemoteProjectorHandler, Timed,
};

/// One step of the child protocol, as the probe takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Its launch command found, and started.
    Launch,
    /// A `Check` of its gRPC health answering SERVING on the socket the
    /// host chose, within the start limit
    /// (`EMBEDDED_REASON_CHILD_NOT_SERVING`).
    Serving,
    /// `ComponentService.Describe` answered with a valid descriptor of
    /// its entry's kind.
    Describe,
    /// One input handled: answered, not refused and not unreachable.
    /// An aggregate's typed refusal fails it ([`HostError::ProbeRefused`]):
    /// a child that refuses everything does not pass.
    Handle,
    /// Stopped by its stdin's end: exited by itself, with status 0.
    Shutdown,
}

/// How a step went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    /// Failed: why, keyed as the host would refuse it (a [`HostError`], or
    /// the kernel's error for the input's answer).
    Failed(Report),
    /// Not run: a step before it failed, or it does not apply to the
    /// child's kind.
    NotRun,
}

/// What the probe hands the child to handle: a command for an aggregate,
/// as its `HandleCall`; a book of events for a policy (its first page, the
/// trigger) or a projector.
#[derive(Clone, Debug)]
pub enum Input {
    Command(Box<cpb::HandleCall>),
    Events(Box<pb::EventBook>),
}

/// The root of the stream a probe's [`Input::command`] and
/// [`Input::event`] are on.
pub const PROBE_ROOT: [u8; 16] = [7; 16];

impl Input {
    /// A command to `aggregate`, on [`PROBE_ROOT`] and under the id of
    /// the same bytes: one page, its payload of
    /// `type_url`, `payload` its encoded message (empty: every field its
    /// default).
    pub fn command(aggregate: &str, type_url: &str, payload: Vec<u8>) -> Input {
        Input::Command(Box::new(cpb::HandleCall {
            command: pb::CommandBook {
                cover: Some(probe_cover(aggregate)),
                page: Some(pb::CommandPage {
                    payload: Some(packed(type_url, payload)),
                    provenance: Some(pb::command_page::Provenance::Client(pb::ClientProvenance {
                        handling: None,
                    })),
                    command_id: Some(pb::Uuid::from_bytes(PROBE_ROOT)),
                    ..pb::CommandPage::default()
                }),
            },
            history: pb::EventBook {
                cover: Some(probe_cover(aggregate)),
                ..pb::EventBook::default()
            },
            ..cpb::HandleCall::default()
        }))
    }

    /// One event of `aggregate`, on [`PROBE_ROOT`], at sequence 0: its payload
    /// of `type_url`, `payload` its encoded message.
    pub fn event(aggregate: &str, type_url: &str, payload: Vec<u8>) -> Input {
        Input::Events(Box::new(pb::EventBook {
            cover: Some(probe_cover(aggregate)),
            pages: vec![pb::EventPage {
                sequence: Some(pb::Sequence::at(0)),
                body: Some(pb::event_page::Body::Event(packed(type_url, payload))),
                ..pb::EventPage::default()
            }],
            next_sequence: Some(pb::Sequence::at(1)),
            snapshot: None,
        }))
    }
}

fn probe_cover(aggregate: &str) -> pb::Cover {
    pb::Cover {
        aggregate: aggregate.to_string(),
        root: Some(pb::Uuid::from_bytes(PROBE_ROOT)),
        ..pb::Cover::default()
    }
}

fn packed(type_url: &str, value: impl Into<prost::bytes::Bytes>) -> angzarr_proto::Any {
    angzarr_proto::Any {
        type_url: type_url.to_string(),
        value: value.into().into(),
    }
}

/// What the probe found: every step, in order, with how it went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Probed {
    pub steps: Vec<(Step, Outcome)>,
}

impl Probed {
    /// Whether every step that applies passed: the shutdown did, which
    /// runs only when every step before it passed.
    pub fn passed(&self) -> bool {
        (self.steps.iter())
            .any(|(step, outcome)| *step == Step::Shutdown && *outcome == Outcome::Passed)
    }
}

/// The steps, in order.
const STEPS: [Step; 5] = [
    Step::Launch,
    Step::Serving,
    Step::Describe,
    Step::Handle,
    Step::Shutdown,
];

/// Probe `component`, launched as its language in `languages` launches it
/// (its `launch`, else its language's default and its `entry`), under
/// `supervision`'s time limits (its socket in `supervision`'s
/// `socket_dir` when it names one, else in `socket_dir`, as the host's
/// are: [`crate::Host::launcher`]; its file on `fs`, the host's
/// filesystem, given beside its spawner), its output routed by `output`, a
/// copied stream copied on a task handed to `spawn`, the host's spawner,
/// handing it `input`. Its child brought up and stopped on `time`, the
/// host's, given beside its spawner (its start limit, checks and stop
/// graces). Awaited on the
/// caller's tokio runtime until the child has ended: it starts no
/// runtime, no thread and no task of its own.
///
/// `stopped` is its caller's word to give up (a signal the program was sent;
/// `std::future::pending()` for never). It fails the step under way
/// ([`HostError::ProbeStopped`]), and the child is stopped as after any failure,
/// never left behind. A child being stopped already is waited for.
pub async fn probe(
    component: &ComponentConfig,
    languages: &Languages,
    supervision: &Supervision,
    socket_dir: &Path,
    output: Arc<dyn ChildOutput>,
    (fs, spawn, time): (Arc<dyn Fs>, Arc<dyn Spawn>, Arc<dyn Time>),
    (input, stopped): (Input, impl Future<Output = ()>),
) -> Probed {
    let mut stopped = std::pin::pin!(stopped);
    let mut steps = Vec::new();
    let mut ran = |step: Step, outcome: Result<(), Report>| {
        steps.push((step, outcome.err().map_or(Outcome::Passed, Outcome::Failed)));
    };
    let routed = supervisor(
        component,
        languages,
        supervision,
        socket_dir,
        output,
        (fs, spawn, Arc::clone(&time)),
    );
    let supervisor = match routed {
        Ok(supervisor) => supervisor,
        Err(refused) => {
            ran(Step::Launch, Err(Report::of(&refused)));
            return not_run_after(steps);
        }
    };
    let mut up = match supervisor.come_up(stopped.as_mut()).await {
        Ok(up) => up,
        Err((refused, _)) => {
            let failed = failed_at(&refused);
            for step in STEPS.into_iter().take_while(|step| *step != failed) {
                ran(step, Ok(()));
            }
            ran(failed, Err(Report::of(&refused)));
            return not_run_after(steps);
        }
    };
    for step in [Step::Launch, Step::Serving] {
        ran(step, Ok(()));
    }
    let call_timeout = Duration::from_millis(supervision.call_timeout_ms.get());
    let handled = match component.kind {
        ComponentKindConfig::Upcaster => {
            let described = sidecar_described(&component.name, &up, (call_timeout, &*time));
            let described =
                unless(stopped.as_mut(), (&component.name, "describe"), described).await;
            let refused = described.is_err();
            ran(Step::Describe, described);
            if refused {
                supervisor.stop_child(&mut up).await;
                return not_run_after(steps);
            }
            None
        }
        kind => {
            ran(Step::Describe, Ok(()));
            let handled = handle(kind, &component.name, &up, (call_timeout, time), input);
            Some(unless(stopped.as_mut(), (&component.name, "handle"), handled).await)
        }
    };
    match handled {
        Some(Err(failure)) => {
            ran(Step::Handle, Err(failure));
            supervisor.stop_child(&mut up).await;
            return not_run_after(steps);
        }
        Some(Ok(())) => ran(Step::Handle, Ok(())),
        None => {}
    }
    let exit = supervisor.stop_child(&mut up).await;
    drop(up);
    ran(Step::Shutdown, shut_down(&component.name, exit));
    not_run_after(steps)
}

/// `work`, the `step` of the probe of `component`, unless `stopped` ends first.
async fn unless(
    stopped: impl Future<Output = ()>,
    (component, step): (&str, &'static str),
    work: impl Future<Output = Result<(), Report>>,
) -> Result<(), Report> {
    tokio::select! {
        biased;
        () = stopped => Err(Report::of(&HostError::ProbeStopped {
            component: component.to_string(),
            step,
        })),
        done = work => done,
    }
}

/// The shutdown step's outcome, the child `component` having ended as
/// `exit`: passed only when it exited by itself with status 0.
fn shut_down(component: &str, exit: ChildExit) -> Result<(), Report> {
    match exit {
        ChildExit::Exited(Some(0)) => Ok(()),
        ChildExit::Exited(Some(exit_code)) => Err(Report::of(&HostError::ExitStatus {
            component: component.to_string(),
            exit_code,
        })),
        exit => Err(Report::of(&HostError::NotExited {
            component: component.to_string(),
            ended: exit.ended().to_string(),
        })),
    }
}

/// `steps`, with every step not among them not run, in order.
fn not_run_after(mut steps: Vec<(Step, Outcome)>) -> Probed {
    let all = STEPS.into_iter().map(|step| {
        let found = steps.iter().position(|(ran, _)| *ran == step);
        found.map_or((step, Outcome::NotRun), |at| steps[at].clone())
    });
    steps = all.collect();
    Probed { steps }
}

/// The upcaster sidecar `up`, `component`, described within the call
/// timeout, on the host's time given with it: its descriptor the upcaster arm.
async fn sidecar_described(
    component: &str,
    up: &Up,
    (call_timeout, time): (Duration, &dyn Time),
) -> Result<(), Report> {
    let descriptor = crate::host::describe(&up.channel, call_timeout, time)
        .await
        .map_err(|status| Report::of(&crate::host::described_not(component, &status)))?;
    crate::host::check_kind(component, ComponentKindConfig::Upcaster, &descriptor)
        .map_err(|refused| Report::of(&refused))
}

/// The step a refusal of [`Supervisor::come_up`] fails.
fn failed_at(refused: &HostError) -> Step {
    match refused {
        HostError::NotServing { .. }
        | HostError::ProbeStopped {
            step: "serving", ..
        } => Step::Serving,
        HostError::Describe { .. }
        | HostError::DescribeUnreached { .. }
        | HostError::ProbeStopped { .. }
        | HostError::KindMismatch { .. }
        | HostError::Descriptor { .. } => Step::Describe,
        _ => Step::Launch,
    }
}

/// A supervisor of `component` that is never asked to restart it, its
/// child's output routed by `output` and copied on `spawn`, on `time`.
fn supervisor(
    component: &ComponentConfig,
    languages: &Languages,
    supervision: &Supervision,
    given: &Path,
    output: Arc<dyn ChildOutput>,
    (fs, spawn, time): (Arc<dyn Fs>, Arc<dyn Spawn>, Arc<dyn Time>),
) -> Result<Supervisor, HostError> {
    let Placement::Remote(launch) = placement(languages, component)? else {
        return Err(HostError::NoLaunch {
            aggregate: component.name.clone(),
            language: component.language.clone(),
        });
    };
    let socket_dir = socket_dir(&*fs, supervision.socket_dir.as_deref(), given)?;
    Ok(Supervisor {
        aggregate: component.name.clone(),
        kind: component.kind,
        launch,
        supervision: supervision.clone(),
        socket_dir,
        fs,
        link: Default::default(),
        output,
        spawn,
        time,
        observer: unobserved(),
        metrics: None,
        withheld: Default::default(),
    })
}

/// `input` handled by the child `up`, of `kind`, through the host's remote
/// handler of that kind: answered, or why not (the router's error, as the
/// kernel carries it, or the aggregate's typed refusal,
/// [`HostError::ProbeRefused`]). An input of another kind than the child
/// handles is not handed ([`HostError::ProbeInput`]).
async fn handle(
    kind: ComponentKindConfig,
    name: &str,
    up: &Up,
    timed: Timed,
    input: Input,
) -> Result<(), Report> {
    let link = std::sync::Arc::new(Link::default());
    *link
        .channel
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Ok(up.channel.clone());
    let (name, descriptor) = (name.to_string(), up.descriptor.clone());
    let answered = match (kind, input) {
        (ComponentKindConfig::Aggregate, Input::Command(command)) => {
            let answer = RemoteCommandHandler::new(name.clone(), descriptor, link, timed)
                .handle(&command, Deadline::NONE)
                .await;
            if let Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Refused(refusal)),
                ..
            }) = answer
            {
                return Err(Report::of(&HostError::ProbeRefused {
                    component: name,
                    type_url: refusal.type_url,
                }));
            }
            answer.map(drop)
        }
        (ComponentKindConfig::Policy, Input::Events(book)) => {
            RemotePolicyHandler::new(name, descriptor, link, timed)
                .react(
                    &cpb::ReactRequest {
                        events: Some(*book),
                    },
                    Deadline::NONE,
                )
                .await
                .map(drop)
        }
        (ComponentKindConfig::Projector, Input::Events(book)) => {
            RemoteProjectorHandler::new(name, descriptor, link, timed)
                .project(
                    &cpb::ProjectRequest {
                        events: Some(*book),
                    },
                    Deadline::NONE,
                )
                .await
                .map(drop)
        }
        (kind, _) => {
            return Err(Report::of(&HostError::ProbeInput {
                component: name,
                kind: kind.as_str().to_string(),
            }))
        }
    };
    answered.map_err(|coded| Report::of(&KernelError::Router(coded)))
}

#[cfg(test)]
#[path = "probe.test.rs"]
mod tests;
