//! The child conformance probe: one child launched as the host launches
//! it, taken through the child protocol (angzarr-project's
//! `docs/design/child-protocol.md`) a step at a time, each reported as
//! passed or as the keyed failure the host would have refused it with. What
//! a client library for a new language runs against its own child shim,
//! without an application around it.
//!
//! The steps, in order ([`Step`]): launch it; wait for its gRPC health to
//! report SERVING on the socket the host chose, within the start limit (there
//! is no handshake line: decision 14.80); describe it, its descriptor valid and by the
//! name of its entry; hand it one input ([`Input`]: a command for
//! an aggregate, an event for any other), which it must
//! answer, not refuse, a reactor with its verdict and then, on DELIVER, by its act; and
//! stop it, after which it must have exited by itself,
//! with status 0, on its stdin's end. A step that fails ends the probe: the
//! child is stopped, and every step after it is not run. An upcaster sidecar is
//! described, its descriptor the upcaster arm, of its component (its rules are checked against
//! its component's once it is registered, decision 14.155), and takes no input:
//! that step is not run for it.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::{KernelError, Misconfigured, Spawn, Time};
use angzarr_proto::v1::{self as pb, component_descriptor::Kind};
use angzarr_router::cpb::{
    self, CommandHandlerService, PolicyService, ProjectorService, ReactorService,
};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::Report;
use file_system::Fs;

use crate::config::{Program, Supervision};
use crate::error::HostError;
use crate::host::{socket_dir, unobserved, ChildExit, Supervisor, Up};
use crate::output::ChildOutput;
use crate::remote::{
    Link, RemoteCommandHandler, RemotePolicyHandler, RemoteProjectorHandler, RemoteReactorHandler,
    Timed,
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
    /// its entry's name.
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
/// as its `HandleCall`; an event for a policy, a projector or a reactor, whose act is done
/// for real. One of no aggregate is of the
/// child's own, or of the first that it reads.
#[derive(Clone, Debug)]
pub enum Input {
    Command(Box<cpb::HandleCall>),
    Event(Box<cpb::EventCall>),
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
            history: cpb::History {
                cover: Some(probe_cover(aggregate)),
                ..cpb::History::default()
            },
            ..cpb::HandleCall::default()
        }))
    }

    /// One event of `aggregate`, on [`PROBE_ROOT`], at sequence 0: its payload
    /// of `type_url`, `payload` its encoded message.
    pub fn event(aggregate: &str, type_url: &str, payload: Vec<u8>) -> Input {
        Input::Event(Box::new(cpb::EventCall {
            cover: probe_cover(aggregate),
            event: pb::EventPage {
                sequence: Some(pb::Sequence::at(0)),
                body: Some(pb::event_page::Body::Event(packed(type_url, payload))),
                ..pb::EventPage::default()
            },
            ..cpb::EventCall::default()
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

/// Probe `program`, launched as its `launch` says, under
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
    program: &Program,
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
    let component = program.name.as_str();
    let routed = supervisor(
        program,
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
    let handled = match &program.upcasts {
        Some(upcasts) => {
            let timed = (call_timeout, &*time);
            let described = sidecar_described(component, upcasts, &up, timed);
            let described = unless(stopped.as_mut(), (component, "describe"), described).await;
            let refused = described.is_err();
            ran(Step::Describe, described);
            if refused {
                supervisor.stop_child(&mut up).await;
                return not_run_after(steps);
            }
            None
        }
        None => {
            ran(Step::Describe, Ok(()));
            let handled = handle(component, &up, (call_timeout, time), input);
            Some(unless(stopped.as_mut(), (component, "handle"), handled).await)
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
    ran(Step::Shutdown, shut_down(component, exit));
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
/// timeout, on the host's time given with it: its descriptor the upcaster arm, of the
/// component that it `upcasts` for.
async fn sidecar_described(
    component: &str,
    upcasts: &str,
    up: &Up,
    (call_timeout, time): (Duration, &dyn Time),
) -> Result<(), Report> {
    let descriptor = crate::host::describe(up.channel(), call_timeout, time)
        .await
        .map_err(|status| Report::of(&crate::host::described_not(component, &status)))?;
    let cause = match descriptor.kind {
        Some(Kind::Upcaster(of)) if [&*descriptor.name, &*of.component] == [upcasts; 2] => {
            return Ok(())
        }
        Some(Kind::Upcaster(of)) => Misconfigured::UpcasterNotItsComponent {
            component: upcasts.to_string(),
            described_component: match descriptor.name == upcasts {
                true => of.component,
                false => descriptor.name,
            },
        },
        _ => Misconfigured::DescriptorNoKind {
            component: descriptor.name,
        },
    };
    Err(Report::of(&cause))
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
        | HostError::UpcasterApart { .. }
        | HostError::Descriptor { .. } => Step::Describe,
        _ => Step::Launch,
    }
}

/// A supervisor of `program` that is never asked to restart it, its
/// child's output routed by `output` and copied on `spawn`, on `time`.
fn supervisor(
    program: &Program,
    supervision: &Supervision,
    given: &Path,
    output: Arc<dyn ChildOutput>,
    (fs, spawn, time): (Arc<dyn Fs>, Arc<dyn Spawn>, Arc<dyn Time>),
) -> Result<Supervisor, HostError> {
    let socket_dir = socket_dir(&*fs, supervision.socket_dir.as_deref(), given)?;
    Ok(Supervisor {
        aggregate: program.name.clone(),
        sidecar: program.upcasts.is_some(),
        launch: program.launch.clone(),
        supervision: supervision.clone(),
        socket_dir,
        fs,
        link: Default::default(),
        output,
        spawn,
        time,
        observer: unobserved(),
        metrics: None,
        origins: Default::default(),
        children: Default::default(),
    })
}

/// `input` handled by the child `up`, through the host's remote
/// handler of the kind that it describes itself as: answered, or why not (the router's error, as the
/// kernel carries it, or the aggregate's typed refusal,
/// [`HostError::ProbeRefused`]). An input of another kind than the child
/// handles is not handed ([`HostError::ProbeInput`]).
async fn handle(name: &str, up: &Up, timed: Timed, input: Input) -> Result<(), Report> {
    let link = std::sync::Arc::new(Link::default());
    *link
        .channel
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Ok(up.channel().clone());
    let (name, descriptor) = (name.to_string(), up.descriptor.clone());
    let kind = descriptor.kind.clone();
    let answered = match (kind, input) {
        (Some(Kind::Aggregate(own)), Input::Command(mut command)) => {
            let covers = [&mut command.command.cover, &mut command.history.cover];
            for cover in covers.into_iter().flatten() {
                named(cover, std::slice::from_ref(&own.aggregate));
            }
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
        (Some(Kind::Policy(own)), Input::Event(mut event)) => {
            named(&mut event.cover, &own.input_aggregates);
            RemotePolicyHandler::new(name, descriptor, link, timed)
                .react(&event, Deadline::NONE)
                .await
                .map(drop)
        }
        (Some(Kind::Projector(own)), Input::Event(mut event)) => {
            named(&mut event.cover, &own.input_aggregates);
            RemoteProjectorHandler::new(name, descriptor, link, timed)
                .project(&event, Deadline::NONE)
                .await
                .map(drop)
        }
        (Some(Kind::Reactor(own)), Input::Event(mut event)) => {
            named(&mut event.cover, &own.input_aggregates);
            let reactor = RemoteReactorHandler::new(name.clone(), descriptor, link, timed);
            reacted(&name, &reactor, *event).await
        }
        _ => {
            let kind = angzarr_embedded::kind_of(&descriptor).as_str_name();
            let kind = kind.trim_start_matches("COMPONENT_KIND_");
            return Err(Report::of(&HostError::ProbeInput {
                component: name,
                kind: kind.to_lowercase(),
            }));
        }
    };
    answered.map_err(|coded| Report::of(&KernelError::Router(coded)))
}

/// `event` handled by `reactor`, the one of `name`, as the application has it handled: its
/// verdict, unless it is declared idempotent, and its act on DELIVER.
async fn reacted(
    name: &str,
    reactor: &RemoteReactorHandler,
    event: cpb::EventCall,
) -> Result<(), CodedError> {
    let cause = pb::EventRef {
        stream: Some(event.cover.clone()),
        sequence: event.event.sequence,
    };
    let trigger = cpb::ReactorTrigger {
        key: angzarr_proto::ids::trigger_key(&cause, name).ok(),
        trigger: Some(pb::EventBook {
            cover: Some(event.cover),
            pages: vec![event.event],
        }),
    };
    if reactor.is_idempotent() || delivers(name, reactor, &trigger).await? {
        reactor.react(&trigger, Deadline::NONE).await?;
    }
    Ok(())
}

/// Whether the verdict of `reactor` on `trigger` has it act. One that is unset, and one to
/// act that brings outputs, are its bug.
async fn delivers(
    name: &str,
    reactor: &RemoteReactorHandler,
    trigger: &cpb::ReactorTrigger,
) -> Result<bool, CodedError> {
    use angzarr_proto::v1::{reason_args, AngzarrReason};
    use cpb::ReactorVerdict::{Deliver, Skip};
    let cause = cpb::verdict_request::Cause::Trigger(trigger.clone());
    let request = cpb::VerdictRequest { cause: Some(cause) };
    let answer = reactor.verdict(&request, Deadline::NONE).await?;
    match answer.verdict() {
        Skip => Ok(false),
        Deliver if answer.outputs.is_empty() => Ok(true),
        verdict => Err(angzarr_embedded::spec_coded(
            AngzarrReason::ReactorVerdictInvalid,
            [
                (reason_args::COMPONENT.to_string(), name.to_string()),
                (
                    reason_args::VERDICT.to_string(),
                    verdict.as_str_name().to_string(),
                ),
            ],
        )),
    }
}

/// `cover`, if it names no aggregate, of the first that a component `reads` or owns.
fn named(cover: &mut pb::Cover, reads: &[String]) {
    if cover.aggregate.is_empty() {
        cover.aggregate = reads.first().cloned().unwrap_or_default();
    }
}

#[cfg(test)]
#[path = "probe.test.rs"]
mod tests;
