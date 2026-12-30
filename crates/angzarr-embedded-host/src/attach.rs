//! A business process that something else runs, attached to: what a
//! coordinator does in a pod, where Kubernetes starts, stops and restarts the
//! process ([`Host::attach`](crate::Host::attach)). Nothing here launches a
//! process, signals one or closes its input; a stop lets go of it.
//!
//! The process is reached at a [`Place`]. It is asked for its description
//! (`ComponentService.Describe`) until it answers (C-0561), and again each time
//! the connection to it was lost, before it is given any work (C-0563). A
//! description of the same component, of a new release too, is registered in
//! place of the one held. Refused, with an alert, are one that the
//! coordinator's validation refuses (C-0564, C-0687), another name than the
//! platform gave, or than the first one if it gave none, another kind than before,
//! and a policy, projector, reactor or ingester declared otherwise (a reactor's word that
//! it is idempotent too), which an application registers as it is built: the
//! [`Observer`] is told, so that the program can end and begin anew with it
//! (C-1127). A process refused is asked again once its connection has ended.
//!
//! Until it is described, and while it is away, the runtime holds
//! `RUNTIME_CONDITION_UNREGISTERED`: not ready, and still live (C-1197), since
//! no restart of the coordinator mends the process. The conditions are there
//! before the first answer is ([`Attach::runtime_conditions`]), so a server
//! can say so meanwhile, and the [`App`](crate::App) that is given the host
//! goes on with the same ones.
//!
//! A try that fails is followed by the next after a pause that grows
//! ([`Attach::retry_on`]). Each is logged, before the process has ever been there at
//! info, for a sidecar starts first; once the pauses have stopped growing,
//! the quick tries are spent, and each one that fails is an alert (C-0566).
//!
//! An ingester's process is asked for its description and its health alone: it is given no
//! work, but hands in what it reads ([`App::ingester`](crate::App::ingester)). While it is
//! away, what it handed in before goes on being sent.
//!
//! A process that hangs is given no work, and whoever runs it is told ([`Attach::hangs`]).
//!
//! The component's upcaster is another process, at a place of its own, which nothing
//! waits for ([`Attach::upcaster`]).
//!
//! **One channel is one connection.** A tonic channel dials again by itself,
//! unseen, and would hand work to a process come back before it is described.
//! So each connection is dialled here and given to a channel that has no other:
//! once it ends the channel's calls fail, to be sent again, and its end is what
//! has the process asked once more.

use std::convert::Infallible;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::DiagnosticToWire;
use angzarr_coordinator_grpc::Keepalive;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::log::NotDescribed;
use angzarr_embedded::{Backoff, Misconfigured, SignedDuration, Spawn, Time, TimeLimit};
use angzarr_proto::v1::{self as pb, component_descriptor::Kind, RuntimeCondition};
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

use crate::config::{ComponentKindConfig, Supervision};
use crate::error::HostError;
use crate::host::{
    describe, described_not, described_well, hosted, registered_by, unobserved, ChildExit, End,
    Host, Hosted, Observer, Supervised, SupervisorEvent,
};
use crate::remote::{causes, Link};
use crate::rpc::{connect_once, Ended};
use crate::spawn::TokioSpawn;
use crate::vitals::Clock;

/// How long a call of the process may take, until the platform says otherwise:
/// as business logic inside the program.
const CALL_WITHIN: Duration = crate::builder::LOGIC_WITHIN;

/// The pauses between two tries, until the platform says otherwise: 100 ms, each
/// 1.6 times the last, at most 10 s, moved by up to a fifth. Eleven tries in
/// about half a minute, the time that a process takes to be restarted, come
/// before the first alert.
const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_millis(100),
    multiplier: 1.6,
    max: SignedDuration::from_secs(10),
    jitter: 0.2,
};

/// Where a business process serves.
#[derive(Clone, Debug)]
pub struct Place(pub(crate) At);

/// [`Place`]'s two ways.
#[derive(Clone, Debug)]
pub(crate) enum At {
    Socket(PathBuf),
    Address(Box<Endpoint>),
}

impl Place {
    /// On the Unix socket at `path`.
    pub fn socket(path: impl Into<PathBuf>) -> Place {
        Place(At::Socket(path.into()))
    }

    /// At `endpoint`'s address, over TCP, with whatever the endpoint sets, TLS for
    /// one; how soon a machine that vanished is noticed is
    /// [`Attach::keepalive`]'s. A host name is looked up at each dial.
    pub fn address(endpoint: Endpoint) -> Place {
        Place(At::Address(Box::new(endpoint)))
    }
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            At::Socket(path) => write!(f, "{}", path.display()),
            At::Address(endpoint) => write!(f, "{}", endpoint.uri()),
        }
    }
}

mod hangs;
mod upcaster;

pub use hangs::Hangs;
use hangs::{Holds, Pulse};

/// A business process about to be attached to
/// ([`Host::attach`](crate::Host::attach), or
/// [`Host::attach_any`](crate::Host::attach_any)): the component it is to be, if the
/// platform says, where it serves, and the platform's settings, each its default
/// until set.
pub struct Attach {
    component: Option<String>,
    place: Place,
    upcaster: Option<Place>,
    time: Arc<dyn Time>,
    spawn: Option<Arc<dyn Spawn>>,
    call_within: Duration,
    retry: Backoff,
    keepalive: Keepalive,
    supervision: Supervision,
    observer: Observer,
    conditions: RuntimeConditions,
    hangs: Hangs,
}

impl Attach {
    pub(crate) fn new(component: Option<String>, place: Place, time: Arc<dyn Time>) -> Attach {
        let conditions = RuntimeConditions::starting();
        conditions.set(RuntimeCondition::Unregistered, "", None);
        Attach {
            component,
            place,
            upcaster: None,
            time,
            spawn: None,
            call_within: CALL_WITHIN,
            retry: RETRY,
            keepalive: Keepalive::default(),
            supervision: Supervision::default(),
            observer: unobserved(),
            conditions,
            hangs: Hangs::default(),
        }
    }

    /// The host's spawner, which runs the one task that keeps the connection,
    /// and the connection's own: until given, a [`TokioSpawn`] on the runtime
    /// that [`Attach::start`] is awaited on.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> Attach {
        self.spawn = Some(spawn);
        self
    }

    /// How long a call of the process may take, `Describe` and the dialling
    /// before it among them: 30 seconds until given. Past it the call is given
    /// up, as a transient.
    pub fn call_within(mut self, limit: impl Into<TimeLimit>) -> Attach {
        self.call_within = limit.into().into();
        self
    }

    /// The pauses between two tries to have the process described: from 100 ms
    /// to 10 s until given. A try that fails after a pause of the longest is an
    /// alert.
    pub fn retry_on(mut self, backoff: Backoff) -> Attach {
        self.retry = backoff;
        self
    }

    /// How soon a machine that vanished is noticed while it is called, over TCP:
    /// about a minute until given, whatever pings the endpoint was set to. A Unix
    /// socket's process is of this machine, which closes its connection.
    pub fn keepalive(mut self, keepalive: Keepalive) -> Attach {
        self.keepalive = keepalive;
        self
    }

    /// How the process and its upcaster are asked whether they are alive, and how many
    /// failures in a row are a hang: `supervision`'s check interval, deadline and failure
    /// threshold, a child's until given. Its other times are those of a restart, which is
    /// not the host's here.
    pub fn supervised_by(mut self, supervision: Supervision) -> Attach {
        self.supervision = supervision;
        self
    }

    /// The host's observer: told as the process's connection is published or
    /// withdrawn ([`SupervisorEvent::Applied`]), of what each health check came to
    /// ([`SupervisorEvent::Judged`], up or down), of a try that failed
    /// ([`SupervisorEvent::NotDescribed`]) and of a description refused,
    /// or a health check not known ([`SupervisorEvent::Misconfigured`]). Each is logged whether or not it
    /// is observed. Until given, none.
    pub fn observed_by(mut self, observer: Observer) -> Attach {
        self.observer = observer;
        self
    }

    /// The runtime's own conditions, shared: STARTING until an
    /// [`App`](crate::App) given the host has started, and UNREGISTERED while
    /// the process is not described. What the host hands its server's health
    /// before it binds.
    pub fn runtime_conditions(&self) -> RuntimeConditions {
        self.conditions.clone()
    }

    /// The host of the one component that the process holds, once it is
    /// described and taken: however long that takes, so a program that is told
    /// to stop meanwhile drops this. Refused only when no task can run
    /// ([`HostError::NoRuntime`], [`HostError::RuntimeGone`]).
    pub async fn start(self) -> Result<Host, HostError> {
        let spawn: Arc<dyn Spawn> = match &self.spawn {
            Some(spawn) => Arc::clone(spawn),
            None => {
                let runtime = tokio::runtime::Handle::try_current();
                Arc::new(TokioSpawn::new(runtime.map_err(|_| HostError::NoRuntime)?))
            }
        };
        let beside = self.upcaster.clone();
        let beside = beside.map(|place| self.beside(place, &spawn));
        let link = Arc::new(Link::default());
        let component = Arc::new(Named {
            place: self.place.to_string(),
            name: (self.component.clone()).map_or_else(OnceLock::new, OnceLock::from),
        });
        let process = (Arc::clone(&component), self.place.clone());
        let keeper = self.keeper(process, &spawn, Arc::clone(&link), Pulse::of(&self, false));
        let (stop, stopped) = oneshot::channel();
        let (up, came_up) = oneshot::channel();
        let (end, ended) = oneshot::channel();
        spawn.spawn(Box::pin(async move {
            keeper.run(stopped, up).await;
            let _ = end.send(ChildExit::LetGo);
        }));
        let (kind, descriptor) = came_up.await.map_err(|_| HostError::RuntimeGone)?;
        let timed = (self.call_within, self.time);
        let beside = beside.map(|beside| beside.of(&descriptor, timed.clone()));
        let name = component.get().to_string();
        let parts = (name.clone(), descriptor, link, timed);
        let supervised = Supervised {
            name,
            hosted: match kind {
                Some(kind) => hosted(kind, parts, String::new()),
                None => Hosted::Ingester(Box::new(parts.1)),
            },
            stop: Mutex::new(Some(stop)),
            ended: tokio::sync::Mutex::new(End::Awaited(ended)),
        };
        let components = [supervised].into_iter().chain(beside).collect();
        Ok(Host::attached(components, self.conditions))
    }

    /// What keeps the connection to `component`'s process at `place`, on `link`.
    fn keeper(
        &self,
        (component, place): (Arc<Named>, Place),
        spawn: &Arc<dyn Spawn>,
        link: Arc<Link>,
        pulse: Pulse,
    ) -> Keeper {
        let place = match place.0 {
            At::Address(endpoint) => Place::address(self.keepalive.on(*endpoint)),
            socket => Place(socket),
        };
        Keeper {
            component,
            place,
            clock: Clock::of(Arc::clone(&self.time)),
            time: Arc::clone(&self.time),
            spawn: Arc::clone(spawn),
            call_within: self.call_within,
            retry: self.retry,
            observer: Arc::clone(&self.observer),
            conditions: self.conditions.clone(),
            link,
            pulse,
        }
    }
}

/// A component by its name: the platform's, or that of the first description taken;
/// before that, where its process serves.
struct Named {
    place: String,
    name: OnceLock<String>,
}

impl Named {
    fn get(&self) -> &str {
        self.name.get().unwrap_or(&self.place)
    }
}

/// What keeps the connection to one business process.
struct Keeper {
    component: Arc<Named>,
    place: Place,
    clock: Clock,
    time: Arc<dyn Time>,
    spawn: Arc<dyn Spawn>,
    call_within: Duration,
    retry: Backoff,
    observer: Observer,
    conditions: RuntimeConditions,
    link: Arc<Link>,
    pulse: Pulse,
}

/// The first description taken, and its kind ([`attachable`]).
type First = oneshot::Sender<(Option<ComponentKindConfig>, pb::ComponentDescriptor)>;

impl Keeper {
    /// Keeps the process described until `stop`, the first description taken told
    /// to `up`. Whatever it is waiting for, a stop ends it, and the connection
    /// goes with it.
    async fn run(self, stop: oneshot::Receiver<()>, up: First) {
        tokio::select! {
            biased;
            _ = stop => {}
            never = self.kept(up) => match never {},
        }
        self.link.withdraw(causes::NOT_RUNNING);
    }

    /// One [`Keeper::turn`] after the other, a pause of the backoff between two.
    async fn kept(&self, up: First) -> Infallible {
        let mut up = Some(up);
        // The turns in a row that registered nothing.
        let mut failed: u32 = 0;
        loop {
            failed = self.turn(failed, &mut up).await;
            self.pause(failed).await;
        }
    }

    /// The backoff's pause after `failed` turns in a row that brought nothing.
    async fn pause(&self, failed: u32) {
        let pause = self.retry.delay(failed.saturating_sub(1), self.time.draw());
        self.clock.sleep(TimeLimit::from(pause).into()).await;
    }

    /// Whether the `failed`th try in a row, which failed, came after the quick ones: the
    /// pause before it was one of the longest.
    fn quick_tries_spent(&self, failed: u32) -> bool {
        failed >= 2 && self.retry.base(failed - 2) >= self.retry.max
    }

    /// The process dialled, asked, and registered, until its connection ends;
    /// how many turns in a row have registered nothing now, `failed` before.
    async fn turn(&self, failed: u32, up: &mut Option<First>) -> u32 {
        let failing = failed.saturating_add(1);
        let (channel, ended, descriptor) = match self.described().await {
            Ok(described) => described,
            Err(error) => {
                self.not_described(failing, up.is_some(), &error).await;
                return failing;
            }
        };
        let kind = match self.registered(&descriptor, up.is_some()) {
            Ok(kind) => kind,
            Err(error) => {
                self.refused(&error).await;
                // Held, unused: its end says that the process may be another.
                let _ = ended.await;
                drop(channel);
                return failing;
            }
        };
        // Published before the start hears of it, so that the handler it hands
        // back reaches the process at once.
        let _ = self.given(channel.clone(), &Holds::Logic);
        if let Some(up) = up.take() {
            let _ = up.send((kind, descriptor));
        }
        self.told(SupervisorEvent::Applied(true)).await;
        let given = self.held(&channel, ended, &Holds::Logic).await;
        self.link.withdraw(causes::NOT_RUNNING);
        self.unregistered(None);
        if given {
            self.told(SupervisorEvent::Applied(false)).await;
        }
        0
    }

    /// The process dialled and asked, each within the limit of a call: a channel
    /// of that one connection, the connection's end, and the descriptor.
    async fn described(&self) -> Result<(Channel, Ended, pb::ComponentDescriptor), HostError> {
        let unreached = |ext_err_txt| HostError::DescribeUnreached {
            aggregate: self.component.get().to_string(),
            ext_err_txt,
        };
        let connected = tokio::select! {
            biased;
            connected = connect_once(&self.place, Arc::clone(&self.spawn)) => connected,
            () = self.clock.sleep(self.call_within) => Err("timed out".to_string()),
        };
        let (channel, ended) = connected.map_err(|why| {
            self.pulse.anew();
            unreached(why)
        })?;
        match describe(&channel, self.call_within, &*self.time).await {
            Ok(descriptor) => {
                self.pulse.anew();
                Ok((channel, ended, descriptor))
            }
            Err(status) => {
                self.still_alive(&channel).await;
                Err(described_not(self.component.get(), &status))
            }
        }
    }

    /// `descriptor` registered in place of the one held, unless it is the
    /// `first`; its kind. Refused as the module's docs say.
    fn registered(
        &self,
        descriptor: &pb::ComponentDescriptor,
        first: bool,
    ) -> Result<Option<ComponentKindConfig>, HostError> {
        let name = self.component.name.get().unwrap_or(&descriptor.name);
        described_well(name, descriptor)?;
        let kind = attachable(name, descriptor)?;
        registered_by(name, &self.link, descriptor, first)?;
        let _ = self.component.name.set(descriptor.name.clone());
        Ok(kind)
    }

    /// The `failed`th try in a row, which failed: an alert once the quick tries
    /// are spent. A process that is not there before it has ever been, `first`, is one
    /// still to come.
    async fn not_described(&self, failed: u32, first: bool, error: &HostError) {
        let alert = self.quick_tries_spent(failed);
        let place = self.place.to_string();
        let level = match error {
            _ if alert => NotDescribed::Alert,
            HostError::DescribeUnreached { .. } if first => NotDescribed::StillToCome,
            _ => NotDescribed::Away,
        };
        angzarr_embedded::log::not_described((self.component.get(), &place), failed, level, error);
        self.unregistered(Some(error));
        self.told(SupervisorEvent::NotDescribed { error, alert })
            .await;
    }

    /// The descriptor refused, an alert at once.
    async fn refused(&self, error: &HostError) {
        let place = self.place.to_string();
        angzarr_embedded::log::descriptor_refused((self.component.get(), &place), error);
        self.unregistered(Some(error));
        self.told(SupervisorEvent::Misconfigured(error)).await;
    }

    /// The runtime without its component, `why` where an error says so.
    fn unregistered(&self, why: Option<&HostError>) {
        let why = why.map(DiagnosticToWire::to_wire);
        (self.conditions).set(RuntimeCondition::Unregistered, "", why);
    }

    async fn told(&self, event: SupervisorEvent<'_>) {
        (self.observer)(self.component.get(), &event).await;
    }
}

/// The kind of `descriptor`, of those that can be attached to: an aggregate, a
/// policy, a projector or a reactor; none for an ingester, which is not called.
fn attachable(
    component: &str,
    descriptor: &pb::ComponentDescriptor,
) -> Result<Option<ComponentKindConfig>, HostError> {
    match &descriptor.kind {
        Some(Kind::Aggregate(_)) => Ok(Some(ComponentKindConfig::Aggregate)),
        Some(Kind::Policy(_)) => Ok(Some(ComponentKindConfig::Policy)),
        Some(Kind::Projector(_)) => Ok(Some(ComponentKindConfig::Projector)),
        Some(Kind::Reactor(_)) => Ok(Some(ComponentKindConfig::Reactor)),
        Some(Kind::Ingester(_)) => Ok(None),
        _ => Err(HostError::Descriptor {
            aggregate: component.to_string(),
            cause: Misconfigured::DescriptorNoKind {
                component: component.to_string(),
            },
        }),
    }
}

#[cfg(test)]
#[path = "attach.test.rs"]
mod tests;
