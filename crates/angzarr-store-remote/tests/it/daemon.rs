//! The daemon: the process that owns the store, serving it as
//! angzarr-coordinator-grpc's own edge (`ListStreams`, `GetEvents` and
//! `Subscribe`) on loopback TCP, behind a gate whose one caller can be
//! revoked, or held to one stream.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use angzarr_coordinator::{
    Arrival, Coordinator, Credential, Exposure, Gate, NoCommands, Principal, Reach, Trusted,
    Unauthenticated,
};
use angzarr_coordinator_grpc::{
    BoundEndpoint, Edge, Follow, Listener, Running, ServedReads, Server,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, Spawn};
use angzarr_proto::v1::Cover;
use angzarr_reads::Reads;
use angzarr_store_remote::RemoteStore;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tonic::transport::channel::Change;
use tonic::transport::{Channel, Endpoint};

use crate::on_tokio::OnTokio;

/// The aggregate the daemon serves.
pub const AGGREGATE: &str = "first";

/// The host's spawner, as a test (the host) gives it to the edge, its server
/// and a hub: each task on the tokio runtime the test runs on.
pub struct OnTestRuntime(Handle);

impl OnTestRuntime {
    /// The runtime the test runs on.
    pub fn here() -> OnTestRuntime {
        OnTestRuntime(Handle::current())
    }
}

impl Spawn for OnTestRuntime {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        drop(self.0.spawn(task));
    }
}

/// Who may read: everyone, everything, until the test says otherwise.
#[derive(Default)]
pub struct Doorman {
    revoked: AtomicBool,
    /// The one root the caller owns; 0, every one.
    only: AtomicU8,
}

impl Doorman {
    /// The caller's credential dies.
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
    }

    /// From now on the caller owns the streams of `root` alone.
    pub fn hold_to(&self, root: u8) {
        self.only.store(root, Ordering::SeqCst);
    }
}

/// A gate the test keeps a hand on.
pub struct Door(Arc<Doorman>);

impl Gate for Door {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        if self.0.revoked.load(Ordering::SeqCst) {
            return Box::pin(async { Err(Unauthenticated) });
        }
        Trusted.identify(arrival, credential)
    }

    fn owns(&self, _identity: &(), cover: &Cover) -> bool {
        let only = self.0.only.load(Ordering::SeqCst);
        let root = cover.root.as_ref().and_then(|root| root.value.first());
        only == 0 || root.is_none_or(|root| *root == only)
    }

    fn still_valid<'a>(&'a self, _identity: &'a ()) -> BoxFuture<'a, bool> {
        let good = !self.0.revoked.load(Ordering::SeqCst);
        Box::pin(async move { good })
    }
}

/// A store served, and its door.
pub struct Daemon {
    pub door: Arc<Doorman>,
    addr: SocketAddr,
    running: Running,
}

impl Daemon {
    /// `store` served on a free loopback port, its subscriptions kept by
    /// `follow`.
    pub async fn serve(store: &Arc<MemoryStore>, follow: Follow) -> Daemon {
        Daemon::serve_reads(Reads::new(Arc::clone(store)), follow).await
    }

    /// `reads`, an upcaster before the store or not, served so.
    pub async fn serve_reads(reads: Reads<Arc<MemoryStore>>, follow: Follow) -> Daemon {
        let served = Exposure::new([(AGGREGATE, Reach::Loopback)]);
        let reads = ServedReads::new(reads, served);
        let door = Arc::new(Doorman::default());
        let gate = Door(Arc::clone(&door));
        let spawn: Arc<dyn Spawn> = Arc::new(OnTestRuntime::here());
        let edge = Edge::new(
            Arc::new(Coordinator::new(NoCommands, reads, gate)),
            spawn.clone(),
            Arc::new(OnTokio::new()),
        )
        .with_follow(follow);
        let running = Server::builder(spawn, Arc::new(OnTokio::new()))
            .add_edge(edge.clone())
            .add_event_stream(edge)
            .listen(Listener::tcp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))))
            .bind()
            .await
            .expect("binds");
        let addr = match running.bound().endpoints() {
            [BoundEndpoint::Tcp { addr, .. }] => *addr,
            other => panic!("one TCP endpoint, not {other:?}"),
        };
        Daemon {
            door,
            addr,
            running,
        }
    }

    /// The store as another process reaches it, over a connection of its own.
    pub async fn remote(&self) -> RemoteStore {
        let endpoint = self.endpoint();
        RemoteStore::new(endpoint.connect().await.expect("connected"))
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("http://{}", self.addr)).expect("an endpoint")
    }

    /// What lies between the daemon and a client, until it is cut.
    pub async fn network(&self) -> Network {
        Network::to(self.addr).await
    }

    /// The process dies: every connection to it ends at once.
    pub fn die(self) {
        drop(self.running);
    }
}

/// A network that can go silent: from then on it carries nothing, either way,
/// and closes nothing, as when a machine is gone or a bridge is reset.
pub struct Network {
    addr: SocketAddr,
    silent: watch::Sender<bool>,
}

impl Network {
    async fn to(daemon: SocketAddr) -> Network {
        let door = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await;
        let door = door.expect("binds");
        let addr = door.local_addr().expect("bound");
        let (silent, heard) = watch::channel(false);
        tokio::spawn(async move {
            while let Ok((client, _)) = door.accept().await {
                let server = TcpStream::connect(daemon).await.expect("connected");
                let mut heard = heard.clone();
                tokio::spawn(async move {
                    let (mut client, mut server) = (client, server);
                    let silent = async { drop(heard.wait_for(|silent| *silent).await) };
                    tokio::select! {
                        _ = copy_bidirectional(&mut client, &mut server) => return,
                        () = silent => {}
                    }
                    // Both ends held open, for ever.
                    std::future::pending::<()>().await;
                });
            }
        });
        Network { addr, silent }
    }

    pub fn goes_silent(&self) {
        self.silent.send_replace(true);
    }

    /// The daemon's address, across this network.
    pub fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("http://{}", self.addr)).expect("an endpoint")
    }
}

/// One address that whichever daemon runs now is reached at, as a client
/// that outlives a daemon has it.
pub struct Address {
    channel: Channel,
    moved: mpsc::Sender<Change<(), Endpoint>>,
}

impl Address {
    /// The address of `daemon`.
    pub async fn of(daemon: &Daemon) -> Address {
        let (channel, moved) = Channel::balance_channel(2);
        let address = Address { channel, moved };
        address.now(daemon).await;
        address
    }

    /// `daemon` is the one reached from now on.
    pub async fn now(&self, daemon: &Daemon) {
        let change = Change::Insert((), daemon.endpoint());
        self.moved.send(change).await.expect("the channel lives");
    }

    /// The store of whichever daemon runs.
    pub fn remote(&self) -> RemoteStore {
        RemoteStore::new(self.channel.clone())
    }
}
