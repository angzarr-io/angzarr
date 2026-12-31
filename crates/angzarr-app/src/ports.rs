//! The two ports of an application whose settings name them: a client's calls on the one, an
//! operator's on the other. What answers there is what a coordinator's program serves
//! (angzarr-embedded-serve); here the sockets are opened, which none of angzarr's libraries
//! does, and closed.

use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_coordinator::Trusted;
use angzarr_coordinator_grpc::{BoundEndpoint, ListenError, Listener, Running, Server};
use angzarr_embedded::{Spawn, Time, TimeLimit, log};
use angzarr_embedded_host::{HostConfig, HostError};
use angzarr_embedded_serve::{ServedApp, edge, reads, serve, serve_admin};
use angzarr_store_sqlite::SqliteStore;

/// How long whoever is still connected to the operator's port has once the application has
/// stopped, before he is cut.
const LAST: Duration = Duration::from_secs(1);

/// The application that is served.
type Served = Arc<angzarr_embedded_host::App<Arc<SqliteStore>>>;

/// The sockets, bound before anything else of the application is there: a port that
/// another program has is told before a child is started or a store opened. Whoever
/// connects waits until [`Sockets::serve`].
pub(crate) struct Sockets {
    listen: Option<Socket>,
    management: Option<Socket>,
}

struct Socket {
    /// The setting that names it, and what it names.
    setting: &'static str,
    address: SocketAddr,
    bound: TcpListener,
}

impl Sockets {
    /// Those that `config` names.
    pub(crate) fn opened(config: &HostConfig) -> Result<Sockets, HostError> {
        Ok(Sockets {
            listen: Socket::opened("listen", config.listen)?,
            management: Socket::opened("management_listen", config.management_listen)?,
        })
    }

    /// `app` answers on them, on tasks of `spawn`'s, and waits on `time`.
    pub(crate) async fn serve(
        self,
        app: &Served,
        spawn: &Arc<dyn Spawn>,
        time: &Arc<dyn Time>,
    ) -> Result<Ports, HostError> {
        let server = || {
            let server = Server::builder(Arc::clone(spawn), Arc::clone(time));
            server.runtime(app.runtime_conditions())
        };
        let clients = |server| {
            let reads = reads(Arc::clone(app.stores()), app.exposure().clone(), app);
            let commands = ServedApp::new(Arc::clone(app));
            let (spawn, time) = (Arc::clone(spawn), Arc::clone(time));
            serve(server, edge(commands, reads, Trusted, spawn, time))
        };
        let ports = Ports {
            listen: match self.listen {
                Some(socket) => Port::of(socket, clients(server())).await?,
                None => Port::default(),
            },
            management: match self.management {
                Some(socket) => Port::of(socket, serve_admin(server(), app)).await?,
                None => Port::default(),
            },
        };
        if ports.listen.address.or(ports.management.address).is_some() {
            log::ports_open(ports.listen.address, ports.management.address);
        }
        log::running(ports.listen.address, ports.management.address);
        Ok(ports)
    }
}

impl Socket {
    /// The one that `setting` names, if it names any.
    fn opened(
        setting: &'static str,
        address: Option<SocketAddr>,
    ) -> Result<Option<Socket>, HostError> {
        let Some(address) = address else {
            return Ok(None);
        };
        let bound = TcpListener::bind(address);
        let bound = bound.map_err(|error| refused(setting, address, &error))?;
        Ok(Some(Socket {
            setting,
            address,
            bound,
        }))
    }
}

/// Why the port that `setting` names, `address`, is not open.
fn refused(setting: &'static str, address: SocketAddr, why: &impl ToString) -> HostError {
    HostError::Port {
        setting,
        address: address.to_string(),
        ext_err_txt: why.to_string(),
    }
}

/// The ports that an application answers on. Dropped, they are closed, and whoever is
/// connected is cut.
#[derive(Default)]
pub(crate) struct Ports {
    pub(crate) listen: Port,
    pub(crate) management: Port,
}

/// One of them, or none.
#[derive(Default)]
pub(crate) struct Port {
    /// Where it is bound.
    pub(crate) address: Option<SocketAddr>,
    running: Mutex<Option<Running>>,
}

impl Port {
    async fn of(socket: Socket, server: Server) -> Result<Port, HostError> {
        let (setting, address) = (socket.setting, socket.address);
        let running = server.listen(Listener::bound(socket.bound)).bind().await;
        let running = running.map_err(|error: ListenError| refused(setting, address, &error))?;
        let mut bound = running.bound().endpoints().iter();
        let address = bound.find_map(|endpoint| match endpoint {
            BoundEndpoint::Tcp { addr, .. } => Some(*addr),
            _ => None,
        });
        Ok(Port {
            address,
            running: Mutex::new(Some(running)),
        })
    }

    /// Closes it: nobody connects any more, and whoever is connected has `within` to have
    /// his answer.
    async fn close(&self, within: Duration) {
        let running = self.running.lock();
        let running = running.unwrap_or_else(PoisonError::into_inner).take();
        if let Some(running) = running {
            // One that failed was logged as it did.
            let _ = running.shutdown_within(within).await;
        }
    }
}

impl Ports {
    /// Closes the clients' port, for which it takes half of `within` at most; what is
    /// left of that.
    pub(crate) async fn close_to_clients(&self, within: TimeLimit, time: &dyn Time) -> TimeLimit {
        let whole = Duration::from(within);
        let began = time.steady();
        self.listen.close(whole / 2).await;
        whole
            .saturating_sub(time.steady().saturating_sub(began))
            .into()
    }

    /// Closes the operator's, once the application has stopped.
    pub(crate) async fn close_to_operators(&self) {
        self.management.close(LAST).await;
    }
}
