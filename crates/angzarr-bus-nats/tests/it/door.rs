//! One address for a nats-server that is stopped and started again.

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use super::server::NatsServer;

/// The one address a server is reached at, whichever process serves it: a
/// server started again has a port of its own, for its old one could be
/// another's by then.
pub struct Door {
    url: String,
    /// Where the server listens; none while it is away.
    leads: watch::Sender<Option<String>>,
}

impl Door {
    /// One that leads to `server`.
    pub async fn to(server: &NatsServer) -> Door {
        let door = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let url = format!("nats://{}", door.local_addr().expect("bound"));
        let (leads, to) = watch::channel(Some(address_of(server)));
        tokio::spawn(async move {
            while let Ok((client, _)) = door.accept().await {
                let to = to.borrow().clone();
                // While the server is away, the connection is closed at once.
                if let Some(to) = to {
                    tokio::spawn(through(client, to));
                }
            }
        });
        Door { url, leads }
    }

    /// Where clients connect.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Its server is away.
    pub fn leads_nowhere(&self) {
        self.leads.send_replace(None);
    }

    pub fn leads_to(&self, server: &NatsServer) {
        self.leads.send_replace(Some(address_of(server)));
    }
}

/// `client` joined to the server at `to`, until either end closes.
async fn through(mut client: TcpStream, to: String) {
    if let Ok(mut server) = TcpStream::connect(to).await {
        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
    }
}

fn address_of(server: &NatsServer) -> String {
    server.url().trim_start_matches("nats://").to_string()
}
