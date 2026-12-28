//! An address for the server whose connections a test can break, for itself alone.

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::server;

pub struct Door {
    port: u16,
    /// Counts up each time all connections are broken.
    broken: watch::Sender<u64>,
}

impl Door {
    pub async fn new() -> Door {
        let door = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let port = door.local_addr().expect("bound").port();
        let (broken, breaks) = watch::channel(0);
        tokio::spawn(async move {
            while let Ok((client, _)) = door.accept().await {
                tokio::spawn(through(client, breaks.clone()));
            }
        });
        Door { port, broken }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Every connection through it ends; new ones are let through.
    pub fn breaks(&self) {
        self.broken.send_modify(|count| *count += 1);
    }
}

async fn through(mut client: TcpStream, mut breaks: watch::Receiver<u64>) {
    breaks.mark_unchanged();
    let mut server = TcpStream::connect(("127.0.0.1", server::port()))
        .await
        .expect("the server is there");
    tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
        _ = breaks.changed() => {}
    }
}
