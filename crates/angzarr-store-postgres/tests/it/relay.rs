//! A relay between a store and the server that lets what the server says through one
//! message at a time. A call that goes on only by an answer stands still at each of
//! its messages, for as long as a test likes and however fast the machine is: so each
//! place where the call can wait is come to by its number, and none is passed unseen.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use angzarr_store_postgres::sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};

use crate::server::{options, Database, HANGS};

/// What a relay that lets everything through has left to let through.
const ALL: usize = Semaphore::MAX_PERMITS / 2;

#[derive(Clone)]
pub struct Relay(Arc<State>);

struct State {
    /// How many more of the server's messages are let through.
    through: Semaphore,
    /// Whether one is there and is not let through.
    holds: watch::Sender<bool>,
    /// What the client last sent.
    asked: Mutex<Vec<u8>>,
}

impl Relay {
    /// A relay before `database`, which lets everything through, and the way to it.
    pub async fn before(database: &Database) -> (Relay, PgConnectOptions) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
        let port = listener.local_addr().expect("bound").port();
        let direct = options(&database.0);
        let server = direct.get_port();
        let relay = Relay(Arc::new(State {
            through: Semaphore::new(ALL),
            holds: watch::Sender::new(false),
            asked: Mutex::default(),
        }));
        let relays = relay.clone();
        tokio::spawn(async move {
            loop {
                let (client, _) = listener.accept().await.expect("accepted");
                let server = TcpStream::connect(("127.0.0.1", server)).await;
                let server = server.expect("connects");
                // A message goes at once, not after the acknowledgement of the last.
                client.set_nodelay(true).expect("set");
                server.set_nodelay(true).expect("set");
                let (from_client, to_client) = client.into_split();
                let (from_server, to_server) = server.into_split();
                tokio::spawn(relays.clone().there(from_client, to_server));
                tokio::spawn(relays.clone().back(from_server, to_client));
            }
        });
        (relay, direct.port(port))
    }

    async fn there(self, mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
        let mut bytes = vec![0; 1 << 16];
        while let Ok(read @ 1..) = from.read(&mut bytes).await {
            *self.0.asked.lock().unwrap() = bytes[..read].to_vec();
            if to.write_all(&bytes[..read]).await.is_err() {
                return;
            }
        }
    }

    async fn back(self, mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
        while let Ok(message) = message(&mut from).await {
            let let_through = match self.0.through.try_acquire() {
                Ok(let_through) => let_through,
                Err(_) => {
                    self.0.holds.send_replace(true);
                    self.0.through.acquire().await.expect("never closed")
                }
            };
            let_through.forget();
            if to.write_all(&message).await.is_err() {
                return;
            }
        }
    }

    /// Everything goes through from here on, or nothing does.
    pub fn is_open(&self, open: bool) {
        self.0.through.forget_permits(Semaphore::MAX_PERMITS);
        if open {
            self.0.holds.send_replace(false);
            self.0.through.add_permits(ALL);
        }
    }

    /// `call` until it stands still, the next message it needs being held here: what it
    /// ends with if it ends before.
    pub async fn stands<T>(&self, mut call: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        let mut holds = self.0.holds.subscribe();
        let still = async {
            tokio::select! {
                biased;
                ended = call.as_mut() => Some(ended),
                _ = holds.wait_for(|holds| *holds) => None,
            }
        };
        let still = tokio::time::timeout(HANGS, still).await;
        still.expect("it goes on only by an answer")
    }

    /// The held message let through, and read by `call`, which stands and which nothing
    /// but that message wakes: what it ends with if it ends by it.
    pub async fn reads_one<T>(&self, mut call: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        let mut is_through = false;
        let read = poll_fn(|cx| {
            let polled = call.as_mut().poll(cx);
            if polled.is_ready() || is_through {
                return Poll::Ready(polled);
            }
            is_through = true;
            self.0.holds.send_replace(false);
            self.0.through.add_permits(1);
            Poll::Pending
        });
        let read = tokio::time::timeout(HANGS, read).await;
        match read.expect("it reads what it waits for") {
            Poll::Ready(ended) => Some(ended),
            Poll::Pending => None,
        }
    }

    /// Whether what the client last sent has `words` in it.
    pub fn is_asked(&self, words: &str) -> bool {
        let asked = self.0.asked.lock().unwrap();
        let words = words.as_bytes();
        asked.windows(words.len()).any(|asked| asked == words)
    }
}

/// The server's next message, whole: its kind, its length, which counts itself, and what
/// it says.
async fn message(from: &mut OwnedReadHalf) -> std::io::Result<Vec<u8>> {
    let mut message = vec![0; 5];
    from.read_exact(&mut message).await?;
    let length = u32::from_be_bytes([message[1], message[2], message[3], message[4]]);
    message.resize(1 + length as usize, 0);
    from.read_exact(&mut message[5..]).await?;
    Ok(message)
}
