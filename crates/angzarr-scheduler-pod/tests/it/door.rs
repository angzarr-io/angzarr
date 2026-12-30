//! What stands between the scheduler and the aggregates that it tells: open; shut, as if
//! their pod were gone; or keeping back every answer, as the network of a caller that is
//! about to die does.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::io::copy;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lets {
    /// All of it through.
    All,
    /// What is asked through, and no answer.
    NoAnswer,
    /// Nothing: nobody listens there.
    Nothing,
}

/// The door in front of one address.
pub struct Door {
    pub at: SocketAddr,
    lets: watch::Sender<Lets>,
    came: Arc<AtomicUsize>,
}

impl Door {
    /// To what listens at `to`, open.
    pub async fn to(to: SocketAddr) -> Door {
        let at = crate::ports::free();
        let (lets, seen) = watch::channel(Lets::All);
        let came = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind(at).await.expect("bound");
        tokio::spawn(stands(listener, to, seen, Arc::clone(&came)));
        Door { at, lets, came }
    }

    /// From here on; those who are inside are sent away.
    pub fn lets(&self, lets: Lets) {
        self.lets.send_replace(lets);
    }

    /// How many have come.
    pub fn came(&self) -> usize {
        self.came.load(Ordering::SeqCst)
    }
}

/// Lets those through who come to `listener`, as `lets` says, and counts who `came`. Shut,
/// it does not listen.
async fn stands(
    listener: TcpListener,
    to: SocketAddr,
    mut lets: watch::Receiver<Lets>,
    came: Arc<AtomicUsize>,
) {
    let at = listener.local_addr().expect("an address");
    let mut listener = Some(listener);
    loop {
        let now = *lets.borrow_and_update();
        listener = match (now, listener) {
            (Lets::Nothing, _) => None,
            (_, None) => Some(TcpListener::bind(at).await.expect("bound again")),
            (_, open) => open,
        };
        tokio::select! {
            changed = lets.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            Some(Ok((caller, _))) = async { Some(listener.as_ref()?.accept().await) } => {
                came.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(passed(caller, to, now, lets.clone()));
            }
        }
    }
}

async fn passed(caller: TcpStream, to: SocketAddr, now: Lets, mut lets: watch::Receiver<Lets>) {
    let inside = TcpStream::connect(to)
        .await
        .expect("the application serves");
    let (mut asks, mut hears) = caller.into_split();
    let (mut answers, mut asked) = inside.into_split();
    let through = async {
        tokio::select! {
            _ = copy(&mut asks, &mut asked) => {}
            _ = copy(&mut answers, &mut hears), if now == Lets::All => {}
        }
    };
    tokio::select! {
        () = through => {}
        _ = lets.changed() => {}
    }
}
