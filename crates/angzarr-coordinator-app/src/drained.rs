//! The port that says when the coordinator is drained: to an HTTP GET, whatever its
//! path, which is answered then and not before.
//!
//! Why: Kubernetes ends the business process as soon as that container's `preStop`
//! hook is over, while the coordinator may still need it. The hook of a container
//! whose image may hold no shell can only sleep or ask over HTTP, and a sleep would
//! last as long as the longest drain at every stop. By hand, for a hook needs no more
//! of HTTP than this.

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// More than the head of any hook's request.
const HEAD: u64 = 8 * 1024;

const ANSWER: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/// Answers whoever asks on `listener`, once `drained` is true, for as long as it is
/// polled.
pub async fn told(listener: TcpListener, drained: watch::Receiver<bool>) {
    loop {
        match listener.accept().await {
            Ok((asking, _)) => {
                tokio::spawn(answered(asking, drained.clone()));
            }
            // This one's; the next may come, but not in a busy loop.
            Err(_) => tokio::task::yield_now().await,
        }
    }
}

/// One request read to the end of its head, and answered once drained. Who hangs up
/// is not waited for; what cannot be written is of nobody's concern.
async fn answered(asking: TcpStream, mut drained: watch::Receiver<bool>) {
    let mut asking = BufReader::new(asking).take(HEAD);
    let mut line = String::new();
    while asking.read_line(&mut line).await.is_ok_and(|read| read > 0) {
        if line.trim_end().is_empty() {
            break;
        }
        line.clear();
    }
    let mut asking = asking.into_inner();
    let mut more = [0];
    // Whether it came to that: what watched holds the sender's lock, let go of here.
    let is_drained = async { drained.wait_for(|drained| *drained).await.is_ok() };
    let is_drained = tokio::select! {
        is_drained = is_drained => is_drained,
        _ = asking.read(&mut more) => false,
    };
    if is_drained {
        let _ = asking.write_all(ANSWER).await;
        let _ = asking.shutdown().await;
    }
}
