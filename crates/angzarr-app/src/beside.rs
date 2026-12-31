//! What runs beside an application: the work of a package that has some, such as a clock.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use angzarr_embedded::angzarr_bus::{Fired, Stop, StopHandle, stop};
use angzarr_embedded::markup::Client;
use angzarr_embedded::{BoxFuture, Spawn, Time};

/// What a package does for as long as the application runs, given the way to send it a
/// message, and its time ([`Starting::with_package`](crate::Starting::with_package)). It is
/// polled until it ends, and dropped before the application is told to stop.
pub type Work = Box<dyn FnOnce(Client, Arc<dyn Time>) -> BoxFuture<'static, ()> + Send>;

/// The work that runs beside an application. Dropped, it ends all of it, waiting for none.
#[derive(Default)]
pub(crate) struct Working {
    stop: Option<StopHandle>,
    ended: Vec<Stop>,
}

impl Working {
    /// `works`, each on a task of `spawn`'s.
    pub(crate) fn start(spawn: &dyn Spawn, works: Vec<BoxFuture<'static, ()>>) -> Working {
        let (handle, stopped) = stop();
        let started = works.into_iter().map(|doing| {
            let (over, ended) = stop();
            spawn.spawn(Box::pin(Doing {
                stopped: stopped.fired(),
                doing,
                _over: Over(over),
            }));
            ended
        });
        Working {
            ended: started.collect(),
            stop: Some(handle),
        }
    }

    /// Ends all of it, and returns once nothing of it is left.
    pub(crate) async fn end(&self) {
        self.told();
        for ended in &self.ended {
            ended.fired().await;
        }
    }

    fn told(&self) {
        if let Some(stop) = &self.stop {
            stop.fire();
        }
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.told();
    }
}

/// One of them, until it ends or is told to. The order of the fields is that of the drop:
/// it is over once what it was doing is gone.
struct Doing {
    stopped: Fired,
    doing: BoxFuture<'static, ()>,
    _over: Over,
}

impl Future for Doing {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match Pin::new(&mut self.stopped).poll(cx) {
            Poll::Ready(()) => Poll::Ready(()),
            Poll::Pending => self.doing.as_mut().poll(cx),
        }
    }
}

/// Tells, as it goes, that the work has ended, also where an executor drops it.
struct Over(StopHandle);

impl Drop for Over {
    fn drop(&mut self) {
        self.0.fire();
    }
}
