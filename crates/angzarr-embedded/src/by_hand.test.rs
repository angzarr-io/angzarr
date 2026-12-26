//! A host whose time the test moves and whose tasks each have a thread, and
//! logic that does not answer until the test lets it: nothing here waits for a
//! clock, and what blocks is a real thread.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Poll, Waker};
use std::thread::JoinHandle;
use std::time::Duration;

use angzarr_ports::{BoxFuture, Spawn, Time, UnixTime};
use tokio::sync::watch;

use crate::v1::Cover;
use crate::Settings;

/// A time that stands still until it is moved.
#[derive(Default)]
pub(crate) struct ByHand(Mutex<Moved>);

#[derive(Default)]
struct Moved {
    passed: Duration,
    waiting: Vec<Waker>,
}

impl ByHand {
    pub(crate) fn pass(&self, span: Duration) {
        let waiting = {
            let mut moved = self.0.lock().unwrap();
            moved.passed += span;
            std::mem::take(&mut moved.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }
}

impl Time for ByHand {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let ends = self.steady().saturating_add(after);
        Box::pin(std::future::poll_fn(move |cx| {
            let mut moved = self.0.lock().unwrap();
            if moved.passed >= ends {
                return Poll::Ready(());
            }
            moved.waiting.push(cx.waker().clone());
            Poll::Pending
        }))
    }

    fn now(&self) -> UnixTime {
        UnixTime::from_since_epoch(self.steady())
    }

    fn steady(&self) -> Duration {
        self.0.lock().unwrap().passed
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// An executor that gives each task a thread of its own.
#[derive(Default)]
pub(crate) struct Threads(Mutex<Tasks>);

#[derive(Default)]
struct Tasks {
    spawned: usize,
    running: Vec<JoinHandle<()>>,
}

impl Threads {
    /// How many tasks it was ever given.
    pub(crate) fn spawned(&self) -> usize {
        self.0.lock().unwrap().spawned
    }

    /// Returns once every task it was given has ended.
    pub(crate) fn ended(&self) {
        let running = std::mem::take(&mut self.0.lock().unwrap().running);
        for thread in running {
            let _ = thread.join();
        }
    }
}

impl Spawn for Threads {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        let mut tasks = self.0.lock().unwrap();
        tasks.spawned += 1;
        let runtime = tokio::runtime::Builder::new_current_thread();
        let thread = std::thread::spawn(move || {
            { runtime }.build().unwrap().block_on(task);
        });
        tasks.running.push(thread);
    }
}

/// What the test and its logic share: which streams hang, and who is inside.
pub(crate) struct Hold {
    hung: Mutex<BTreeSet<String>>,
    changed: Condvar,
    calls: watch::Sender<(usize, usize)>,
}

impl Default for Hold {
    fn default() -> Hold {
        Hold {
            hung: Mutex::default(),
            changed: Condvar::new(),
            calls: watch::Sender::new((0, 0)),
        }
    }
}

impl Hold {
    /// Calls about `streams` block their thread from here on.
    pub(crate) fn hang<'a>(&self, streams: impl IntoIterator<Item = &'a Cover>) {
        let streams = streams.into_iter().map(crate::error::cover_text);
        self.hung.lock().unwrap().extend(streams);
    }

    /// Every call goes on, and none blocks from here on.
    pub(crate) fn let_go(&self) {
        self.hung.lock().unwrap().clear();
        self.changed.notify_all();
    }

    /// What logic calls when it is asked about `stream`: it returns when that
    /// does not hang, or not any more.
    pub(crate) fn enter(&self, stream: &Cover) {
        let stream = crate::error::cover_text(stream);
        self.calls.send_modify(|(calls, inside)| {
            *calls += 1;
            *inside += 1;
        });
        let hung = self.hung.lock().unwrap();
        drop(self.changed.wait_while(hung, |hung| hung.contains(&stream)));
        self.calls.send_modify(|(_, inside)| *inside -= 1);
    }

    /// How often logic was asked.
    pub(crate) fn calls(&self) -> usize {
        self.calls.borrow().0
    }

    /// How many calls have not returned: each keeps a thread.
    pub(crate) fn inside(&self) -> usize {
        self.calls.borrow().1
    }

    /// Returns once logic was asked `calls` times.
    pub(crate) async fn asked(&self, calls: usize) {
        let mut asked = self.calls.subscribe();
        let _ = asked.wait_for(|(asked, _)| *asked >= calls).await;
    }
}

/// The host of a test.
#[derive(Clone, Default)]
pub(crate) struct Host {
    pub(crate) time: Arc<ByHand>,
    pub(crate) threads: Arc<Threads>,
}

impl Host {
    /// `settings` on this host, logic given up after `limit`.
    pub(crate) fn within(&self, limit: Duration, settings: Settings) -> Settings {
        settings
            .time_with(self.time.clone())
            .spawn_on(self.threads.clone())
            .logic_within(Some(limit))
    }
}

/// What `work` answers, if it does by now.
pub(crate) async fn now<T>(
    work: std::pin::Pin<&mut (impl Future<Output = T> + ?Sized)>,
) -> Option<T> {
    let mut work = work;
    std::future::poll_fn(|cx| match work.as_mut().poll(cx) {
        Poll::Ready(answer) => Poll::Ready(Some(answer)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}
